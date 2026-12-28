//! Order-preserving diff of keyed lists.
//!
//! Positions are expressed relative to keys ("after the item with key K" or "first"),
//! so the receiver never depends on indices that may shift.
//! Operations are applied in order; each position refers to the list state
//! after all previous operations.

use crate::diff::Diffable;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use thiserror::Error;

/// Where an item is placed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Position<K> {
    /// At the start of the list.
    First,
    /// Directly after the item with this key.
    After(K),
}

/// One operation on a keyed list.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ListOp<K, T, P> {
    /// Remove the item with `key`.
    Remove { key: K },
    /// Apply `patch` to the item with `key`.
    Update { key: K, patch: P },
    /// Move the existing item with `key` to `to`.
    Move { key: K, to: Position<K> },
    /// Insert a new item (sent in full) at `at`.
    Insert { item: T, at: Position<K> },
}

/// List operations for items of type `T`.
pub type ListOps<T> = Vec<ListOp<<T as Diffable>::Key, T, <T as Diffable>::Patch>>;

/// A list operation could not be applied: the local copy diverged from the sender.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ListError {
    #[error("item not found: {0}")]
    MissingKey(String),
    #[error("duplicate item: {0}")]
    DuplicateKey(String),
}

/// Change of the local list as seen by the application (indices are current at that step).
#[derive(Debug, Clone, PartialEq)]
pub enum ItemChange<K> {
    Inserted { index: usize, key: K },
    Removed { index: usize, key: K },
    Updated { index: usize, key: K },
    Moved { from: usize, to: usize, key: K },
}

/// Operations that turn `old` into `new`.
///
/// Keys must be unique within each list.
/// Moves are minimal: items on the longest subsequence that kept their relative order stay put.
pub fn diff_list<T>(old: &[T], new: &[T]) -> ListOps<T>
where
    T: Diffable + Clone,
{
    let mut ops = Vec::new();
    let new_keys: HashSet<T::Key> = new.iter().map(Diffable::get_key).collect();
    let mut old_index: HashMap<T::Key, usize> = HashMap::with_capacity(old.len());
    for item in old {
        let key = item.get_key();
        if new_keys.contains(&key) {
            let next = old_index.len();
            old_index.insert(key, next);
        } else {
            ops.push(ListOp::Remove { key });
        }
    }

    let old_by_key: HashMap<T::Key, &T> = old.iter().map(|i| (i.get_key(), i)).collect();
    for item in new {
        let key = item.get_key();
        if let Some(prev) = old_by_key.get(&key)
            && let Some(patch) = prev.diff(item)
        {
            ops.push(ListOp::Update { key, patch });
        }
    }

    // Kept items in new order, by their order among kept items of the old list.
    let kept: Vec<usize> = new
        .iter()
        .filter_map(|i| old_index.get(&i.get_key()).copied())
        .collect();
    let stable = longest_increasing(&kept);

    let mut prev: Option<T::Key> = None;
    let mut kept_pos = 0;
    for item in new {
        let key = item.get_key();
        let at = match &prev {
            Some(k) => Position::After(k.clone()),
            None => Position::First,
        };
        if old_index.contains_key(&key) {
            if !stable.contains(&kept_pos) {
                ops.push(ListOp::Move {
                    key: key.clone(),
                    to: at,
                });
            }
            kept_pos += 1;
        } else {
            ops.push(ListOp::Insert {
                item: item.clone(),
                at,
            });
        }
        prev = Some(key);
    }
    ops
}

/// Apply `ops` to `items`; on error the list may be partially updated.
pub fn apply_list<T>(items: &mut Vec<T>, ops: &ListOps<T>) -> Result<(), ListError>
where
    T: Diffable + Clone,
{
    apply_list_tracked(items, ops).map(|_| ())
}

/// Apply `ops` to `items` and report every change with indices, ready for list UIs.
pub fn apply_list_tracked<T>(
    items: &mut Vec<T>,
    ops: &ListOps<T>,
) -> Result<Vec<ItemChange<T::Key>>, ListError>
where
    T: Diffable + Clone,
{
    let mut changes = Vec::with_capacity(ops.len());
    for op in ops {
        match op {
            ListOp::Remove { key } => {
                let index = find(items, key)?;
                items.remove(index);
                changes.push(ItemChange::Removed {
                    index,
                    key: key.clone(),
                });
            }
            ListOp::Update { key, patch } => {
                let index = find(items, key)?;
                if let Some(item) = items.get_mut(index) {
                    item.apply_patch(patch);
                }
                changes.push(ItemChange::Updated {
                    index,
                    key: key.clone(),
                });
            }
            ListOp::Move { key, to } => {
                let from = find(items, key)?;
                let item = items.remove(from);
                let to = match insert_index(items, to) {
                    Ok(i) => i,
                    Err(e) => {
                        items.insert(from, item);
                        return Err(e);
                    }
                };
                items.insert(to, item);
                changes.push(ItemChange::Moved {
                    from,
                    to,
                    key: key.clone(),
                });
            }
            ListOp::Insert { item, at } => {
                let key = item.get_key();
                if items.iter().any(|i| i.get_key() == key) {
                    return Err(ListError::DuplicateKey(format!("{key:?}")));
                }
                let index = insert_index(items, at)?;
                items.insert(index, item.clone());
                changes.push(ItemChange::Inserted { index, key });
            }
        }
    }
    Ok(changes)
}

fn find<T: Diffable>(items: &[T], key: &T::Key) -> Result<usize, ListError> {
    items
        .iter()
        .position(|i| i.get_key() == *key)
        .ok_or_else(|| ListError::MissingKey(format!("{key:?}")))
}

fn insert_index<T: Diffable>(items: &[T], at: &Position<T::Key>) -> Result<usize, ListError> {
    match at {
        Position::First => Ok(0),
        Position::After(key) => find(items, key).map(|i| i + 1),
    }
}

/// Indices (into `seq`) of one longest strictly increasing subsequence.
fn longest_increasing<V: Ord + Copy + Hash>(seq: &[V]) -> HashSet<usize> {
    // tails[k] = index into seq of the smallest tail of an increasing run of length k + 1.
    let mut tails: Vec<usize> = Vec::new();
    let mut parent: Vec<Option<usize>> = vec![None; seq.len()];
    for (i, value) in seq.iter().enumerate() {
        let pos = tails.partition_point(|&t| seq[t] < *value);
        if pos > 0 {
            parent[i] = tails.get(pos - 1).copied();
        }
        if pos == tails.len() {
            tails.push(i);
        } else {
            tails[pos] = i;
        }
    }
    let mut out = HashSet::with_capacity(tails.len());
    let mut cur = tails.last().copied();
    while let Some(i) = cur {
        out.insert(i);
        cur = parent[i];
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Clone, PartialEq)]
    struct Item {
        id: u32,
        val: u32,
    }

    impl Diffable for Item {
        type Key = u32;
        type Patch = (u32, u32);

        fn get_key(&self) -> u32 {
            self.id
        }
        fn diff(&self, new: &Self) -> Option<(u32, u32)> {
            (self.val != new.val).then_some((self.id, new.val))
        }
        fn apply_patch(&mut self, patch: &(u32, u32)) {
            self.val = patch.1;
        }
        fn to_full_patch(&self) -> (u32, u32) {
            (self.id, self.val)
        }
        fn merge_patch(old: &mut (u32, u32), new: &(u32, u32)) {
            *old = *new;
        }
    }

    fn items(ids: &[u32]) -> Vec<Item> {
        ids.iter().map(|&id| Item { id, val: 0 }).collect()
    }

    fn check(old: Vec<Item>, new: Vec<Item>) -> Result<ListOps<Item>, ListError> {
        let ops = diff_list(&old, &new);
        let mut cur = old;
        apply_list(&mut cur, &ops)?;
        assert_eq!(cur, new);
        Ok(ops)
    }

    #[test]
    fn moving_one_item_is_one_move() -> Result<(), ListError> {
        let ops = check(items(&[1, 2, 3, 4]), items(&[2, 3, 4, 1]))?;
        assert_eq!(
            ops,
            vec![ListOp::Move {
                key: 1,
                to: Position::After(4)
            }]
        );
        Ok(())
    }

    #[test]
    fn order_only_change_is_reported() -> Result<(), ListError> {
        let ops = check(items(&[1, 2]), items(&[2, 1]))?;
        assert_eq!(ops.len(), 1);
        Ok(())
    }

    #[test]
    fn mixed_changes_round_trip() -> Result<(), ListError> {
        let mut new = items(&[7, 3, 1, 9, 2, 8]);
        new[2].val = 5;
        let ops = check(items(&[1, 2, 3, 4, 5]), new)?;
        assert!(ops.contains(&ListOp::Insert {
            item: Item { id: 7, val: 0 },
            at: Position::First
        }));
        assert!(ops.contains(&ListOp::Update {
            key: 1,
            patch: (1, 5)
        }));
        Ok(())
    }

    #[test]
    fn identical_lists_produce_no_ops() -> Result<(), ListError> {
        assert!(check(items(&[1, 2, 3]), items(&[1, 2, 3]))?.is_empty());
        assert!(check(Vec::new(), Vec::new())?.is_empty());
        Ok(())
    }

    #[test]
    fn exhaustive_small_permutations() -> Result<(), ListError> {
        // Every subset-permutation pair over 4 keys.
        let all: Vec<Vec<u32>> = permutations_of_subsets(&[1, 2, 3, 4]);
        for old in &all {
            for new in &all {
                check(items(old), items(new))?;
            }
        }
        Ok(())
    }

    #[test]
    fn tracked_changes_have_indices() -> Result<(), ListError> {
        let mut cur = items(&[1, 2, 3]);
        let ops = diff_list(&cur, &items(&[3, 1, 4]));
        let changes = apply_list_tracked(&mut cur, &ops)?;
        assert_eq!(
            changes,
            vec![
                ItemChange::Removed { index: 1, key: 2 },
                ItemChange::Moved {
                    from: 1,
                    to: 0,
                    key: 3
                },
                ItemChange::Inserted { index: 2, key: 4 },
            ]
        );
        Ok(())
    }

    #[test]
    fn diverged_copy_is_an_error() {
        let mut cur = items(&[1]);
        let ops: ListOps<Item> = vec![ListOp::Remove { key: 2 }];
        assert!(apply_list(&mut cur, &ops).is_err());
        let ops: ListOps<Item> = vec![ListOp::Insert {
            item: Item { id: 1, val: 0 },
            at: Position::First,
        }];
        assert!(apply_list(&mut cur, &ops).is_err());
    }

    fn permutations_of_subsets(keys: &[u32]) -> Vec<Vec<u32>> {
        let mut out = vec![Vec::new()];
        for mask in 1u32..(1 << keys.len()) {
            let subset: Vec<u32> = keys
                .iter()
                .enumerate()
                .filter(|(i, _)| mask & (1 << i) != 0)
                .map(|(_, &k)| k)
                .collect();
            permute(&subset, &mut Vec::new(), &mut out);
        }
        out
    }

    fn permute(rest: &[u32], acc: &mut Vec<u32>, out: &mut Vec<Vec<u32>>) {
        if rest.is_empty() {
            out.push(acc.clone());
            return;
        }
        for i in 0..rest.len() {
            let mut next = rest.to_vec();
            let k = next.remove(i);
            acc.push(k);
            permute(&next, acc, out);
            acc.pop();
        }
    }
}
