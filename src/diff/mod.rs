mod field;

pub use field::GetPatchType;

use crate::list::{ListOp, Position};

/// Trait for structures that support calculating incremental diffs (patches).
pub trait Diffable {
    /// The key type used to identify elements uniquely (e.g. Uuid).
    type Key: Eq
        + std::hash::Hash
        + Clone
        + std::fmt::Debug
        + serde::Serialize
        + for<'de> serde::Deserialize<'de>;

    /// The patch structure that represents the changes.
    type Patch: serde::Serialize
        + for<'de> serde::Deserialize<'de>
        + std::fmt::Debug
        + Clone
        + PartialEq;

    /// Returns the key for this item.
    fn get_key(&self) -> Self::Key;

    /// Calculate the difference between `self` (old) and `new`.
    /// Returns `Some(Patch)` if there are differences, or `None` if the objects are identical.
    fn diff(&self, new: &Self) -> Option<Self::Patch>;

    /// Apply a patch to `self` to update its state.
    fn apply_patch(&mut self, patch: &Self::Patch);

    /// Generate a full patch representing the entire current state of `self`.
    /// Used for initial full syncs.
    fn to_full_patch(&self) -> Self::Patch;

    /// Merge `new` patch into `old` patch.
    fn merge_patch(old: &mut Self::Patch, new: &Self::Patch);
}

/// Compact a sequence of keyed list operations in place.
pub fn compact_keyed_ops<T: Diffable + Clone>(ops: &mut Vec<ListOp<T::Key, T, T::Patch>>) {
    loop {
        let mut changed = false;

        // Rule 1: consecutive Update of the same key -> one Update with merged patch
        if ops.len() >= 2 {
            for i in 0..ops.len() - 1 {
                if let (ListOp::Update { key: k1, .. }, ListOp::Update { key: k2, .. }) =
                    (&ops[i], &ops[i + 1])
                    && k1 == k2
                {
                    let next_op = ops.remove(i + 1);
                    if let ListOp::Update { patch: p2, .. } = next_op
                        && let ListOp::Update {
                            patch: ref mut p1, ..
                        } = ops[i]
                    {
                        T::merge_patch(p1, &p2);
                    }
                    changed = true;
                    break;
                }
            }
            if changed {
                continue;
            }
        }

        // Rule 2: Insert of key K followed later by Update of K -> Insert carries patched item, Update dropped
        'outer2: for j in 1..ops.len() {
            if let ListOp::Update { key, patch } = &ops[j] {
                let k = key.clone();
                let p = patch.clone();
                for i in (0..j).rev() {
                    match &ops[i] {
                        ListOp::Remove { key: rk } if rk == &k => {
                            break;
                        }
                        ListOp::Insert { item, .. } if item.get_key() == k => {
                            if let ListOp::Insert { item: ins_item, .. } = &mut ops[i] {
                                ins_item.apply_patch(&p);
                            }
                            ops.remove(j);
                            changed = true;
                            break 'outer2;
                        }
                        _ => {}
                    }
                }
            }
        }
        if changed {
            continue;
        }

        // Rule 3: Update of K followed by Remove of K -> Update dropped
        'outer3: for i in 0..ops.len() {
            if let ListOp::Update { key, .. } = &ops[i] {
                let k = key.clone();
                for j in (i + 1)..ops.len() {
                    match &ops[j] {
                        ListOp::Insert { item, .. } if item.get_key() == k => {
                            break;
                        }
                        ListOp::Remove { key: rk } if rk == &k => {
                            ops.remove(i);
                            changed = true;
                            break 'outer3;
                        }
                        _ => {}
                    }
                }
            }
        }
        if changed {
            continue;
        }

        // Rule 4: Insert of K followed by Remove of K -> both dropped, but only if no op between them uses K as a position anchor (After(K)) or moves K
        'outer4: for i in 0..ops.len() {
            if let ListOp::Insert { item, .. } = &ops[i] {
                let k = item.get_key();
                for j in (i + 1)..ops.len() {
                    match &ops[j] {
                        ListOp::Insert { item: ins, .. } if ins.get_key() == k => {
                            break;
                        }
                        ListOp::Remove { key: rk } if rk == &k => {
                            let has_conflict = ops[i + 1..j].iter().any(|op| match op {
                                ListOp::Move { key: mk, to } => {
                                    mk == &k
                                        || matches!(to, Position::After(anchor) if anchor == &k)
                                }
                                ListOp::Insert { at, .. } => {
                                    matches!(at, Position::After(anchor) if anchor == &k)
                                }
                                _ => false,
                            });
                            if !has_conflict {
                                ops.remove(j);
                                ops.remove(i);
                                changed = true;
                                break 'outer4;
                            }
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }
        if changed {
            continue;
        }

        break;
    }
}

/// An operation applied to an index-based Vec collection.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
pub enum IndexOp<T, Patch = Option<T>> {
    /// Insert a new item at `index`.
    Insert { index: usize, value: T },
    /// Remove the item at `index`.
    Remove { index: usize },
    /// Update the item at `index` with `patch`.
    Update { index: usize, patch: Patch },
}

/// Backwards compatibility alias for IndexOp.
pub type VecOp<T, Patch = Option<T>> = IndexOp<T, Patch>;

/// A patch representing changes in a Vec collection.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
pub enum VecPatch<K, T, Patch, IndexOp = self::IndexOp<T, Patch>> {
    /// No changes detected.
    NoChange,
    /// Full reset: replace entire list.
    Full(Vec<T>),
    /// Keyed incremental updates for ID-based items using order-preserving ListOps.
    Keyed(Vec<crate::list::ListOp<K, T, Patch>>),
    /// Index-based incremental updates for value-based items.
    Indexed(Vec<IndexOp>),
}

impl<K, T, Patch, IndexOp> VecPatch<K, T, Patch, IndexOp> {
    /// Returns true if the patch represents actual changes.
    pub fn is_some(&self) -> bool {
        match self {
            VecPatch::NoChange => false,
            VecPatch::Full(_) => true,
            VecPatch::Keyed(ops) => !ops.is_empty(),
            VecPatch::Indexed(ops) => !ops.is_empty(),
        }
    }
}

/// Helper function to calculate index-based diff for value slices.
pub fn diff_value_list<T: GetPatchType + Clone + PartialEq>(
    old: &[T],
    new: &[T],
) -> VecPatch<usize, T, T::FieldPatch> {
    if old == new {
        return VecPatch::NoChange;
    }

    let mut ops = Vec::new();
    let common_len = std::cmp::min(old.len(), new.len());

    for i in 0..common_len {
        if old[i] != new[i] {
            let patch = T::resolve_diff(&old[i], &new[i]);
            ops.push(IndexOp::Update { index: i, patch });
        }
    }

    if new.len() > old.len() {
        for (i, item) in new.iter().enumerate().skip(common_len) {
            ops.push(IndexOp::Insert {
                index: i,
                value: item.clone(),
            });
        }
    } else if old.len() > new.len() {
        for i in (common_len..old.len()).rev() {
            ops.push(IndexOp::Remove { index: i });
        }
    }

    if ops.is_empty() {
        VecPatch::NoChange
    } else {
        VecPatch::Indexed(ops)
    }
}

/// Helper function to apply index-based patch to value vectors.
pub fn apply_value_list<T: GetPatchType + Clone + PartialEq>(
    target: &mut Vec<T>,
    patch: &VecPatch<usize, T, T::FieldPatch>,
) {
    match patch {
        VecPatch::NoChange => {}
        VecPatch::Full(full) => {
            *target = full.clone();
        }
        VecPatch::Indexed(ops) => {
            for op in ops {
                match op {
                    IndexOp::Insert { index, value } => {
                        if *index <= target.len() {
                            target.insert(*index, value.clone());
                        } else {
                            target.push(value.clone());
                        }
                    }
                    IndexOp::Remove { index } => {
                        if *index < target.len() {
                            target.remove(*index);
                        }
                    }
                    IndexOp::Update { index, patch } => {
                        if *index < target.len() {
                            T::resolve_apply(&mut target[*index], patch);
                        }
                    }
                }
            }
        }
        VecPatch::Keyed(_) => {
            tracing::warn!("Keyed patch applied to index-based list");
        }
    }
}

/// Helper function to merge index-based patches for value vectors.
pub fn merge_value_list<T: GetPatchType + Clone + PartialEq>(
    old: &mut VecPatch<usize, T, T::FieldPatch>,
    new: &VecPatch<usize, T, T::FieldPatch>,
) {
    match new {
        VecPatch::NoChange => {}
        VecPatch::Full(full) => {
            *old = VecPatch::Full(full.clone());
        }
        new_patch => match old {
            VecPatch::NoChange => {
                *old = new_patch.clone();
            }
            VecPatch::Full(old_full) => {
                apply_value_list(old_full, new_patch);
            }
            VecPatch::Indexed(old_ops) => {
                if let VecPatch::Indexed(new_ops) = new_patch {
                    old_ops.extend(new_ops.clone());
                } else {
                    *old = new_patch.clone();
                }
            }
            _ => {
                *old = new_patch.clone();
            }
        },
    }
}
