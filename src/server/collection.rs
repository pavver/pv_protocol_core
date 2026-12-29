//! Server side collection subscriptions: data source contract and live window engine.

use crate::codec;
use crate::diff::Diffable;
use crate::error::CoreError;
use crate::list::diff_list;
use crate::request::Collection;
use crate::wire::{EventOf, ResetReason, SubscriptionEvent};
use async_trait::async_trait;
use std::any::Any;
use std::cmp::Ordering;
use std::sync::Arc;

/// A change of one item of a collection, published by domain code after it is stored.
#[derive(Debug, Clone)]
pub enum Change<T: Diffable> {
    Created(T),
    Updated(T),
    Removed(T::Key),
}

/// Leading items of a query result.
#[derive(Debug, Clone, PartialEq)]
pub struct Window<T> {
    pub items: Vec<T>,
    /// Number of all items visible to the user that match the query.
    pub total_count: u64,
}

/// Data access of one collection, implemented by domain code.
///
/// All methods apply the same rules: what the user may see (projection of fields and
/// permissions), the query filter and the query sort order.
#[async_trait]
#[allow(clippy::double_must_use)]
pub trait CollectionSource<C: Collection, Ctx: Sync>: Send + Sync + 'static {
    /// Check that `ctx` may watch `query` at all.
    fn authorize(&self, _ctx: &Ctx, _query: &C::Query) -> Result<(), ResetReason> {
        Ok(())
    }

    /// Up to `limit` items in query order, starting after `after` (an item of an earlier
    /// result, for keyset pagination), plus the total number of matching items.
    async fn fetch(
        &self,
        ctx: &Ctx,
        query: &C::Query,
        after: Option<&C::Item>,
        limit: u32,
    ) -> Result<Window<C::Item>, CoreError>;

    /// Up to `limit` items starting at 0-based `offset` in query order (for sliding windows).
    /// Default implementation delegates to [`Self::fetch`] and slices; override for direct SQL offset.
    async fn fetch_at(
        &self,
        ctx: &Ctx,
        query: &C::Query,
        offset: u32,
        limit: u32,
    ) -> Result<Window<C::Item>, CoreError> {
        if offset == 0 {
            return self.fetch(ctx, query, None, limit).await;
        }
        let end = offset.saturating_add(limit);
        let mut window = self.fetch(ctx, query, None, end).await?;
        let skip = (offset as usize).min(window.items.len());
        window.items = window
            .items
            .into_iter()
            .skip(skip)
            .take(limit as usize)
            .collect();
        Ok(window)
    }

    /// The item as `ctx` sees it if it matches `query`; `None` if hidden or filtered out.
    fn admit(&self, ctx: &Ctx, query: &C::Query, item: &C::Item) -> Option<C::Item>;

    /// Query sort order; must be total (break ties by key).
    fn compare(&self, query: &C::Query, a: &C::Item, b: &C::Item) -> Ordering;
}

/// Result of applying one change to a window in memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Applied {
    Done,
    /// The window cannot be maintained in memory (fill from storage or unknown total).
    Refetch,
}

/// Sliding window (`offset..offset+limit`) of a query result, kept up to date in memory.
#[derive(Debug, Clone)]
pub(crate) struct LiveWindow<T> {
    pub items: Vec<T>,
    pub total: u64,
    pub offset: u32,
    pub limit: u32,
}

impl<T: Diffable + Clone> LiveWindow<T> {
    pub fn new(offset: u32, limit: u32) -> Self {
        Self {
            items: Vec::new(),
            total: 0,
            offset,
            limit,
        }
    }

    fn position(&self, key: &T::Key) -> Option<usize> {
        self.items.iter().position(|i| i.get_key() == *key)
    }

    /// `true` when every matching item is inside the window.
    fn complete(&self) -> bool {
        self.offset == 0 && self.total <= self.items.len() as u64
    }

    /// Apply a change; `admit` / `compare` are the source rules bound to the subscriber.
    pub fn apply(
        &mut self,
        change: &Change<T>,
        admit: impl Fn(&T) -> Option<T>,
        compare: impl Fn(&T, &T) -> Ordering,
    ) -> Applied {
        if self.offset > 0 {
            return Applied::Refetch;
        }
        let limit = self.limit as usize;
        match change {
            Change::Removed(key) => match self.position(key) {
                Some(i) => {
                    self.items.remove(i);
                    self.total = self.total.saturating_sub(1);
                    if self.complete() {
                        Applied::Done
                    } else {
                        Applied::Refetch
                    }
                }
                None if self.complete() => Applied::Done,
                None => Applied::Refetch,
            },
            Change::Created(item) | Change::Updated(item) => {
                let created = matches!(change, Change::Created(_));
                let was_complete = self.complete();
                let old = self.position(&item.get_key());
                if let Some(i) = old {
                    self.items.remove(i);
                }
                // Membership before the change is known if the item was in the window,
                // is new, or the window held the whole result.
                let known_absent = old.is_none() && (created || was_complete);
                if old.is_none() && !known_absent {
                    return Applied::Refetch;
                }
                let Some(visible) = admit(item) else {
                    if old.is_some() {
                        self.total = self.total.saturating_sub(1);
                        if !self.complete() {
                            return Applied::Refetch;
                        }
                    }
                    return Applied::Done;
                };
                if old.is_none() {
                    self.total += 1;
                }
                let index = self
                    .items
                    .partition_point(|x| compare(x, &visible) == Ordering::Less);
                if index < self.items.len() {
                    self.items.insert(index, visible);
                    if self.items.len() > limit {
                        self.items.truncate(limit);
                    }
                    return Applied::Done;
                }
                // Sorts after the last window item: it is next only if nothing else is.
                if self.items.len() < limit && self.total == self.items.len() as u64 + 1 {
                    self.items.push(visible);
                    Applied::Done
                } else if old.is_some() {
                    Applied::Refetch
                } else {
                    Applied::Done
                }
            }
        }
    }
}

/// Type erased change: the collection name plus a `Change<C::Item>`.
#[derive(Clone)]
pub(crate) struct ErasedChange {
    pub collection: &'static str,
    pub change: Arc<dyn Any + Send + Sync>,
}

/// One event ready for the wire.
pub(crate) struct OutEvent {
    pub seq: u64,
    pub bytes: Vec<u8>,
    /// `Reset`: the subscription ends after this event.
    pub terminal: bool,
}

/// Type erased server side subscription.
#[async_trait]
#[allow(clippy::double_must_use)]
pub(crate) trait ServerSub<Ctx>: Send + Sync {
    fn collection(&self) -> &'static str;
    /// Load the window from storage and describe it as a `Snapshot` (or `Reset`).
    async fn snapshot(&mut self, ctx: &Ctx) -> OutEvent;
    /// Apply published changes of this collection; `None` when nothing visible changed.
    async fn apply(&mut self, ctx: &Ctx, changes: &[ErasedChange]) -> Option<OutEvent>;
    /// Grow the window by `count` items.
    async fn extend(&mut self, ctx: &Ctx, count: u32) -> Option<OutEvent>;
    /// Move or resize the sliding window and emit a minimal delta.
    async fn move_window(&mut self, ctx: &Ctx, offset: u32, window: u32) -> Option<OutEvent>;
    fn set_window(&mut self, offset: u32, window: u32);
}

/// Creates subscriptions of one collection from wire queries.
pub(crate) trait SubFactory<Ctx>: Send + Sync {
    fn create(
        &self,
        query: &[u8],
        offset: u32,
        window: u32,
    ) -> Result<Box<dyn ServerSub<Ctx>>, ResetReason>;
}

pub(crate) struct TypedFactory<C: Collection, Ctx> {
    pub source: Arc<dyn CollectionSource<C, Ctx>>,
}

impl<C: Collection, Ctx: Send + Sync + 'static> SubFactory<Ctx> for TypedFactory<C, Ctx> {
    fn create(
        &self,
        query: &[u8],
        offset: u32,
        window: u32,
    ) -> Result<Box<dyn ServerSub<Ctx>>, ResetReason> {
        let query: C::Query = codec::decode(query).map_err(|_| ResetReason::InvalidQuery)?;
        Ok(Box::new(TypedSub::<C, Ctx> {
            source: Arc::clone(&self.source),
            query,
            window: LiveWindow::new(offset, window),
            seq: 0,
        }))
    }
}

struct TypedSub<C: Collection, Ctx> {
    source: Arc<dyn CollectionSource<C, Ctx>>,
    query: C::Query,
    window: LiveWindow<C::Item>,
    seq: u64,
}

impl<C: Collection, Ctx: Send + Sync + 'static> TypedSub<C, Ctx> {
    fn event(&mut self, make: impl FnOnce(u64) -> EventOf<C::Item>) -> OutEvent {
        self.seq += 1;
        let event = make(self.seq);
        let terminal = matches!(event, SubscriptionEvent::Reset { .. });
        match codec::encode(&event) {
            Ok(bytes) => OutEvent {
                seq: self.seq,
                bytes,
                terminal,
            },
            Err(e) => {
                tracing::error!(collection = C::NAME, error = %e, "cannot encode event");
                self.reset(ResetReason::Failed)
            }
        }
    }

    fn reset(&mut self, reason: ResetReason) -> OutEvent {
        let event: EventOf<C::Item> = SubscriptionEvent::Reset {
            seq: self.seq,
            reason,
        };
        OutEvent {
            seq: self.seq,
            bytes: codec::encode(&event).unwrap_or_default(),
            terminal: true,
        }
    }

    async fn load(&mut self, ctx: &Ctx) -> Result<(), ResetReason> {
        self.source.authorize(ctx, &self.query)?;
        let window = self
            .source
            .fetch_at(ctx, &self.query, self.window.offset, self.window.limit)
            .await
            .map_err(ResetReason::from)?;
        self.window.items = window.items;
        self.window.total = window.total_count;
        Ok(())
    }

    fn delta(&mut self, old: &[C::Item], old_offset: u32, old_total: u64) -> Option<OutEvent> {
        let ops = diff_list(old, &self.window.items);
        if ops.is_empty() && old_offset == self.window.offset && old_total == self.window.total {
            return None;
        }
        let offset = self.window.offset;
        let total_count = self.window.total;
        Some(self.event(|seq| SubscriptionEvent::Delta {
            seq,
            offset,
            ops,
            total_count,
        }))
    }
}

#[async_trait]
impl<C: Collection, Ctx: Send + Sync + 'static> ServerSub<Ctx> for TypedSub<C, Ctx> {
    fn collection(&self) -> &'static str {
        C::NAME
    }

    async fn snapshot(&mut self, ctx: &Ctx) -> OutEvent {
        if let Err(reason) = self.load(ctx).await {
            self.seq += 1;
            return self.reset(reason);
        }
        let items = self.window.items.clone();
        let offset = self.window.offset;
        let total_count = self.window.total;
        self.event(|seq| SubscriptionEvent::Snapshot {
            seq,
            offset,
            items,
            total_count,
        })
    }

    async fn apply(&mut self, ctx: &Ctx, changes: &[ErasedChange]) -> Option<OutEvent> {
        let old = self.window.items.clone();
        let old_offset = self.window.offset;
        let old_total = self.window.total;
        let mut refetch = false;
        for erased in changes.iter().filter(|c| c.collection == C::NAME) {
            let Some(change) = erased.change.downcast_ref::<Change<C::Item>>() else {
                continue;
            };
            let source = &self.source;
            let query = &self.query;
            let applied = self.window.apply(
                change,
                |item| source.admit(ctx, query, item),
                |a, b| source.compare(query, a, b),
            );
            if applied == Applied::Refetch {
                refetch = true;
                break;
            }
        }
        if refetch && let Err(reason) = self.load(ctx).await {
            self.seq += 1;
            return Some(self.reset(reason));
        }
        self.delta(&old, old_offset, old_total)
    }

    async fn extend(&mut self, ctx: &Ctx, count: u32) -> Option<OutEvent> {
        let old = self.window.items.clone();
        let old_offset = self.window.offset;
        let old_total = self.window.total;
        self.window.limit = self.window.limit.saturating_add(count);
        let fetched = self
            .source
            .fetch(ctx, &self.query, self.window.items.last(), count)
            .await;
        match fetched {
            Ok(more) => {
                for item in more.items {
                    let key = item.get_key();
                    if !self.window.items.iter().any(|i| i.get_key() == key) {
                        self.window.items.push(item);
                    }
                }
                self.window.total = more.total_count;
            }
            Err(e) => {
                tracing::debug!(collection = C::NAME, error = %e, "extend failed");
                if let Err(reason) = self.load(ctx).await {
                    self.seq += 1;
                    return Some(self.reset(reason));
                }
            }
        }
        self.delta(&old, old_offset, old_total)
    }

    async fn move_window(&mut self, ctx: &Ctx, offset: u32, window: u32) -> Option<OutEvent> {
        let old = self.window.items.clone();
        let old_offset = self.window.offset;
        let old_total = self.window.total;
        self.window.offset = offset;
        self.window.limit = window;
        if let Err(reason) = self.load(ctx).await {
            self.seq += 1;
            return Some(self.reset(reason));
        }
        self.delta(&old, old_offset, old_total)
    }

    fn set_window(&mut self, offset: u32, window: u32) {
        self.window.offset = offset;
        self.window.limit = window;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Row {
        id: u32,
        rank: u32,
        visible: bool,
    }

    impl Diffable for Row {
        type Key = u32;
        type Patch = Row;
        fn get_key(&self) -> u32 {
            self.id
        }
        fn diff(&self, new: &Self) -> Option<Row> {
            (self != new).then(|| new.clone())
        }
        fn apply_patch(&mut self, patch: &Row) {
            *self = patch.clone();
        }
        fn to_full_patch(&self) -> Row {
            self.clone()
        }
        fn merge_patch(old: &mut Row, new: &Row) {
            *old = new.clone();
        }
    }

    fn row(id: u32, rank: u32) -> Row {
        Row {
            id,
            rank,
            visible: true,
        }
    }

    fn admit(r: &Row) -> Option<Row> {
        r.visible.then(|| r.clone())
    }

    fn cmp(a: &Row, b: &Row) -> Ordering {
        a.rank.cmp(&b.rank).then(a.id.cmp(&b.id))
    }

    /// Reference: what a fresh fetch of the window would return.
    fn expected(all: &[Row], limit: usize) -> (Vec<Row>, u64) {
        let mut rows: Vec<Row> = all.iter().filter_map(admit).collect();
        rows.sort_by(cmp);
        let total = rows.len() as u64;
        rows.truncate(limit);
        (rows, total)
    }

    fn window_of(all: &[Row], limit: u32) -> LiveWindow<Row> {
        let (items, total) = expected(all, limit as usize);
        LiveWindow {
            items,
            total,
            offset: 0,
            limit,
        }
    }

    /// Apply `change` both to the full data set and to the window; the window must
    /// either match a fresh fetch or ask for a refetch.
    fn step(all: &mut Vec<Row>, w: &mut LiveWindow<Row>, change: Change<Row>) -> Applied {
        match &change {
            Change::Created(r) | Change::Updated(r) => {
                all.retain(|x| x.id != r.id);
                all.push(r.clone());
            }
            Change::Removed(id) => all.retain(|x| x.id != *id),
        }
        let res = w.apply(&change, admit, cmp);
        if res == Applied::Done {
            let (items, total) = expected(all, w.limit as usize);
            assert_eq!(w.items, items, "after {change:?}");
            assert_eq!(w.total, total, "after {change:?}");
        } else {
            *w = window_of(all, w.limit);
        }
        res
    }

    #[test]
    fn small_result_is_maintained_in_memory() {
        let mut all = vec![row(1, 10), row(2, 20)];
        let mut w = window_of(&all, 10);
        assert_eq!(
            step(&mut all, &mut w, Change::Created(row(3, 15))),
            Applied::Done
        );
        assert_eq!(
            step(&mut all, &mut w, Change::Updated(row(1, 30))),
            Applied::Done
        );
        let hidden = Row {
            visible: false,
            ..row(2, 20)
        };
        assert_eq!(
            step(&mut all, &mut w, Change::Updated(hidden)),
            Applied::Done
        );
        assert_eq!(step(&mut all, &mut w, Change::Removed(3)), Applied::Done);
        assert_eq!(
            step(&mut all, &mut w, Change::Updated(row(9, 1))),
            Applied::Done
        );
    }

    #[test]
    fn full_window_refetches_only_when_needed() {
        let mut all: Vec<Row> = (1..=10).map(|i| row(i, i * 10)).collect();
        let mut w = window_of(&all, 3);
        // New item sorting first: inserted, last one pushed out.
        assert_eq!(
            step(&mut all, &mut w, Change::Created(row(11, 5))),
            Applied::Done
        );
        // New item far below the window: only the total changes.
        assert_eq!(
            step(&mut all, &mut w, Change::Created(row(12, 500))),
            Applied::Done
        );
        // Removing a window item needs a fill from storage.
        assert_eq!(
            step(&mut all, &mut w, Change::Removed(11)),
            Applied::Refetch
        );
        // An update outside the window: membership before is unknown.
        assert_eq!(
            step(&mut all, &mut w, Change::Updated(row(7, 70))),
            Applied::Refetch
        );
        // Reordering inside the window.
        assert_eq!(
            step(&mut all, &mut w, Change::Updated(row(2, 11))),
            Applied::Done
        );
    }

    #[test]
    fn randomized_changes_never_diverge() {
        let mut seed = 0x2545_f491_u64;
        let mut next = move |m: u64| {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (seed >> 33) % m
        };
        for limit in [1u32, 3, 8, 50] {
            let mut all: Vec<Row> = (1..=12).map(|i| row(i, (i * 7) % 13)).collect();
            let mut w = window_of(&all, limit);
            for _ in 0..500 {
                let id = next(20) as u32 + 1;
                let change = match next(4) {
                    0 => Change::Removed(id),
                    1 if all.iter().all(|r| r.id != id) => {
                        Change::Created(row(id, next(30) as u32))
                    }
                    _ => Change::Updated(Row {
                        id,
                        rank: next(30) as u32,
                        visible: next(5) != 0,
                    }),
                };
                // `Updated` of a row that does not exist yet behaves like an insert.
                step(&mut all, &mut w, change);
            }
        }
    }
}
