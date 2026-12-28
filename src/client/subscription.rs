//! Client side subscription: local copy of the window and the application handle.

use super::session::{Command, Outcome, SubState};
use crate::codec::{PostcardCodec, ProtocolCodec};
use crate::diff::Diffable;
use crate::list::{ItemChange, apply_list_tracked, diff_list};
use crate::request::Collection;
use crate::wire::{EventOf, ResetReason, SubId, SubscriptionEvent};
use std::sync::Arc;
use tokio::sync::mpsc;

/// What changed in a subscription, in application terms.
#[derive(Debug, Clone)]
pub enum SubscriptionUpdate<T: Diffable> {
    /// `changes` turn the previous `items` into these `items` (indices are sequential steps).
    /// The first update after `watch` is the initial content (all `Inserted`).
    Changes {
        changes: Vec<ItemChange<T::Key>>,
        items: Arc<Vec<T>>,
        total_count: u64,
    },
    /// The server terminated the subscription; no further updates follow.
    Reset(ResetReason),
}

/// Handle of a live subscription. Dropping it unsubscribes.
pub struct Subscription<C: Collection> {
    sub_id: SubId,
    updates: mpsc::UnboundedReceiver<SubscriptionUpdate<C::Item>>,
    commands: mpsc::UnboundedSender<Command>,
    items: Arc<Vec<C::Item>>,
    total_count: u64,
}

impl<C: Collection> Subscription<C> {
    pub(crate) fn new(
        sub_id: SubId,
        updates: mpsc::UnboundedReceiver<SubscriptionUpdate<C::Item>>,
        commands: mpsc::UnboundedSender<Command>,
    ) -> Self {
        Self {
            sub_id,
            updates,
            commands,
            items: Arc::new(Vec::new()),
            total_count: 0,
        }
    }

    pub fn id(&self) -> SubId {
        self.sub_id
    }

    /// Next update; `None` after `Reset` or when the client is gone.
    pub async fn next(&mut self) -> Option<SubscriptionUpdate<C::Item>> {
        let update = self.updates.recv().await?;
        if let SubscriptionUpdate::Changes {
            items, total_count, ..
        } = &update
        {
            self.items = Arc::clone(items);
            self.total_count = *total_count;
        }
        Some(update)
    }

    /// Window content as of the last update returned by `next`.
    pub fn items(&self) -> &Arc<Vec<C::Item>> {
        &self.items
    }

    /// Number of items matching the query, as of the last update.
    pub fn total_count(&self) -> u64 {
        self.total_count
    }

    /// Load `count` more items (infinite scroll); they arrive as `Inserted` changes.
    pub fn extend(&self, count: u32) {
        let _ = self.commands.send(Command::Extend {
            sub_id: self.sub_id,
            count,
        });
    }
}

impl<C: Collection> Drop for Subscription<C> {
    fn drop(&mut self) {
        let _ = self.commands.send(Command::Unwatch {
            sub_id: self.sub_id,
        });
    }
}

/// Local copy of one subscription kept by the session task.
pub(crate) struct TypedSub<C: Collection> {
    items: Arc<Vec<C::Item>>,
    last_seq: Option<u64>,
    /// A resync was requested; deltas are ignored until the next snapshot.
    awaiting_snapshot: bool,
    updates: mpsc::UnboundedSender<SubscriptionUpdate<C::Item>>,
}

impl<C: Collection> TypedSub<C> {
    pub(crate) fn new(updates: mpsc::UnboundedSender<SubscriptionUpdate<C::Item>>) -> Self {
        Self {
            items: Arc::new(Vec::new()),
            last_seq: None,
            awaiting_snapshot: false,
            updates,
        }
    }

    fn resync(&mut self) -> Outcome {
        self.awaiting_snapshot = true;
        Outcome::Resync
    }

    fn publish(&self, changes: Vec<ItemChange<<C::Item as Diffable>::Key>>, total_count: u64) {
        let _ = self.updates.send(SubscriptionUpdate::Changes {
            changes,
            items: Arc::clone(&self.items),
            total_count,
        });
    }
}

impl<C: Collection> SubState for TypedSub<C> {
    fn last_seq(&self) -> Option<u64> {
        if self.awaiting_snapshot {
            None
        } else {
            self.last_seq
        }
    }

    fn is_closed(&self) -> bool {
        self.updates.is_closed()
    }

    fn on_event(&mut self, payload: &[u8]) -> Outcome {
        let event: EventOf<C::Item> = match PostcardCodec::deserialize(payload) {
            Ok(e) => e,
            Err(e) => {
                tracing::warn!(collection = C::NAME, error = %e, "undecodable subscription event");
                return self.resync();
            }
        };
        match event {
            SubscriptionEvent::Snapshot {
                seq,
                items,
                total_count,
            } => {
                // Report the snapshot as a difference to what the application already shows.
                let ops = diff_list(&self.items, &items);
                let current = Arc::make_mut(&mut self.items);
                let changes = match apply_list_tracked(current, &ops) {
                    Ok(changes) => changes,
                    Err(e) => {
                        tracing::warn!(collection = C::NAME, error = %e, "snapshot diff failed");
                        *current = items;
                        Vec::new()
                    }
                };
                self.last_seq = Some(seq);
                self.awaiting_snapshot = false;
                self.publish(changes, total_count);
                Outcome::Applied
            }
            SubscriptionEvent::Delta {
                seq,
                ops,
                total_count,
            } => {
                if self.awaiting_snapshot {
                    return Outcome::Applied;
                }
                let Some(last) = self.last_seq else {
                    return self.resync();
                };
                if seq <= last {
                    // Replayed from the server buffer and already applied.
                    return Outcome::Applied;
                }
                if seq != last + 1 {
                    tracing::debug!(
                        collection = C::NAME,
                        last,
                        seq,
                        "gap in subscription events"
                    );
                    return self.resync();
                }
                let current = Arc::make_mut(&mut self.items);
                match apply_list_tracked(current, &ops) {
                    Ok(changes) => {
                        self.last_seq = Some(seq);
                        self.publish(changes, total_count);
                        Outcome::Applied
                    }
                    Err(e) => {
                        tracing::warn!(collection = C::NAME, error = %e, "local copy diverged");
                        self.resync()
                    }
                }
            }
            SubscriptionEvent::Reset { reason, .. } => {
                let _ = self.updates.send(SubscriptionUpdate::Reset(reason));
                Outcome::Closed
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::PostcardCodec;
    use crate::list::{ListOp, Position};
    use serde::{Deserialize, Serialize};

    type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct TestItem {
        id: u32,
        val: u32,
    }

    impl Diffable for TestItem {
        type Key = u32;
        type Patch = TestItem;

        fn get_key(&self) -> u32 {
            self.id
        }

        fn diff(&self, new: &Self) -> Option<TestItem> {
            (self != new).then(|| new.clone())
        }

        fn apply_patch(&mut self, patch: &TestItem) {
            *self = patch.clone();
        }

        fn to_full_patch(&self) -> TestItem {
            self.clone()
        }

        fn merge_patch(old: &mut TestItem, new: &TestItem) {
            *old = new.clone();
        }
    }

    struct TestCollection;

    impl Collection for TestCollection {
        const NAME: &'static str = "test";
        type Item = TestItem;
        type Query = ();
    }

    fn item(id: u32, val: u32) -> TestItem {
        TestItem { id, val }
    }

    #[test]
    fn seq_gap_triggers_resync_and_ignores_deltas_until_snapshot() -> TestResult {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut sub = TypedSub::<TestCollection>::new(tx);

        let snap: EventOf<TestItem> = SubscriptionEvent::Snapshot {
            seq: 1,
            items: vec![item(1, 10)],
            total_count: 1,
        };
        let outcome = sub.on_event(&PostcardCodec::serialize(&snap)?);
        assert!(matches!(outcome, Outcome::Applied));
        let update = rx
            .try_recv()
            .map_err(|_| "missing initial snapshot update")?;
        assert!(matches!(update, SubscriptionUpdate::Changes { .. }));

        // Delta with a seq gap (seq 3 instead of 2) -> Outcome::Resync
        let delta_gap: EventOf<TestItem> = SubscriptionEvent::Delta {
            seq: 3,
            ops: vec![ListOp::Insert {
                item: item(2, 20),
                at: Position::After(1),
            }],
            total_count: 2,
        };
        let outcome = sub.on_event(&PostcardCodec::serialize(&delta_gap)?);
        assert!(matches!(outcome, Outcome::Resync));
        assert!(rx.try_recv().is_err(), "no update should be sent on resync");

        // Further deltas are ignored (no update sent) while awaiting snapshot
        let delta_ignored: EventOf<TestItem> = SubscriptionEvent::Delta {
            seq: 4,
            ops: vec![ListOp::Insert {
                item: item(3, 30),
                at: Position::After(1),
            }],
            total_count: 3,
        };
        let outcome = sub.on_event(&PostcardCodec::serialize(&delta_ignored)?);
        assert!(matches!(outcome, Outcome::Applied));
        assert!(
            rx.try_recv().is_err(),
            "delta must be ignored while awaiting snapshot"
        );

        // Next snapshot arrives at seq 5
        let snap2: EventOf<TestItem> = SubscriptionEvent::Snapshot {
            seq: 5,
            items: vec![item(1, 10), item(2, 20)],
            total_count: 2,
        };
        let outcome = sub.on_event(&PostcardCodec::serialize(&snap2)?);
        assert!(matches!(outcome, Outcome::Applied));
        let update = rx.try_recv().map_err(|_| "missing snapshot update")?;
        assert!(matches!(update, SubscriptionUpdate::Changes { .. }));

        // After snapshot, deltas apply again at seq 6
        let delta_ok: EventOf<TestItem> = SubscriptionEvent::Delta {
            seq: 6,
            ops: vec![ListOp::Insert {
                item: item(3, 30),
                at: Position::After(2),
            }],
            total_count: 3,
        };
        let outcome = sub.on_event(&PostcardCodec::serialize(&delta_ok)?);
        assert!(matches!(outcome, Outcome::Applied));
        let update = rx
            .try_recv()
            .map_err(|_| "missing delta update after snapshot")?;
        assert!(matches!(update, SubscriptionUpdate::Changes { .. }));

        Ok(())
    }

    #[test]
    fn duplicate_delta_is_ignored() -> TestResult {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut sub = TypedSub::<TestCollection>::new(tx);

        let snap: EventOf<TestItem> = SubscriptionEvent::Snapshot {
            seq: 1,
            items: vec![item(1, 10)],
            total_count: 1,
        };
        sub.on_event(&PostcardCodec::serialize(&snap)?);
        rx.try_recv().map_err(|_| "missing snapshot update")?;

        let delta: EventOf<TestItem> = SubscriptionEvent::Delta {
            seq: 2,
            ops: vec![ListOp::Insert {
                item: item(2, 20),
                at: Position::After(1),
            }],
            total_count: 2,
        };
        let outcome = sub.on_event(&PostcardCodec::serialize(&delta)?);
        assert!(matches!(outcome, Outcome::Applied));
        rx.try_recv().map_err(|_| "missing delta update")?;

        // Duplicate delta (seq <= last) is ignored
        let outcome = sub.on_event(&PostcardCodec::serialize(&delta)?);
        assert!(matches!(outcome, Outcome::Applied));
        assert!(
            rx.try_recv().is_err(),
            "duplicate delta must not send update"
        );

        // Older delta (seq 1 <= last 2) is also ignored
        let old_delta: EventOf<TestItem> = SubscriptionEvent::Delta {
            seq: 1,
            ops: vec![],
            total_count: 2,
        };
        let outcome = sub.on_event(&PostcardCodec::serialize(&old_delta)?);
        assert!(matches!(outcome, Outcome::Applied));
        assert!(rx.try_recv().is_err(), "old delta must not send update");

        Ok(())
    }

    #[test]
    fn delta_whose_ops_do_not_apply_triggers_resync() -> TestResult {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut sub = TypedSub::<TestCollection>::new(tx);

        let snap: EventOf<TestItem> = SubscriptionEvent::Snapshot {
            seq: 1,
            items: vec![item(1, 10)],
            total_count: 1,
        };
        sub.on_event(&PostcardCodec::serialize(&snap)?);
        rx.try_recv().map_err(|_| "missing snapshot update")?;

        // Delta whose ops fail to apply (missing key 999) -> Outcome::Resync
        let delta_diverged: EventOf<TestItem> = SubscriptionEvent::Delta {
            seq: 2,
            ops: vec![ListOp::Remove { key: 999 }],
            total_count: 1,
        };
        let outcome = sub.on_event(&PostcardCodec::serialize(&delta_diverged)?);
        assert!(matches!(outcome, Outcome::Resync));
        assert!(
            rx.try_recv().is_err(),
            "no update should be sent on diverged delta"
        );

        Ok(())
    }

    #[test]
    fn snapshot_after_local_changes_produces_only_difference() -> TestResult {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut sub = TypedSub::<TestCollection>::new(tx);

        let snap1: EventOf<TestItem> = SubscriptionEvent::Snapshot {
            seq: 1,
            items: vec![item(1, 10), item(2, 20), item(3, 30)],
            total_count: 3,
        };
        sub.on_event(&PostcardCodec::serialize(&snap1)?);
        rx.try_recv()
            .map_err(|_| "missing initial snapshot update")?;

        let delta: EventOf<TestItem> = SubscriptionEvent::Delta {
            seq: 2,
            ops: vec![ListOp::Insert {
                item: item(4, 40),
                at: Position::After(3),
            }],
            total_count: 4,
        };
        sub.on_event(&PostcardCodec::serialize(&delta)?);
        rx.try_recv().map_err(|_| "missing delta update")?;

        // Snapshot at seq 3 with items [1, 3, 4, 5] (item 2 removed, item 5 inserted)
        let snap2: EventOf<TestItem> = SubscriptionEvent::Snapshot {
            seq: 3,
            items: vec![item(1, 10), item(3, 30), item(4, 40), item(5, 50)],
            total_count: 4,
        };
        let outcome = sub.on_event(&PostcardCodec::serialize(&snap2)?);
        assert!(matches!(outcome, Outcome::Applied));

        let update = rx.try_recv().map_err(|_| "missing snapshot update")?;
        let SubscriptionUpdate::Changes {
            changes,
            items,
            total_count,
        } = update
        else {
            return Err("expected Changes update".into());
        };
        assert_eq!(total_count, 4);
        assert_eq!(
            items.as_slice(),
            &[item(1, 10), item(3, 30), item(4, 40), item(5, 50)]
        );
        assert_eq!(changes.len(), 2);
        assert!(
            changes
                .iter()
                .any(|c| matches!(c, ItemChange::Removed { key: 2, .. }))
        );
        assert!(
            changes
                .iter()
                .any(|c| matches!(c, ItemChange::Inserted { key: 5, .. }))
        );

        Ok(())
    }

    #[test]
    fn reset_closes_subscription_and_sends_reset_update() -> TestResult {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut sub = TypedSub::<TestCollection>::new(tx);

        let snap: EventOf<TestItem> = SubscriptionEvent::Snapshot {
            seq: 1,
            items: vec![item(1, 10)],
            total_count: 1,
        };
        sub.on_event(&PostcardCodec::serialize(&snap)?);
        rx.try_recv().map_err(|_| "missing snapshot update")?;

        let reset: EventOf<TestItem> = SubscriptionEvent::Reset {
            seq: 2,
            reason: ResetReason::AccessDenied,
        };
        let outcome = sub.on_event(&PostcardCodec::serialize(&reset)?);
        assert!(matches!(outcome, Outcome::Closed));

        let update = rx.try_recv().map_err(|_| "missing reset update")?;
        assert!(matches!(
            update,
            SubscriptionUpdate::Reset(ResetReason::AccessDenied)
        ));

        Ok(())
    }
}
