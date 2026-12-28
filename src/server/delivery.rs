use super::collection::OutEvent;
use super::hub::{HubInner, SessionCell, SessionState, SubEntry, SubscriptionHub};
use crate::codec::{PostcardCodec, ProtocolCodec};
use crate::error::CoreError;
use crate::wire::{ServerPush, SubId};
use pv_link::{ConnectionHandle, Priority, TransportError};
use std::sync::Arc;
use std::time::Duration;

impl<Ctx: Clone + Send + Sync + 'static> SubscriptionHub<Ctx> {
    /// Buffer and send an event; returns `true` if the subscription ended.
    pub(super) fn emit(
        &self,
        entry: &mut SubEntry<Ctx>,
        conn: Option<&ConnectionHandle>,
        event: OutEvent,
    ) -> bool {
        let config = &self.inner.config;
        entry.buffer_bytes += event.bytes.len();
        entry.buffer.push_back((event.seq, event.bytes.clone()));
        while entry.buffer.len() > config.buffer_events || entry.buffer_bytes > config.buffer_bytes
        {
            match entry.buffer.pop_front() {
                Some((_, b)) => entry.buffer_bytes -= b.len(),
                None => break,
            }
        }
        if !entry.lost && !self.push(conn, entry.spec.sub_id, event.bytes) {
            entry.lost = conn.is_some();
        }
        event.terminal
    }

    /// Send one encoded subscription event; `false` if it was not queued.
    pub(super) fn push(
        &self,
        conn: Option<&ConnectionHandle>,
        sub_id: SubId,
        event: Vec<u8>,
    ) -> bool {
        let Some(conn) = conn else {
            return false;
        };
        let push = ServerPush::Subscription { sub_id, event };
        let bytes = match PostcardCodec::serialize(&push) {
            Ok(b) => b,
            Err(e) => {
                tracing::error!(error = %e, "cannot encode push");
                return false;
            }
        };
        match conn.try_push_event(bytes, Priority::Normal) {
            Ok(()) => true,
            Err(TransportError::BufferFull) => {
                tracing::debug!(%sub_id, "send queue full, subscription marked for snapshot");
                false
            }
            Err(e) => {
                tracing::debug!(%sub_id, error = %e, "push failed");
                false
            }
        }
    }

    pub(super) fn send_reset(
        &self,
        conn: Option<&ConnectionHandle>,
        sub_id: SubId,
        reason: crate::wire::ResetReason,
    ) {
        // Reset of a subscription that never had state: the payload type does not matter
        // for the `Reset` variant, so encode it with unit item types.
        let event: crate::wire::SubscriptionEvent<(), (), ()> =
            crate::wire::SubscriptionEvent::Reset { seq: 1, reason };
        match PostcardCodec::serialize(&event) {
            Ok(bytes) => {
                self.push(conn, sub_id, bytes);
            }
            Err(e) => {
                tracing::error!(%sub_id, error = %e, "cannot encode reset event");
            }
        }
    }

    /// Apply pending changes (and retry lost subscriptions) of one session.
    pub(super) async fn flush(&self, cell: &SessionCell<Ctx>) -> bool {
        let changes = std::mem::take(&mut *cell.pending.lock());
        let refresh = std::mem::take(&mut *cell.refresh.lock());
        let mut state = cell.state.lock().await;
        let SessionState {
            ctx, conn, subs, ..
        } = &mut *state;
        let mut ended = Vec::new();
        let mut still_lost = false;
        for (sub_id, entry) in subs.iter_mut() {
            let event =
                if (entry.lost && conn.is_some()) || refresh.contains(&entry.sub.collection()) {
                    entry.lost = false;
                    Some(entry.sub.snapshot(ctx).await)
                } else if changes
                    .iter()
                    .any(|c| c.collection == entry.sub.collection())
                {
                    entry.sub.apply(ctx, &changes).await
                } else {
                    None
                };
            if let Some(event) = event
                && self.emit(entry, conn.as_ref(), event)
            {
                ended.push(*sub_id);
            }
            still_lost |= entry.lost && conn.is_some();
        }
        for sub_id in ended {
            subs.remove(&sub_id);
        }
        still_lost
    }
}

/// Buffered events after `last`, or `None` if the buffer does not reach back that far.
pub(super) fn replay_from<Ctx>(entry: &SubEntry<Ctx>, last: u64) -> Option<Vec<Vec<u8>>> {
    let newest = entry.buffer.back().map(|(seq, _)| *seq)?;
    if last >= newest {
        return Some(Vec::new());
    }
    let oldest = entry.buffer.front().map(|(seq, _)| *seq)?;
    if oldest > last + 1 {
        return None;
    }
    Some(
        entry
            .buffer
            .iter()
            .filter(|(seq, _)| *seq > last)
            .map(|(_, b)| b.clone())
            .collect(),
    )
}

/// Merge changes for `coalesce`, then apply them to the session's subscriptions.
pub(super) async fn flusher<Ctx: Clone + Send + Sync + 'static>(
    hub: SubscriptionHub<Ctx>,
    cell: Arc<SessionCell<Ctx>>,
) {
    let coalesce = hub.config().coalesce;
    let retry = hub.config().lost_retry;
    let mut lost = false;
    loop {
        let wait = if lost { retry } else { Duration::MAX };
        tokio::select! {
            _ = cell.stop.cancelled() => break,
            _ = cell.wake.notified() => {}
            _ = tokio::time::sleep(wait.min(Duration::from_secs(3600))) => {
                if !lost {
                    continue;
                }
            }
        }
        tokio::select! {
            _ = cell.stop.cancelled() => break,
            _ = tokio::time::sleep(coalesce) => {}
        }
        lost = hub.flush(&cell).await;
    }
    tracing::trace!(session = ?cell.id, "session flusher finished");
}

/// Drop sessions detached for longer than the TTL.
pub(super) async fn reaper<Ctx: Clone + Send + Sync + 'static>(
    hub: std::sync::Weak<HubInner<Ctx>>,
) {
    let period = match hub.upgrade() {
        Some(inner) => {
            (inner.config.session_ttl / 4).clamp(Duration::from_millis(10), Duration::from_secs(5))
        }
        None => return,
    };
    loop {
        tokio::time::sleep(period).await;
        let Some(inner) = hub.upgrade() else {
            return;
        };
        if inner.stop.is_cancelled() {
            return;
        }
        let ttl = inner.config.session_ttl;
        let cells: Vec<_> = inner.sessions.lock().values().cloned().collect();
        for cell in cells {
            let expired = match cell.state.try_lock() {
                Ok(state) => state.detached_at.is_some_and(|at| at.elapsed() >= ttl),
                Err(_) => false,
            };
            if expired {
                inner.sessions.lock().remove(&cell.id);
                cell.stop.cancel();
                tracing::debug!(session = ?cell.id, "subscription session expired");
            }
        }
    }
}

impl From<CoreError> for crate::wire::ResetReason {
    fn from(e: CoreError) -> Self {
        match e {
            CoreError::AccessDenied => Self::AccessDenied,
            CoreError::Validation { .. } | CoreError::BadRequest => Self::InvalidQuery,
            _ => Self::Failed,
        }
    }
}
