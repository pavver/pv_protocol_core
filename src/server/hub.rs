//! Subscription sessions: per-device state that survives reconnects for the session TTL.

use super::delivery::{flusher, reaper, replay_from};

use super::collection::{
    Change, CollectionSource, ErasedChange, ServerSub, SubFactory, TypedFactory,
};
use crate::error::Fault;
use crate::request::Collection;
use crate::wire::{SessionId, SessionRequest, SessionResponse, SubId, WatchSpec};
use parking_lot::{Mutex, RwLock};
use pv_link::{CloseReason, ConnectionHandle, PublicKey};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Limits and timers of subscription sessions.
#[derive(Debug, Clone)]
pub struct HubConfig {
    /// A detached session is dropped after this long.
    pub session_ttl: Duration,
    /// Changes published within this window are merged into one event per subscription.
    pub coalesce: Duration,
    /// Events kept per subscription for resuming after a reconnect.
    pub buffer_events: usize,
    /// Bytes of events kept per subscription.
    pub buffer_bytes: usize,
    /// Retry interval for subscriptions whose events did not fit the send queue.
    pub lost_retry: Duration,
    /// Maximum allowed window size per subscription.
    pub max_window: u32,
    /// Maximum concurrent subscriptions allowed in one session.
    pub max_subs_per_session: usize,
}

impl Default for HubConfig {
    fn default() -> Self {
        Self {
            session_ttl: Duration::from_secs(10 * 60),
            coalesce: Duration::from_millis(50),
            buffer_events: 256,
            buffer_bytes: 1024 * 1024,
            lost_retry: Duration::from_secs(1),
            max_window: 10_000,
            max_subs_per_session: 256,
        }
    }
}

/// Publishes changes and owns all subscription sessions. Cheap to clone.
pub struct SubscriptionHub<Ctx> {
    pub(super) inner: Arc<HubInner<Ctx>>,
}

impl<Ctx> Clone for SubscriptionHub<Ctx> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

pub(super) struct HubInner<Ctx> {
    pub(super) config: HubConfig,
    factories: RwLock<HashMap<&'static str, Arc<dyn SubFactory<Ctx>>>>,
    pub(super) sessions: Mutex<HashMap<SessionId, Arc<SessionCell<Ctx>>>>,
    /// Current connection of every device (an older one is closed with `Replaced`).
    devices: Mutex<HashMap<PublicKey, ConnectionHandle>>,
    pub(super) stop: CancellationToken,
}

pub(crate) struct SessionCell<Ctx> {
    pub(super) id: SessionId,
    peer: PublicKey,
    pub(super) pending: Mutex<Vec<ErasedChange>>,
    /// Collections whose subscriptions must be re-read (`SubscriptionHub::refresh`).
    pub(super) refresh: Mutex<Vec<&'static str>>,
    pub(super) wake: Notify,
    pub(super) state: tokio::sync::Mutex<SessionState<Ctx>>,
    pub(super) stop: CancellationToken,
}

pub(super) struct SessionState<Ctx> {
    pub(super) ctx: Ctx,
    pub(super) conn: Option<ConnectionHandle>,
    pub(super) detached_at: Option<Instant>,
    pub(super) subs: HashMap<SubId, SubEntry<Ctx>>,
}

pub(super) struct SubEntry<Ctx> {
    pub(super) spec: WatchSpec,
    pub(super) sub: Box<dyn ServerSub<Ctx>>,
    /// Recent events for resuming, oldest first.
    pub(super) buffer: VecDeque<(u64, Vec<u8>)>,
    pub(super) buffer_bytes: usize,
    /// Events were not delivered (send queue full): a snapshot is due.
    pub(super) lost: bool,
}

impl<Ctx: Clone + Send + Sync + 'static> SubscriptionHub<Ctx> {
    /// Create the hub and start its session reaper (requires a Tokio runtime).
    pub fn new(config: HubConfig) -> Self {
        let inner = Arc::new(HubInner {
            config,
            factories: RwLock::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
            devices: Mutex::new(HashMap::new()),
            stop: CancellationToken::new(),
        });
        tokio::spawn(reaper(Arc::downgrade(&inner)));
        Self { inner }
    }

    /// Register the data source of collection `C`.
    pub fn register<C, S>(&self, source: S) -> &Self
    where
        C: Collection,
        S: CollectionSource<C, Ctx>,
    {
        let factory = TypedFactory::<C, Ctx> {
            source: Arc::new(source),
        };
        self.inner
            .factories
            .write()
            .insert(C::NAME, Arc::new(factory));
        self
    }

    /// Names of registered collections.
    pub fn collections(&self) -> Vec<&'static str> {
        self.inner.factories.read().keys().copied().collect()
    }

    /// Publish a stored change of collection `C` to every subscription.
    pub fn publish<C: Collection>(&self, change: Change<C::Item>) {
        let erased = ErasedChange {
            collection: C::NAME,
            change: Arc::new(change),
        };
        let sessions: Vec<_> = self.inner.sessions.lock().values().cloned().collect();
        for cell in sessions {
            cell.pending.lock().push(erased.clone());
            cell.wake.notify_one();
        }
    }

    /// Re-read every subscription of collection `C` from its source and send a snapshot.
    ///
    /// For producers that lost track of their changes (for example a lagged broadcast):
    /// clients receive the difference to their local copy, nothing is lost silently.
    pub fn refresh<C: Collection>(&self) {
        let sessions: Vec<_> = self.inner.sessions.lock().values().cloned().collect();
        for cell in sessions {
            cell.refresh.lock().push(C::NAME);
            cell.wake.notify_one();
        }
    }

    /// Stop all session tasks.
    pub fn shutdown(&self) {
        self.inner.stop.cancel();
    }

    pub(crate) fn config(&self) -> &HubConfig {
        &self.inner.config
    }

    /// Track the device's current connection and close its previous one.
    pub(crate) fn connection_opened(&self, handle: &ConnectionHandle) {
        let previous = self
            .inner
            .devices
            .lock()
            .insert(*handle.peer_key(), handle.clone());
        if let Some(old) = previous
            && old.id() != handle.id()
            && old.is_open()
        {
            tracing::debug!(old = %old.id(), new = %handle.id(), "device reconnected, closing old connection");
            old.close(CloseReason::Replaced);
        }
    }

    pub(crate) async fn connection_closed(
        &self,
        handle: &ConnectionHandle,
        session: Option<Arc<SessionCell<Ctx>>>,
    ) {
        {
            let mut devices = self.inner.devices.lock();
            if devices
                .get(handle.peer_key())
                .is_some_and(|h| h.id() == handle.id())
            {
                devices.remove(handle.peer_key());
            }
        }
        if let Some(cell) = session {
            let mut state = cell.state.lock().await;
            if state.conn.as_ref().is_some_and(|c| c.id() == handle.id()) {
                state.conn = None;
                state.detached_at = Some(Instant::now());
            }
        }
    }

    /// Dispatch one `SessionRequest` for a connection.
    pub(crate) async fn handle_session_request(
        &self,
        session: &mut Option<Arc<SessionCell<Ctx>>>,
        handle: &ConnectionHandle,
        ctx: &Ctx,
        request: SessionRequest,
    ) -> Result<SessionResponse, Fault<()>> {
        match request {
            SessionRequest::Hello {
                session_id,
                subscriptions,
            } => {
                let (cell, response) = self
                    .hello(handle, ctx.clone(), session_id, subscriptions)
                    .await;
                *session = Some(cell);
                Ok(response)
            }
            SessionRequest::Watch(spec) => {
                self.watch(session, handle, ctx, spec).await;
                Ok(SessionResponse::Done)
            }
            SessionRequest::Extend { sub_id, count } => {
                if let Some(cell) = session {
                    self.extend(cell, sub_id, count).await;
                }
                Ok(SessionResponse::Done)
            }
            SessionRequest::SetWindow {
                sub_id,
                offset,
                window,
            } => {
                if let Some(cell) = session {
                    self.set_window(cell, sub_id, offset, window).await;
                }
                Ok(SessionResponse::Done)
            }
            SessionRequest::Unwatch { sub_id } => {
                if let Some(cell) = session {
                    self.unwatch(cell, sub_id).await;
                }
                Ok(SessionResponse::Done)
            }
            SessionRequest::Resync { sub_id } => {
                if let Some(cell) = session {
                    self.resync(cell, sub_id).await;
                }
                Ok(SessionResponse::Done)
            }
        }
    }

    /// `Hello`: resume the device's session or start a new one, then bring every
    /// listed subscription up to date (buffered events or a snapshot).
    pub(crate) async fn hello(
        &self,
        handle: &ConnectionHandle,
        ctx: Ctx,
        session_id: Option<SessionId>,
        subscriptions: Vec<WatchSpec>,
    ) -> (Arc<SessionCell<Ctx>>, SessionResponse) {
        let peer = *handle.peer_key();
        let existing = session_id.and_then(|id| {
            let sessions = self.inner.sessions.lock();
            sessions.get(&id).filter(|c| c.peer == peer).cloned()
        });
        let resumed = existing.is_some();
        let cell = match existing {
            Some(cell) => cell,
            None => self.create_session(peer, ctx.clone(), Some(handle.clone())),
        };
        let mut state = cell.state.lock().await;
        state.ctx = ctx;
        state.conn = Some(handle.clone());
        state.detached_at = None;

        let mut old = std::mem::take(&mut state.subs);
        for spec in subscriptions {
            let sub_id = spec.sub_id;
            match old.remove(&sub_id) {
                Some(entry)
                    if entry.spec.collection == spec.collection
                        && entry.spec.query == spec.query =>
                {
                    self.resume_sub(&mut state, entry, spec).await;
                }
                _ => self.start_sub(&mut state, spec).await,
            }
        }
        drop(state);
        // Retries subscriptions whose replay did not fit the send queue.
        cell.wake.notify_one();
        let response = SessionResponse::Hello {
            session_id: cell.id,
            resumed,
        };
        (cell, response)
    }

    /// `Watch` on a connection; creates a session if `Hello` was not sent.
    pub(crate) async fn watch(
        &self,
        session: &mut Option<Arc<SessionCell<Ctx>>>,
        handle: &ConnectionHandle,
        ctx: &Ctx,
        spec: WatchSpec,
    ) {
        let cell = self.ensure_session(session, handle, ctx);
        let mut state = cell.state.lock().await;
        state.subs.remove(&spec.sub_id);
        self.start_sub(&mut state, spec).await;
    }

    pub(crate) async fn extend(&self, cell: &SessionCell<Ctx>, sub_id: SubId, count: u32) {
        let mut state = cell.state.lock().await;
        let SessionState {
            ctx, conn, subs, ..
        } = &mut *state;
        let Some(entry) = subs.get_mut(&sub_id) else {
            return;
        };
        let max_window = self.inner.config.max_window;
        let allowed_add = max_window.saturating_sub(entry.spec.window);
        let delta = count.min(allowed_add);
        if delta == 0 {
            return;
        }
        entry.spec.window = entry.spec.window.saturating_add(delta);
        if let Some(event) = entry.sub.extend(ctx, delta).await {
            let terminal = self.emit(entry, conn.as_ref(), event);
            if terminal {
                subs.remove(&sub_id);
            }
        }
    }

    pub(crate) async fn set_window(
        &self,
        cell: &SessionCell<Ctx>,
        sub_id: SubId,
        offset: u32,
        window: u32,
    ) {
        let mut state = cell.state.lock().await;
        let SessionState {
            ctx, conn, subs, ..
        } = &mut *state;
        let Some(entry) = subs.get_mut(&sub_id) else {
            return;
        };
        let clamped_window = window.min(self.inner.config.max_window);
        if entry.spec.offset == offset && entry.spec.window == clamped_window {
            return;
        }
        entry.spec.offset = offset;
        entry.spec.window = clamped_window;
        if let Some(event) = entry.sub.move_window(ctx, offset, clamped_window).await {
            let terminal = self.emit(entry, conn.as_ref(), event);
            if terminal {
                subs.remove(&sub_id);
            }
        }
    }

    pub(crate) async fn unwatch(&self, cell: &SessionCell<Ctx>, sub_id: SubId) {
        cell.state.lock().await.subs.remove(&sub_id);
    }

    pub(crate) async fn resync(&self, cell: &SessionCell<Ctx>, sub_id: SubId) {
        let mut state = cell.state.lock().await;
        let SessionState {
            ctx, conn, subs, ..
        } = &mut *state;
        let Some(entry) = subs.get_mut(&sub_id) else {
            return;
        };
        let event = entry.sub.snapshot(ctx).await;
        entry.lost = false;
        if self.emit(entry, conn.as_ref(), event) {
            subs.remove(&sub_id);
        }
    }

    fn ensure_session(
        &self,
        session: &mut Option<Arc<SessionCell<Ctx>>>,
        handle: &ConnectionHandle,
        ctx: &Ctx,
    ) -> Arc<SessionCell<Ctx>> {
        if let Some(cell) = session {
            return Arc::clone(cell);
        }
        let cell = self.create_session(*handle.peer_key(), ctx.clone(), Some(handle.clone()));
        *session = Some(Arc::clone(&cell));
        cell
    }

    fn create_session(
        &self,
        peer: PublicKey,
        ctx: Ctx,
        conn: Option<ConnectionHandle>,
    ) -> Arc<SessionCell<Ctx>> {
        let detached_at = conn.is_none().then(Instant::now);
        let cell = Arc::new(SessionCell {
            id: SessionId(Uuid::new_v4()),
            peer,
            pending: Mutex::new(Vec::new()),
            refresh: Mutex::new(Vec::new()),
            wake: Notify::new(),
            state: tokio::sync::Mutex::new(SessionState {
                ctx,
                conn,
                detached_at,
                subs: HashMap::new(),
            }),
            stop: self.inner.stop.child_token(),
        });
        self.inner
            .sessions
            .lock()
            .insert(cell.id, Arc::clone(&cell));
        tokio::spawn(flusher(self.clone(), Arc::clone(&cell)));
        tracing::debug!(session = ?cell.id, "subscription session created");
        cell
    }

    async fn start_sub(&self, state: &mut SessionState<Ctx>, spec: WatchSpec) {
        let sub_id = spec.sub_id;
        let cfg = &self.inner.config;
        if spec.window > cfg.max_window
            || (state.subs.len() >= cfg.max_subs_per_session && !state.subs.contains_key(&sub_id))
        {
            self.send_reset(
                state.conn.as_ref(),
                sub_id,
                crate::wire::ResetReason::InvalidQuery,
            );
            return;
        }
        let factory = self
            .inner
            .factories
            .read()
            .get(spec.collection.as_str())
            .cloned();
        let created = match factory {
            Some(f) => f.create(&spec.query, spec.offset, spec.window),
            None => Err(crate::wire::ResetReason::UnknownCollection),
        };
        let sub = match created {
            Ok(sub) => sub,
            Err(reason) => {
                self.send_reset(state.conn.as_ref(), sub_id, reason);
                return;
            }
        };
        let mut entry = SubEntry {
            spec,
            sub,
            buffer: VecDeque::new(),
            buffer_bytes: 0,
            lost: false,
        };
        let event = entry.sub.snapshot(&state.ctx).await;
        if !self.emit(&mut entry, state.conn.as_ref(), event) {
            state.subs.insert(sub_id, entry);
        }
    }

    async fn resume_sub(
        &self,
        state: &mut SessionState<Ctx>,
        mut entry: SubEntry<Ctx>,
        mut spec: WatchSpec,
    ) {
        let sub_id = spec.sub_id;
        let cfg = &self.inner.config;
        if spec.window > cfg.max_window {
            spec.window = cfg.max_window;
        }
        let window_changed = entry.spec.offset != spec.offset || entry.spec.window != spec.window;
        if window_changed {
            entry.sub.set_window(spec.offset, spec.window);
            entry.spec.offset = spec.offset;
            entry.spec.window = spec.window;
        }
        let replay = match spec.last_seq {
            Some(last) if !entry.lost && !window_changed => replay_from(&entry, last),
            _ => None,
        };
        match replay {
            Some(events) => {
                let delivered = events
                    .iter()
                    .all(|bytes| self.push(state.conn.as_ref(), sub_id, bytes.clone()));
                entry.lost = !delivered;
                state.subs.insert(sub_id, entry);
            }
            None => {
                let event = entry.sub.snapshot(&state.ctx).await;
                entry.lost = false;
                if !self.emit(&mut entry, state.conn.as_ref(), event) {
                    state.subs.insert(sub_id, entry);
                }
            }
        }
    }
}
