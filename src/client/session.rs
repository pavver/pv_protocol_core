//! Client side subscription session: one background task per `ProtocolClient`.
//!
//! The task owns every subscription's local copy, sends `Hello` on each new connection,
//! applies pushed events and asks for `Resync` on gaps. Session requests go through one
//! sender task in issue order (the server applies them in arrival order, so `Extend`
//! must not overtake its `Watch`); event processing never waits for a response.

use super::spawn_detached;
use super::subscription::{Subscription, TypedSub};
use crate::codec;
use crate::error::Fault;
use crate::request::Collection;
use crate::wire::{
    ClientMessage, ServerPush, SessionId, SessionRequest, SessionResponse, SubId, WatchSpec,
};
use pv_link::runtime::{MaybeSend, sleep};
use pv_link::{ConnectionEvent, Priority, TransportClient, TransportError};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// Pause before re-sending a failed `Hello` on a connection that is still up.
const HELLO_RETRY: Duration = Duration::from_secs(1);

/// Result of feeding one event to a subscription.
pub(crate) enum Outcome {
    Applied,
    Resync,
    Closed,
}

/// Type erased local copy of one subscription.
pub(crate) trait SubState: MaybeSend {
    fn on_event(&mut self, payload: &[u8]) -> Outcome;
    /// Last applied event, `None` when a snapshot is needed.
    fn last_seq(&self) -> Option<u64>;
    /// The application dropped its handle.
    fn is_closed(&self) -> bool;
}

pub(crate) enum Command {
    Watch {
        spec: WatchSpec,
        state: Box<dyn SubState>,
    },
    Extend {
        sub_id: SubId,
        count: u32,
    },
    SetWindow {
        sub_id: SubId,
        offset: u32,
        window: u32,
    },
    Unwatch {
        sub_id: SubId,
    },
    SubscribeEvent {
        name: &'static str,
        tx: mpsc::UnboundedSender<Vec<u8>>,
    },
    HelloDone {
        generation: u64,
        result: Result<SessionId, ()>,
    },
    RetryHello {
        generation: u64,
    },
}

#[derive(Clone)]
pub(crate) struct SessionHandle {
    commands: mpsc::UnboundedSender<Command>,
}

impl SessionHandle {
    pub(crate) fn watch<C: Collection>(
        &self,
        sub_id: SubId,
        query: Vec<u8>,
        window: u32,
    ) -> Subscription<C> {
        let (tx, rx) = mpsc::unbounded_channel();
        let spec = WatchSpec {
            sub_id,
            collection: C::NAME.to_string(),
            query,
            offset: 0,
            window,
            last_seq: None,
        };
        let _ = self.commands.send(Command::Watch {
            spec,
            state: Box::new(TypedSub::<C>::new(tx)),
        });
        Subscription::new(sub_id, rx, self.commands.clone())
    }

    pub(crate) fn subscribe_event(&self, name: &'static str) -> mpsc::UnboundedReceiver<Vec<u8>> {
        let (tx, rx) = mpsc::unbounded_channel();
        let _ = self.commands.send(Command::SubscribeEvent { name, tx });
        rx
    }
}

enum HelloState {
    /// No connection yet (or `Hello` failed): nothing is sent until the next `Hello`.
    Idle,
    InFlight(u64),
    Done,
}

struct Entry {
    spec: WatchSpec,
    state: Box<dyn SubState>,
}

struct Session {
    transport: Arc<TransportClient>,
    commands: mpsc::UnboundedSender<Command>,
    session_id: Option<SessionId>,
    subs: HashMap<SubId, Entry>,
    event_listeners: HashMap<&'static str, Vec<mpsc::UnboundedSender<Vec<u8>>>>,
    hello: HelloState,
    generation: u64,
    /// Requests issued while `Hello` is in flight; sent after it succeeds.
    pending: Vec<SessionRequest>,
    /// Ordered queue of the sender task, tagged with the `Hello` generation.
    outbox: mpsc::UnboundedSender<(u64, SessionRequest)>,
    /// Generation of the latest `Hello`; older queued requests are obsolete.
    current: Arc<AtomicU64>,
}

pub(crate) fn start(transport: Arc<TransportClient>, stop: CancellationToken) -> SessionHandle {
    let (tx, rx) = mpsc::unbounded_channel();
    let (outbox, outbox_rx) = mpsc::unbounded_channel();
    let current = Arc::new(AtomicU64::new(0));
    spawn_detached(sender(
        Arc::clone(&transport),
        outbox_rx,
        Arc::clone(&current),
    ));
    let session = Session {
        transport: Arc::clone(&transport),
        commands: tx.clone(),
        session_id: None,
        subs: HashMap::new(),
        event_listeners: HashMap::new(),
        hello: HelloState::Idle,
        generation: 0,
        pending: Vec::new(),
        outbox,
        current,
    };
    spawn_detached(session.run(rx, stop));
    SessionHandle { commands: tx }
}

impl Session {
    async fn run(
        mut self,
        mut commands: mpsc::UnboundedReceiver<Command>,
        stop: CancellationToken,
    ) {
        let mut connections = self.transport.connection_events();
        let mut events = self.transport.incoming_events();
        // Already online: the `Established` event was published before we subscribed.
        if self.transport.current_state().is_online() {
            self.send_hello();
        }
        loop {
            tokio::select! {
                _ = stop.cancelled() => break,
                cmd = commands.recv() => match cmd {
                    Some(cmd) => self.on_command(cmd),
                    None => break,
                },
                ev = connections.recv() => match ev {
                    Some(ConnectionEvent::Established { .. }) => self.send_hello(),
                    Some(_) => {}
                    None => break,
                },
                push = events.recv() => match push {
                    Some(payload) => self.on_push(&payload),
                    None => break,
                },
            }
        }
        tracing::trace!("subscription session task finished");
    }

    fn on_command(&mut self, cmd: Command) {
        match cmd {
            Command::Watch { spec, state } => {
                let request = SessionRequest::Watch(spec.clone());
                self.subs.insert(spec.sub_id, Entry { spec, state });
                self.send(request);
            }
            Command::Extend { sub_id, count } => {
                if let Some(entry) = self.subs.get_mut(&sub_id) {
                    entry.spec.window = entry.spec.window.saturating_add(count);
                    self.send(SessionRequest::Extend { sub_id, count });
                }
            }
            Command::SetWindow {
                sub_id,
                offset,
                window,
            } => {
                if let Some(entry) = self.subs.get_mut(&sub_id) {
                    entry.spec.offset = offset;
                    entry.spec.window = window;
                    self.send(SessionRequest::SetWindow {
                        sub_id,
                        offset,
                        window,
                    });
                }
            }
            Command::Unwatch { sub_id } => {
                if self.subs.remove(&sub_id).is_some() {
                    self.send(SessionRequest::Unwatch { sub_id });
                }
            }
            Command::SubscribeEvent { name, tx } => {
                self.event_listeners.entry(name).or_default().push(tx);
            }
            Command::HelloDone { generation, result } => {
                if !matches!(self.hello, HelloState::InFlight(g) if g == generation) {
                    return;
                }
                match result {
                    Ok(session_id) => {
                        self.session_id = Some(session_id);
                        self.hello = HelloState::Done;
                        for request in std::mem::take(&mut self.pending) {
                            self.dispatch(request);
                        }
                    }
                    Err(()) => {
                        self.hello = HelloState::Idle;
                        if self.transport.current_state().is_online() {
                            let commands = self.commands.clone();
                            let generation = self.generation;
                            spawn_detached(async move {
                                sleep(HELLO_RETRY).await;
                                let _ = commands.send(Command::RetryHello { generation });
                            });
                        }
                    }
                }
            }
            Command::RetryHello { generation } => {
                // A newer connection already sent its own Hello.
                if generation == self.generation
                    && matches!(self.hello, HelloState::Idle)
                    && self.transport.current_state().is_online()
                {
                    self.send_hello();
                }
            }
        }
    }

    /// Send `Hello` with the full subscription list on a new connection.
    fn send_hello(&mut self) {
        self.generation += 1;
        let generation = self.generation;
        self.current.store(generation, Ordering::Relaxed);
        self.hello = HelloState::InFlight(generation);
        // Everything queued is described by the subscription list itself.
        self.pending.clear();
        self.subs.retain(|_, e| !e.state.is_closed());
        let subscriptions = self
            .subs
            .values()
            .map(|e| WatchSpec {
                last_seq: e.state.last_seq(),
                ..e.spec.clone()
            })
            .collect();
        let request = SessionRequest::Hello {
            session_id: self.session_id,
            subscriptions,
        };
        let transport = Arc::clone(&self.transport);
        let commands = self.commands.clone();
        spawn_detached(async move {
            let result = match session_request(&transport, &request).await {
                Ok(SessionResponse::Hello {
                    session_id,
                    resumed,
                }) => {
                    tracing::debug!(resumed, "subscription session ready");
                    Ok(session_id)
                }
                Ok(other) => {
                    tracing::warn!(?other, "unexpected hello response");
                    Err(())
                }
                Err(e) => {
                    tracing::debug!(error = %e, "hello failed");
                    Err(())
                }
            };
            let _ = commands.send(Command::HelloDone { generation, result });
        });
    }

    fn send(&mut self, request: SessionRequest) {
        match self.hello {
            HelloState::Done => self.dispatch(request),
            HelloState::InFlight(_) => self.pending.push(request),
            // The next Hello carries the current subscription list.
            HelloState::Idle => {}
        }
    }

    fn dispatch(&self, request: SessionRequest) {
        let _ = self.outbox.send((self.generation, request));
    }

    fn on_push(&mut self, payload: &[u8]) {
        let push: ServerPush = match codec::decode(payload) {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!(error = %e, "undecodable server push");
                return;
            }
        };
        match push {
            ServerPush::Subscription { sub_id, event } => {
                let Some(entry) = self.subs.get_mut(&sub_id) else {
                    // Late event of a dropped subscription.
                    return;
                };
                match entry.state.on_event(&event) {
                    Outcome::Applied => {}
                    Outcome::Resync => self.send(SessionRequest::Resync { sub_id }),
                    Outcome::Closed => {
                        self.subs.remove(&sub_id);
                    }
                }
            }
            ServerPush::Event { name, payload } => {
                if let Some(listeners) = self.event_listeners.get_mut(name.as_str()) {
                    listeners.retain(|tx| tx.send(payload.clone()).is_ok());
                }
            }
        }
    }
}

/// Sends session requests one at a time, in the order they were issued.
async fn sender(
    transport: Arc<TransportClient>,
    mut outbox: mpsc::UnboundedReceiver<(u64, SessionRequest)>,
    current: Arc<AtomicU64>,
) {
    while let Some((generation, request)) = outbox.recv().await {
        // A newer Hello already carries the subscription list.
        if generation != current.load(Ordering::Relaxed) {
            continue;
        }
        if let Err(e) = session_request(&transport, &request).await {
            // A lost connection is repaired by the next Hello.
            tracing::debug!(error = %e, "session request failed");
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum SessionCallError {
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error("codec: {0}")]
    Codec(#[from] crate::codec::CodecError),
    #[error("server: {0}")]
    Fault(#[from] Fault<()>),
}

async fn session_request(
    transport: &TransportClient,
    request: &SessionRequest,
) -> Result<SessionResponse, SessionCallError> {
    let message: ClientMessage<()> = ClientMessage::Session(request.clone());
    let payload = codec::encode(&message)?;
    let response = transport.request(payload, Priority::Normal).await?;
    let result: Result<SessionResponse, Fault<()>> = codec::decode(&response)?;
    Ok(result?)
}
