//! Typed client over `TransportClient` (native and wasm32).

pub mod auth;
mod session;
mod subscription;

pub use auth::{AuthStatus, CredentialsAuth};
pub use subscription::{Subscription, SubscriptionUpdate};

use crate::codec::{self, CodecError};
use crate::error::{CallError, CoreError, Fault};
use crate::request::{
    Collection, CollectionRoute, EventRoute, Includes, Protocol, Request, Routed, ServerEvent,
    StreamRequest, UploadRequest,
};
use crate::wire::{ClientMessage, SubId};
use futures_util::{Stream, StreamExt};
use pv_link::runtime::{MaybeSend, timeout};
use pv_link::{ResponseStream, TransportClient, TransportError};
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// Typed protocol client.
///
/// Sends `Hello` on every new connection, resumes or re-creates subscriptions
/// and keeps a local copy of every subscription window.
pub struct ProtocolClient<P: Protocol> {
    transport: Arc<TransportClient>,
    session: session::SessionHandle,
    default_timeout: Option<Duration>,
    stop: CancellationToken,
    _protocol: PhantomData<fn() -> P>,
}

impl<P: Protocol> ProtocolClient<P> {
    /// Start the client; the transport may be connected or not yet.
    pub fn new(transport: Arc<TransportClient>) -> Self {
        let stop = CancellationToken::new();
        let session = session::start(Arc::clone(&transport), stop.clone());
        Self {
            transport,
            session,
            default_timeout: None,
            stop,
            _protocol: PhantomData,
        }
    }

    /// Set a default timeout applied to every [`Self::call`]; dropping on timeout sends `Cancel`.
    pub fn with_default_timeout(mut self, duration: Duration) -> Self {
        self.default_timeout = Some(duration);
        self
    }

    pub fn transport(&self) -> &Arc<TransportClient> {
        &self.transport
    }

    /// Send a typed request and wait for its response.
    pub async fn call<R>(&self, request: R) -> Result<R::Response, CallError<R::Error>>
    where
        R: Request + Routed,
        P: Includes<R::Service>,
    {
        if let Some(limit) = self.default_timeout {
            return self.call_with_timeout(request, limit).await;
        }
        self.call_inner(request).await
    }

    /// Send a typed request with a caller-supplied timeout; timing out cancels the request on the server.
    pub async fn call_with_timeout<R>(
        &self,
        request: R,
        limit: Duration,
    ) -> Result<R::Response, CallError<R::Error>>
    where
        R: Request + Routed,
        P: Includes<R::Service>,
    {
        timeout(limit, self.call_inner(request))
            .await
            .unwrap_or_else(|_| Err(CallError::Core(CoreError::Timeout)))
    }

    async fn call_inner<R>(&self, request: R) -> Result<R::Response, CallError<R::Error>>
    where
        R: Request + Routed,
        P: Includes<R::Service>,
    {
        let payload = encode_call::<P, R>(request)?;
        let response = self.transport.request(payload, R::PRIORITY).await?;
        let result: Result<R::Response, Fault<R::Error>> = codec::decode(&response)?;
        result.map_err(CallError::from)
    }

    /// Send a streamed request; the request is sent on the first `next()`.
    pub fn call_stream<R>(&self, request: R) -> Result<CallStream<R>, CallError<R::Error>>
    where
        R: StreamRequest + Routed,
        P: Includes<R::Service>,
    {
        let payload = encode_call::<P, R>(request)?;
        Ok(CallStream {
            inner: self.transport.request_stream(payload, R::PRIORITY),
            _request: PhantomData,
        })
    }

    /// Send a typed request with a streamed upload body and wait for its single response.
    pub async fn call_upload<R, S>(
        &self,
        request: R,
        body: S,
    ) -> Result<R::Response, CallError<R::Error>>
    where
        R: UploadRequest + Routed,
        P: Includes<R::Service>,
        S: Stream<Item = R::BodyItem> + Unpin + MaybeSend,
    {
        let payload = encode_call::<P, R>(request)?;
        let encoded = body.filter_map(|item| async move {
            match codec::encode(&item) {
                Ok(bytes) => Some(bytes),
                Err(e) => {
                    tracing::error!(error = %e, "cannot encode upload body item");
                    None
                }
            }
        });
        let encoded = Box::pin(encoded);
        let response = self
            .transport
            .request_with_body(payload, R::PRIORITY, encoded)
            .await?;
        let result: Result<R::Response, Fault<R::Error>> = codec::decode(&response)?;
        result.map_err(CallError::from)
    }

    /// Subscribe to the first `window` items of collection `C` matching `query`.
    pub fn watch<C>(&self, query: C::Query, window: u32) -> Result<Subscription<C>, CallError<()>>
    where
        C: Collection + CollectionRoute,
        P: Includes<C::Service>,
    {
        let query = codec::encode(&query)?;
        Ok(self.session.watch::<C>(SubId::new(), query, window))
    }

    /// Subscribe to typed one-way server push events `E`.
    pub fn subscribe_event<E>(&self) -> EventSubscription<E>
    where
        E: ServerEvent + EventRoute,
        P: Includes<E::Service>,
    {
        EventSubscription {
            rx: self.session.subscribe_event(E::NAME),
            _event: PhantomData,
        }
    }
}

/// Receiver of typed one-way server push events `E`.
pub struct EventSubscription<E: ServerEvent> {
    rx: mpsc::UnboundedReceiver<Vec<u8>>,
    _event: PhantomData<fn() -> E>,
}

impl<E: ServerEvent> EventSubscription<E> {
    /// Next event from the server, or `None` once the client is dropped.
    pub async fn next(&mut self) -> Option<Result<E, CodecError>> {
        let bytes = self.rx.recv().await?;
        Some(codec::decode(&bytes))
    }
}

impl<P: Protocol> Drop for ProtocolClient<P> {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

fn encode_call<P, R>(request: R) -> Result<Vec<u8>, crate::codec::CodecError>
where
    R: Routed,
    P: Includes<R::Service>,
{
    let message: ClientMessage<P::Request> = ClientMessage::Call(P::wrap(request.wrap()));
    codec::encode(&message)
}

/// Items of a streamed response. Dropping it cancels the stream on the server.
pub struct CallStream<R: StreamRequest> {
    inner: ResponseStream,
    _request: PhantomData<fn() -> R>,
}

impl<R: StreamRequest> CallStream<R> {
    /// Next item; `None` after a successful end, `Some(Err(_))` once on failure.
    pub async fn next(&mut self) -> Option<Result<R::Item, CallError<R::Error>>> {
        Some(match self.inner.next().await? {
            Ok(bytes) => codec::decode(&bytes).map_err(CallError::from),
            Err(TransportError::Remote(payload)) => {
                match codec::decode::<Fault<R::Error>>(&payload) {
                    Ok(fault) => Err(fault.into()),
                    Err(e) => Err(e.into()),
                }
            }
            Err(e) => Err(e.into()),
        })
    }
}

/// Spawn a fire-and-forget task on the transport runtime.
pub(crate) fn spawn_detached<F>(f: F)
where
    F: Future<Output = ()> + MaybeSend + 'static,
{
    #[cfg(not(target_arch = "wasm32"))]
    drop(pv_link::runtime::spawn(f));
    #[cfg(target_arch = "wasm32")]
    pv_link::runtime::spawn(f);
}
