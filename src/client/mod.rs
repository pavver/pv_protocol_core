//! Typed client over `TransportClient` (native and wasm32).

pub mod auth;
mod session;
mod subscription;

pub use auth::{AuthStatus, CredentialsAuth};
pub use subscription::{Subscription, SubscriptionUpdate};

use crate::codec::{PostcardCodec, ProtocolCodec};
use crate::error::{CallError, Fault};
use crate::request::{
    Collection, CollectionRoute, Includes, Protocol, Request, Routed, StreamRequest,
};
use crate::wire::{ClientMessage, SubId};
use pv_link::runtime::MaybeSend;
use pv_link::{ResponseStream, TransportClient, TransportError};
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

/// Typed protocol client.
///
/// Sends `Hello` on every new connection, resumes or re-creates subscriptions
/// and keeps a local copy of every subscription window.
pub struct ProtocolClient<P: Protocol> {
    transport: Arc<TransportClient>,
    session: session::SessionHandle,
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
            stop,
            _protocol: PhantomData,
        }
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
        let payload = encode_call::<P, R>(request)?;
        let response = self.transport.request(payload, R::PRIORITY).await?;
        let result: Result<R::Response, Fault<R::Error>> = PostcardCodec::deserialize(&response)?;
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

    /// Subscribe to the first `window` items of collection `C` matching `query`.
    pub fn watch<C>(&self, query: C::Query, window: u32) -> Result<Subscription<C>, CallError<()>>
    where
        C: Collection + CollectionRoute,
        P: Includes<C::Service>,
    {
        let query = PostcardCodec::serialize(&query)?;
        Ok(self.session.watch::<C>(SubId::new(), query, window))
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
    PostcardCodec::serialize(&message)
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
            Ok(bytes) => PostcardCodec::deserialize(&bytes).map_err(CallError::from),
            Err(TransportError::Remote(payload)) => {
                match PostcardCodec::deserialize::<Fault<R::Error>>(&payload) {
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
