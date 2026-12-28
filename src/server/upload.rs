//! Server-side upload request body streams and typed one-way push events.

use super::{Reply, RequestContext, encode_unary_result};
use crate::codec;
use crate::error::{CallError, CoreError, Fault};
use crate::request::{ServerEvent, UploadRequest};
use crate::wire::ServerPush;
use async_trait::async_trait;
use pv_link::ConnectionHandle;
use std::marker::PhantomData;
use tokio::sync::mpsc;

/// Raw inbound upload body channel passed from the server connection loop.
pub type RawBodyRx = mpsc::Receiver<Result<Vec<u8>, CoreError>>;

/// Typed stream of upload body items received from a client.
pub struct BodyStream<R: UploadRequest> {
    rx: RawBodyRx,
    _request: PhantomData<fn() -> R>,
}

impl<R: UploadRequest> BodyStream<R> {
    #[doc(hidden)]
    pub fn new(rx: RawBodyRx) -> Self {
        Self {
            rx,
            _request: PhantomData,
        }
    }

    /// Next uploaded item; `None` after the client finished the body cleanly.
    pub async fn next(&mut self) -> Option<Result<R::BodyItem, CoreError>> {
        let raw = self.rx.recv().await?;
        Some(match raw {
            Ok(bytes) => codec::decode(&bytes).map_err(|_| CoreError::BadRequest),
            Err(err) => Err(err),
        })
    }
}

/// Server handler of one streamed-body upload request `R`.
#[async_trait]
pub trait UploadHandler<R: UploadRequest, Ctx>: Send + Sync + 'static {
    async fn handle_upload(
        &self,
        cx: &RequestContext<Ctx>,
        request: R,
        body: BodyStream<R>,
    ) -> Result<R::Response, Fault<R::Error>>;
}

/// Encode the result of an [`UploadHandler`] into a [`Reply`].
pub fn reply_upload<R: UploadRequest>(result: Result<R::Response, Fault<R::Error>>) -> Reply {
    Reply::Unary(encode_unary_result(&result))
}

/// Send a typed one-way [`ServerEvent`] to a connected client, waiting for queue space.
pub async fn push_event<E: ServerEvent>(
    conn: &ConnectionHandle,
    event: &E,
) -> Result<(), CallError<()>> {
    let bytes = encode_server_event(event)?;
    conn.send_event(bytes, E::PRIORITY).await?;
    Ok(())
}

/// Try to send a typed one-way [`ServerEvent`] without waiting; returns `BufferFull` when full.
pub fn try_push_event<E: ServerEvent>(
    conn: &ConnectionHandle,
    event: &E,
) -> Result<(), CallError<()>> {
    let bytes = encode_server_event(event)?;
    conn.try_push_event(bytes, E::PRIORITY)?;
    Ok(())
}

fn encode_server_event<E: ServerEvent>(event: &E) -> Result<Vec<u8>, CallError<()>> {
    let payload = codec::encode(event)?;
    let push = ServerPush::Event {
        name: E::NAME.to_string(),
        payload,
    };
    Ok(codec::encode(&push)?)
}
