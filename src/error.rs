//! Errors shared by all protocols.

use pv_link::TransportError;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Protocol independent failure reported by the server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Error)]
pub enum CoreError {
    #[error("access denied")]
    AccessDenied,
    #[error("not found")]
    NotFound,
    /// A request field is invalid; `code` is a stable machine readable reason.
    #[error("invalid field `{field}`: {code}")]
    Validation { field: String, code: String },
    /// The request could not be decoded or is unknown to the server.
    #[error("bad request")]
    BadRequest,
    #[error("internal server error")]
    Internal,
    #[error("timed out")]
    Timeout,
    #[error("temporarily unavailable")]
    Unavailable,
    /// The request was cancelled by the client.
    #[error("cancelled")]
    Cancelled,
}

/// Error returned by a request handler: a protocol independent or a domain error.
///
/// The `Core` variant comes first so that a server can encode `Err(Fault::Core(..))`
/// without knowing the request type (postcard encodes enum variants by index).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Error)]
pub enum Fault<E> {
    #[error(transparent)]
    Core(CoreError),
    #[error("{0:?}")]
    Domain(E),
}

impl<E> From<CoreError> for Fault<E> {
    fn from(e: CoreError) -> Self {
        Self::Core(e)
    }
}

/// Client side error of a typed call.
#[derive(Debug, Clone, PartialEq, Error)]
pub enum CallError<E> {
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error("codec error: {0}")]
    Codec(String),
    #[error(transparent)]
    Core(CoreError),
    #[error("{0:?}")]
    Domain(E),
}

impl<E> From<Fault<E>> for CallError<E> {
    fn from(f: Fault<E>) -> Self {
        match f {
            Fault::Core(e) => Self::Core(e),
            Fault::Domain(e) => Self::Domain(e),
        }
    }
}

impl<E> From<crate::codec::CodecError> for CallError<E> {
    fn from(e: crate::codec::CodecError) -> Self {
        Self::Codec(e.to_string())
    }
}
