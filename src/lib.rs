//! # pv_protocol_core
//!
//! Generic protocol layer on top of `pv_link`:
//!
//! - typed request → response pairs grouped into services and protocols ([`service!`], [`protocol!`]);
//! - subscription sessions that survive reconnects (`Hello`, `seq`, buffer, `Resync`);
//! - server side collection subscriptions with permission projection, filter, sort and live windows;
//! - `Diffable` items and order-preserving list diffs ([`list`]).

#[cfg(feature = "build-utils")]
pub mod build_utils;
pub mod client;
pub mod codec;
pub mod diff;
pub mod error;
pub mod list;
pub mod page;
pub mod request;
#[cfg(all(feature = "server", not(target_arch = "wasm32")))]
pub mod server;
pub mod version;
pub mod wire;

pub use client::{CallStream, EventSubscription, ProtocolClient, Subscription, SubscriptionUpdate};
pub use codec::CodecError;
pub use diff::{Diffable, GetPatchType};
pub use error::{CallError, CoreError, Fault};
pub use list::{ItemChange, ListError, ListOp, ListOps, Position, apply_list, diff_list};
pub use page::{Cursor, Page, PageRequest, SortOrder};
pub use pv_protocol_macros::Diffable;
pub use request::{
    Collection, CollectionRoute, EventRoute, Includes, Protocol, Request, Routed, ServerEvent,
    Service, StreamRequest, UploadRequest,
};
pub use wire::{ResetReason, SessionId, SubId};

#[doc(hidden)]
pub mod __private {
    pub use async_trait::async_trait;
    pub use futures_util::future::BoxFuture;
}

/// Server dispatch glue used by [`service!`] / [`protocol!`]; empty without the `server` feature.
#[cfg(not(all(feature = "server", not(target_arch = "wasm32"))))]
#[doc(hidden)]
#[macro_export]
macro_rules! __service_dispatch {
    ($($t:tt)*) => {};
}

#[cfg(not(all(feature = "server", not(target_arch = "wasm32"))))]
#[doc(hidden)]
#[macro_export]
macro_rules! __protocol_dispatch {
    ($($t:tt)*) => {};
}
