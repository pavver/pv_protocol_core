//! Typed `ClientAuth`: a constant device hello and credentials provided on demand.
//!
//! The transport asks for credentials only when the server does not know the device key;
//! after a successful login the server binds the key and later connections need no password.

use crate::codec::{CodecError, PostcardCodec, ProtocolCodec};
use async_trait::async_trait;
use parking_lot::Mutex;
use pv_link::ClientAuth;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::marker::PhantomData;
use tokio::sync::watch;

/// Last authentication result reported by the server.
#[derive(Debug, Clone, PartialEq)]
pub enum AuthStatus<A, R> {
    /// No decision yet.
    Pending,
    Accepted(A),
    Rejected(R),
    /// The server answered with a payload this client cannot decode.
    Undecodable,
}

/// `ClientAuth` with postcard encoded hello `H`, credentials `C`, accept payload `A`
/// and reject reason `R`.
pub struct CredentialsAuth<H, C, A, R> {
    hello: Vec<u8>,
    credentials: Mutex<Option<Vec<u8>>>,
    status: watch::Sender<AuthStatus<A, R>>,
    _types: PhantomData<fn() -> (H, C)>,
}

impl<H, C, A, R> CredentialsAuth<H, C, A, R>
where
    H: Serialize,
    C: Serialize,
    A: DeserializeOwned + Send + Sync + 'static,
    R: DeserializeOwned + Send + Sync + 'static,
{
    pub fn new(hello: &H) -> Result<Self, CodecError> {
        Ok(Self {
            hello: PostcardCodec::serialize(hello)?,
            credentials: Mutex::new(None),
            status: watch::Sender::new(AuthStatus::Pending),
            _types: PhantomData,
        })
    }

    /// Store credentials for the next login; call `TransportClient::provide_credentials`
    /// afterwards when the transport is `Unauthorized`.
    pub fn set_credentials(&self, credentials: &C) -> Result<(), CodecError> {
        *self.credentials.lock() = Some(PostcardCodec::serialize(credentials)?);
        Ok(())
    }

    pub fn clear_credentials(&self) {
        *self.credentials.lock() = None;
    }

    pub fn status(&self) -> watch::Receiver<AuthStatus<A, R>> {
        self.status.subscribe()
    }
}

#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
impl<H, C, A, R> ClientAuth for CredentialsAuth<H, C, A, R>
where
    H: 'static,
    C: 'static,
    A: DeserializeOwned + Send + Sync + 'static,
    R: DeserializeOwned + Send + Sync + 'static,
{
    async fn hello(&self) -> Vec<u8> {
        self.hello.clone()
    }

    async fn credentials(&self) -> Option<Vec<u8>> {
        self.credentials.lock().clone()
    }

    async fn on_accepted(&self, payload: &[u8]) {
        // The device key is bound now; the password is not needed any more.
        *self.credentials.lock() = None;
        let status = match PostcardCodec::deserialize::<A>(payload) {
            Ok(accepted) => AuthStatus::Accepted(accepted),
            Err(e) => {
                tracing::warn!(error = %e, "undecodable auth accept payload");
                AuthStatus::Undecodable
            }
        };
        self.status.send_replace(status);
    }

    async fn on_rejected(&self, reason: &[u8]) {
        let status = match PostcardCodec::deserialize::<R>(reason) {
            Ok(rejected) => AuthStatus::Rejected(rejected),
            Err(e) => {
                tracing::warn!(error = %e, "undecodable auth reject reason");
                AuthStatus::Undecodable
            }
        };
        self.status.send_replace(status);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Auth = CredentialsAuth<String, (String, String), u32, u8>;

    #[tokio::test]
    async fn credentials_are_dropped_after_accept() -> Result<(), CodecError> {
        let auth = Auth::new(&"phone".to_string())?;
        assert_eq!(
            auth.hello().await,
            PostcardCodec::serialize(&"phone".to_string())?
        );
        assert!(auth.credentials().await.is_none());

        auth.set_credentials(&("admin".into(), "secret".into()))?;
        assert!(auth.credentials().await.is_some());

        let status = auth.status();
        auth.on_accepted(&PostcardCodec::serialize(&7u32)?).await;
        assert_eq!(*status.borrow(), AuthStatus::Accepted(7));
        assert!(auth.credentials().await.is_none());

        auth.on_rejected(&[]).await;
        assert_eq!(*status.borrow(), AuthStatus::Undecodable);
        Ok(())
    }
}
