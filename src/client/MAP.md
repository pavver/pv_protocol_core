Client side of `pv_protocol_core` over `pv_link`.
Owns typed RPC calls, streamed responses, reconnect-surviving subscription sessions, and typed auth.
Does not own server-side dispatch or collection storage.

- `auth.rs` - `CredentialsAuth` typed wrapper over `pv_link::ClientAuth`
- `mod.rs` - `ProtocolClient` and `CallStream` for typed calls and streams
- `session.rs` - client subscription session managing reconnects, `seq`, and `Resync`
- `subscription.rs` - `Subscription` handle maintaining the local item window and emitting `ItemChange`s
