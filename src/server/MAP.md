Server side of `pv_protocol_core` over `pv_link` (native only).
Owns request dispatch, subscription session lifecycle, delivery tasks, and live collection windowing.
Does not own concrete domain handlers or database storage.

- `collection.rs` - `CollectionSource`, `Change`, and live window diff engine
- `delivery.rs` - event buffering, push delivery, replay, session flusher, and TTL reaper tasks
- `hub.rs` - `SubscriptionHub` and `HubConfig` managing active sessions and broadcasts
- `macros.rs` - `__service_dispatch!`, `__protocol_dispatch!`, and `delegate_handlers!` macros
- `mod.rs` - `Server`, `Handler`, and `ServerOptions` driving `pv_link::ServerConnection`
- `upload.rs` - `BodyStream`, `UploadHandler`, and typed one-way `push_event` helpers
