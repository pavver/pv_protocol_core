# pv_protocol_core

Generic typed protocol, subscription session, incremental diff, and live collection layer over `pv_link`.

## Features

- Typed `Request` → `Response` pairs (with `call_with_timeout` / default timeout + auto-`Cancel`), `StreamRequest` server streams, `UploadRequest` client-to-server body streams, and `ServerEvent` one-way push events grouped via `service!` and `protocol!` macros.
- `#[derive(Diffable)]` (`#[diff(key)]`, `#[diff(immutable)]`, `#[diff(value)]`) with patch merging and order-preserving list diffs (`diff_list`, `apply_list`).
- Cursor pagination (`Page`, `PageRequest`, `Cursor`, `SortOrder`).
- Reconnect-surviving subscription sessions (`Hello`, `seq`, event buffer, `Resync`, `Snapshot`) with configurable `HubConfig` limits (`max_window`, `max_subs_per_session`).
- Server-side live collection engine (`SubscriptionHub`, `CollectionSource`) with projection, filtering, sorting, and live windows.
- Content-hash protocol versioning (`build-utils`) and strict postcard wire encoding (`codec::encode` / `codec::decode`).
- Client side builds for native targets and `wasm32-unknown-unknown`.

## Feature Flags

| Feature | Default | Purpose |
|---|---|---|
| `server` | no | Request dispatch, subscription sessions, `SubscriptionHub` (native only) |
| `build-utils` | no | Content-hash helper for downstream protocol `build.rs` scripts |

## Verification

```sh
cargo test --features server
cargo clippy --all-targets --features server -- -D warnings
```
