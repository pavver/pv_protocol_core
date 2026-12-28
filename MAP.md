# pv_protocol_core

Generic typed protocol, subscription session, and live collection engine over `pv_link`.
Owns request/service/protocol macros, `Diffable` derive, list diffing, pagination, client sessions, and server hub.
Does not own concrete domain protocols or transport sockets (those live in `pv_link` and app crates).

- `macros/src/` - procedural macro crate (`pv_protocol_macros`) implementing `#[derive(Diffable)]`
- `src/` - core protocol library: wire format, codecs, diffing, list ops, client, and server
- `tests/` - end-to-end integration tests for diffs, requests, streams, and reconnectable sessions
- `build.rs` - computes content hash of core wire files at build time
