Integration tests for `pv_protocol_core`.
Owns end-to-end client/server, subscription session, and `Diffable` macro tests.
Does not own production library code.

- `common/` - shared test protocol, fixtures, and loopback WebSocket `pv_link` harness
- `diff_tests.rs` - integration tests for `#[derive(Diffable)]` and patch merging
- `end_to_end.rs` - end-to-end RPC, stream, and cancellation tests over real `pv_link` WebSockets
- `sessions.rs` - subscription session, reconnect, resync, and live collection window tests
