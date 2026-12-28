Core protocol library implementation over `pv_link`.
Owns codecs, diff traits, list diffs, pagination, request/service/protocol macros, wire types, client, and server.
Does not own procedural macro definitions (those live in `macros/src/`).

- `client/` - protocol client, reconnectable subscription sessions, and credentials auth
- `diff/` - `Diffable` and `GetPatchType` traits, list compaction, and field patch impls
- `server/` - request dispatcher, subscription hub, and live collection window engine
- `build_utils.rs` - content-hash helper for downstream protocol `build.rs` scripts
- `codec.rs` - `ProtocolCodec` trait with `PostcardCodec` and `JsonCodec` implementations
- `error.rs` - `CoreError`, `Fault`, and `CallError` types
- `lib.rs` - crate root re-exports and feature-gated macro glue
- `list.rs` - order-preserving list diffing (`diff_list`, `apply_list`, `ListOp`, `ItemChange`)
- `page.rs` - cursor-based pagination types (`Page`, `PageRequest`, `Cursor`, `SortOrder`)
- `request.rs` - `Request`, `StreamRequest`, `Collection`, `Service`, `Protocol`, and declarative macros
- `version.rs` - core wire version hash and version combining helper
- `wire.rs` - wire envelopes (`ClientMessage`, `SessionRequest`, `ServerPush`, `SubscriptionEvent`)
