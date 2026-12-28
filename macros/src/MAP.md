Procedural macro crate `pv_protocol_macros`.
Owns `#[derive(Diffable)]` code generation for incremental patch structs.
Does not own runtime traits or diff algorithms (those live in `src/diff/`).

- `lib.rs` - `#[derive(Diffable)]` proc-macro implementation and `#[diff(...)]` attribute parser
