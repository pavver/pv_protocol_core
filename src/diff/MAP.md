Incremental diff traits, list compaction, and field patch implementations.
Owns `Diffable`, `GetPatchType`, `IndexOp`, `VecPatch`, and standard type diff impls.
Does not own the `#[derive(Diffable)]` proc-macro (that lives in `macros/src/`).

- `field.rs` - `GetPatchType` trait and implementations for scalars, `String`, `Uuid`, `Option`, and `Vec`
- `mod.rs` - `Diffable` trait, `compact_keyed_ops`, `IndexOp`, `VecPatch`, and value list diffing
