//! Protocol versions derived from content hashes.
//!
//! Each protocol crate hashes the sources that define its wire types in `build.rs`
//! (see `build_utils`) and combines that hash with the versions of the crates it embeds.

use blake2::{Blake2b512, Digest};

/// Content hash of the wire types of this crate (computed by `build.rs`).
pub const CORE_WIRE_VERSION: &str = env!("PV_PROTOCOL_CORE_WIRE_HASH");

/// Combine version parts into one short version string (16 hex characters).
pub fn combine(parts: &[&str]) -> String {
    let mut hasher = Blake2b512::new();
    for part in parts {
        hasher.update((part.len() as u64).to_le_bytes());
        hasher.update(part.as_bytes());
    }
    hasher
        .finalize()
        .iter()
        .take(8)
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn combine_is_stable_and_order_sensitive() {
        assert_eq!(combine(&["a", "b"]), combine(&["a", "b"]));
        assert_ne!(combine(&["a", "b"]), combine(&["b", "a"]));
        assert_ne!(combine(&["ab"]), combine(&["a", "b"]));
        assert_eq!(combine(&["x"]).len(), 16);
    }
}
