//! Helpers for `build.rs` of protocol crates: protocol version = content hash of the
//! files that define wire types (no git, works in Docker and source tarballs).
//!
//! ```ignore
//! // build.rs
//! fn main() {
//!     if let Err(e) = pv_protocol_core::build_utils::emit_source_hash(
//!         "PROTOCOL_HASH",
//!         &["src"],
//!     ) {
//!         println!("cargo:warning={e}");
//!         std::process::exit(1);
//!     }
//! }
//! // lib.rs
//! pub fn protocol_version() -> String {
//!     pv_protocol_core::version::combine(&[
//!         env!("PROTOCOL_HASH"),
//!         pv_protocol_core::version::CORE_WIRE_VERSION,
//!     ])
//! }
//! ```

use blake2::{Blake2b512, Digest};
use std::fmt;
use std::path::{Path, PathBuf};

#[derive(Debug)]
pub struct BuildError(String);

impl fmt::Display for BuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for BuildError {}

/// Hash of all `.rs` files under `paths` (relative to the crate root), sorted by path.
pub fn source_hash(root: &Path, paths: &[&str]) -> Result<String, BuildError> {
    let mut files = Vec::new();
    for path in paths {
        collect(&root.join(path), &mut files)?;
    }
    files.sort();
    let mut hasher = Blake2b512::new();
    for file in &files {
        // Absolute paths would make the hash depend on the checkout location.
        let rel = file
            .strip_prefix(root)
            .map_err(|_| BuildError(format!("{} is outside the crate root", file.display())))?;
        let rel = rel.to_string_lossy().replace('\\', "/");
        let content = std::fs::read(file)
            .map_err(|e| BuildError(format!("cannot read {}: {e}", file.display())))?;
        hasher.update((rel.len() as u64).to_le_bytes());
        hasher.update(rel.as_bytes());
        hasher.update((content.len() as u64).to_le_bytes());
        hasher.update(&content);
    }
    Ok(hasher
        .finalize()
        .iter()
        .take(8)
        .map(|b| format!("{b:02x}"))
        .collect())
}

/// Compute [`source_hash`] for the current crate and export it as env var `name`.
pub fn emit_source_hash(name: &str, paths: &[&str]) -> Result<(), BuildError> {
    let root = std::env::var("CARGO_MANIFEST_DIR")
        .map_err(|_| BuildError("CARGO_MANIFEST_DIR is not set".into()))?;
    let root = PathBuf::from(root);
    let hash = source_hash(&root, paths)?;
    println!("cargo:rustc-env={name}={hash}");
    for path in paths {
        println!("cargo:rerun-if-changed={path}");
    }
    Ok(())
}

fn collect(path: &Path, out: &mut Vec<PathBuf>) -> Result<(), BuildError> {
    let meta = std::fs::metadata(path)
        .map_err(|e| BuildError(format!("cannot access {}: {e}", path.display())))?;
    if meta.is_file() {
        if path.extension().is_some_and(|e| e == "rs") {
            out.push(path.to_path_buf());
        }
        return Ok(());
    }
    let entries = std::fs::read_dir(path)
        .map_err(|e| BuildError(format!("cannot list {}: {e}", path.display())))?;
    for entry in entries {
        let entry = entry.map_err(|e| BuildError(e.to_string()))?;
        collect(&entry.path(), out)?;
    }
    Ok(())
}
