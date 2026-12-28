//! Exports `PV_PROTOCOL_CORE_WIRE_HASH`: content hash of the files that define core wire types.

use blake2::{Blake2b512, Digest};
use std::path::Path;

const WIRE_FILES: &[&str] = &[
    "src/diff/mod.rs",
    "src/diff/field.rs",
    "src/error.rs",
    "src/list.rs",
    "src/page.rs",
    "src/request.rs",
    "src/wire.rs",
    "macros/src/lib.rs",
];

fn main() {
    let mut hasher = Blake2b512::new();
    for file in WIRE_FILES {
        println!("cargo:rerun-if-changed={file}");
        match std::fs::read(Path::new(file)) {
            Ok(content) => {
                hasher.update(file.as_bytes());
                hasher.update((content.len() as u64).to_le_bytes());
                hasher.update(&content);
            }
            Err(e) => {
                println!("cargo:warning=cannot read {file}: {e}");
                std::process::exit(1);
            }
        }
    }
    let hash: String = hasher
        .finalize()
        .iter()
        .take(8)
        .map(|b| format!("{b:02x}"))
        .collect();
    println!("cargo:rustc-env=PV_PROTOCOL_CORE_WIRE_HASH={hash}");
}
