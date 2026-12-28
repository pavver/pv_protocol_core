//! Cursor (keyset) pagination shared by all protocols.
//!
//! Users see an infinite scroll, not pages: the client asks for the next portion
//! after the last item it has, with the same filter and sort.

use serde::{Deserialize, Serialize};

/// Sort direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
pub enum SortOrder {
    #[default]
    Ascending,
    Descending,
}

/// Opaque position in a sorted result (sort key + item key, encoded by the server).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Cursor(pub Vec<u8>);

/// Request for one portion of a sorted, filtered list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PageRequest<Q> {
    /// Filter and sort.
    pub query: Q,
    /// Continue after this cursor; `None` starts from the beginning.
    pub after: Option<Cursor>,
    pub limit: u32,
}

/// One portion of a sorted, filtered list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Page<T> {
    pub items: Vec<T>,
    /// Cursor of the last item; `None` when there is nothing more.
    pub next: Option<Cursor>,
    /// Number of items matching the query.
    pub total_count: u64,
}
