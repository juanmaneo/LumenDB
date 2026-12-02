//! Batch lookup by database-assigned column ID.

use std::collections::HashMap;

pub(crate) type ColumnMap<V> = HashMap<u64, V>;
