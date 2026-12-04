//! Points shared by the tsvdb integration tests. Each test binary includes
//! this file on its own, so every helper here is used by all of them.

use lumen_tsvdb::{FieldValue, Point};

/// A point of the `cpu` measurement with a float `usage` field.
pub fn cpu(host: &str, ts: i64, value: f64) -> Point {
    Point::new("cpu")
        .tag("host", host)
        .field("usage", FieldValue::Float(value))
        .at(ts)
}
