//! String fields are not stored by the fast way: once a series is known, its
//! string values are left to the parser, and the stored data must match the
//! reference that is written with the parser only.

#[path = "support/paired.rs"]
mod paired;
#[path = "support/scratch.rs"]
mod scratch;

use paired::Pair;

#[test]
fn string_fields_of_a_known_series_are_stored_like_the_parser_stores_them() {
    let pair = Pair::open("fast-strings");
    pair.write("m v=\"first\",n=1i 0");
    for i in 1..200 {
        pair.write(&format!("m v=\"text {i}\",n={i}i {i}"));
    }
    pair.write("m v=\"escaped \\\"quote\\\"\",n=2i 300");
    pair.write("m v=1.5,n=3i 301");
    pair.assert_same("string fields");
}
