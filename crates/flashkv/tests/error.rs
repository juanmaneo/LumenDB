#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // Integration tests assert with unwrap/expect.

use lumen_flashkv::error::{BackgroundError, Error};
use std::error::Error as _;
use std::io;
use std::sync::Arc;

#[test]
fn io_error_display_names_the_io_failure() {
    let error = Error::from(io::Error::other("disk"));

    assert_eq!(
        error.to_string(),
        "io error: disk",
        "an io error should display with its prefix"
    );
}

#[test]
fn io_error_exposes_the_underlying_error_as_source() {
    let error = Error::from(io::Error::other("disk"));

    assert!(
        error.source().is_some(),
        "an io error should expose its cause as the source"
    );
}

#[test]
fn non_io_errors_display_their_category() {
    let cases = [
        (Error::Corruption("c".into()), "corruption: c"),
        (Error::InvalidInput("i".into()), "invalid input: i"),
        (Error::Conflict("k".into()), "transaction conflict: k"),
        (
            Error::Background(Arc::new(BackgroundError(Error::InvalidInput("b".into())))),
            "background error: invalid input: b",
        ),
    ];

    for (error, expected) in cases {
        assert_eq!(
            error.to_string(),
            expected,
            "the display of {error:?} should be prefixed by its category"
        );
    }
}

#[test]
fn background_error_exposes_the_original_cause() {
    let error = Error::Background(Arc::new(BackgroundError(Error::from(io::Error::from_raw_os_error(28)))));
    let source = error
        .source()
        .expect("a background error should expose its stored cause");
    let io_source = source
        .source()
        .expect("the stored I/O error should retain its underlying cause")
        .downcast_ref::<io::Error>()
        .expect("the underlying cause should remain an I/O error");

    assert_eq!(io_source.raw_os_error(), Some(28), "the original OS error must survive");
}

#[test]
fn non_io_errors_have_no_source() {
    assert!(
        Error::Conflict("k".into()).source().is_none(),
        "a conflict error has no underlying cause to expose"
    );
}
