use lumen_tsvdb::error::BackgroundError;
use lumen_tsvdb::lineproto::{self, ParseError, ValidationError};
use lumen_tsvdb::Error;
use std::error::Error as StdError;
use std::io;
use std::sync::Arc;

type TestResult = Result<(), Box<dyn StdError>>;

#[test]
fn domain_errors_keep_their_display_and_have_no_synthetic_source() {
    let cases = [
        (Error::Schema("type mismatch".into()), "schema conflict: type mismatch"),
        (Error::Corrupt("chunk".into()), "corrupt data: chunk"),
        (Error::Query("range".into()), "invalid query: range"),
        (Error::WorkerPanic("parallel"), "parallel worker panicked"),
    ];
    for (error, expected) in cases {
        assert_eq!(error.to_string(), expected);
        assert!(error.source().is_none());
    }
}

#[test]
fn line_protocol_errors_retain_numeric_sources_and_physical_line_numbers() -> TestResult {
    for (line, variant, is_integer) in [
        ("m v=xi", "int", true),
        ("m v=9223372036854775808i", "int", true),
        ("m v=-1u", "uint", true),
        ("m v=18446744073709551616u", "uint", true),
        ("m v=1x", "float", false),
        ("m v=1 abc", "timestamp", true),
        ("m v=1 9223372036854775808", "timestamp", true),
    ] {
        let payload = format!("# comment\n\nm v=1\n{line}");
        let failure = lineproto::parse(&payload).unwrap_err();
        let Error::Parse {
            line: number,
            source: original,
        } = &failure
        else {
            return Err("payload parse error lost its line context".into());
        };
        assert_eq!(*number, 4);
        let parse_source = failure
            .source()
            .and_then(|cause| cause.downcast_ref::<ParseError>())
            .ok_or("payload error lost its concrete parse source")?;
        assert!(std::ptr::eq(parse_source, original));
        let numeric = parse_source.source().ok_or("numeric error lost its source")?;
        match (variant, parse_source) {
            ("int", ParseError::InvalidInt { source, .. })
            | ("uint", ParseError::InvalidUInt { source, .. })
            | ("timestamp", ParseError::InvalidTimestamp { source, .. }) => {
                let integer = numeric
                    .downcast_ref::<std::num::ParseIntError>()
                    .ok_or("integer source lost its concrete type")?;
                assert!(std::ptr::eq(integer, source));
            }
            ("float", ParseError::InvalidFloat { source, .. }) => {
                let float = numeric
                    .downcast_ref::<std::num::ParseFloatError>()
                    .ok_or("float source lost its concrete type")?;
                assert!(std::ptr::eq(float, source));
            }
            _ => return Err("numeric error changed category".into()),
        }
        assert_eq!(numeric.is::<std::num::ParseIntError>(), is_integer);
        assert!(numeric.source().is_none());
    }
    Ok(())
}

#[test]
fn semantic_parse_errors_have_no_synthetic_numeric_cause() -> TestResult {
    let failure = lineproto::parse("# comment\n\nm v=NaN").unwrap_err();
    assert_eq!(failure.to_string(), "line 3: invalid field value \"NaN\"");
    let parse_source = failure
        .source()
        .and_then(|cause| cause.downcast_ref::<ParseError>())
        .ok_or("semantic error lost its parse source")?;
    assert!(matches!(parse_source, ParseError::NonFiniteFloat { value } if value == "NaN"));
    assert!(parse_source.source().is_none());
    Ok(())
}

#[test]
fn validation_conversion_preserves_the_original_typed_source() -> TestResult {
    let failure: Error = ValidationError::EmptyTagValue { key: "host".into() }.into();
    assert_eq!(failure.to_string(), "invalid point: empty value for tag \"host\"");
    let Error::Validation(original) = &failure else {
        return Err("validation conversion changed category".into());
    };
    let source = failure
        .source()
        .and_then(|cause| cause.downcast_ref::<ValidationError>())
        .ok_or("validation source lost its concrete type")?;
    assert!(std::ptr::eq(source, original));
    assert!(source.source().is_none());
    Ok(())
}

#[test]
fn storage_conversion_preserves_the_original_typed_source() -> TestResult {
    let error: Error = flashkv::Error::Corruption("damaged block".into()).into();
    assert_eq!(error.to_string(), "storage: corruption: damaged block");
    let Error::Kv(original) = &error else {
        return Err("storage conversion changed the error variant".into());
    };
    let source = error
        .source()
        .and_then(|cause| cause.downcast_ref::<flashkv::Error>())
        .ok_or("storage source lost its concrete type")?;
    assert!(std::ptr::eq(source, original));
    assert!(source.source().is_none());
    Ok(())
}

#[test]
fn io_conversion_preserves_the_storage_layer_and_os_error() -> TestResult {
    let error: Error = io::Error::from_raw_os_error(28).into();
    let storage = error
        .source()
        .and_then(|cause| cause.downcast_ref::<flashkv::Error>())
        .ok_or("I/O conversion must keep the storage layer")?;
    let flashkv::Error::Io(original) = storage else {
        return Err("I/O conversion changed the storage error variant".into());
    };
    let source = storage
        .source()
        .and_then(|cause| cause.downcast_ref::<io::Error>())
        .ok_or("I/O source lost its concrete type")?;
    assert!(std::ptr::eq(source, original));
    assert_eq!(source.raw_os_error(), Some(28));
    assert_eq!(error.to_string(), format!("storage: io error: {source}"));
    assert!(source.source().is_none());
    Ok(())
}

#[test]
fn shared_background_errors_expose_the_original_error_without_an_arc_layer() -> TestResult {
    for original in [
        Error::Corrupt("sequence exhausted".into()),
        io::Error::other("disk").into(),
    ] {
        let expected = format!("background: {original}");
        let shared = Arc::new(BackgroundError(original));
        for error in [
            Error::Background(Arc::clone(&shared)),
            Error::Background(Arc::clone(&shared)),
        ] {
            assert_eq!(error.to_string(), expected);
            let source = error
                .source()
                .and_then(|cause| cause.downcast_ref::<Error>())
                .ok_or("background source must be the original Error, not the Arc or wrapper")?;
            assert!(std::ptr::eq(source, &shared.0));
            match source {
                Error::Kv(storage) => {
                    let storage_source = source
                        .source()
                        .and_then(|cause| cause.downcast_ref::<flashkv::Error>())
                        .ok_or("background source lost its storage cause")?;
                    assert!(std::ptr::eq(storage_source, storage));
                    let io_source = storage_source
                        .source()
                        .and_then(|cause| cause.downcast_ref::<io::Error>())
                        .ok_or("background source lost its I/O cause")?;
                    assert_eq!(io_source.to_string(), "disk");
                    assert!(io_source.source().is_none());
                }
                Error::Corrupt(_) => assert!(source.source().is_none()),
                _ => return Err("background source changed its original variant".into()),
            }
        }
    }
    Ok(())
}
