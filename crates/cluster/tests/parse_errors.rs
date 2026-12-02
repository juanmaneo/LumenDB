use lumen_cluster::client::{decode_token, read_reply, read_request, Change, ParseError, RuntimeError};
use std::error::Error as _;
use std::io::{self, BufReader, Read};
use std::net::AddrParseError;
use std::num::{ParseFloatError, ParseIntError};
use std::string::FromUtf8Error;

fn parse_cause(error: &io::Error) -> &ParseError {
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    error
        .get_ref()
        .and_then(|cause| cause.downcast_ref::<ParseError>())
        .expect("invalid protocol data retains its typed cause")
}

#[test]
fn integer_errors_keep_the_token_and_original_parse_error() {
    for input in [
        "WRITE -1\n",
        "PEER x 127.0.0.1:1\n",
        "TRANSFER 18446744073709551616\n",
        "RETAIN * -9223372036854775809\n",
        "QUERY local m f top=x\n",
    ] {
        let error = read_request(&mut input.as_bytes()).expect_err(input);
        let cause = parse_cause(&error);
        assert!(matches!(cause, ParseError::Integer { value, .. } if !value.is_empty()));
        assert!(cause.source().is_some_and(|source| source.is::<ParseIntError>()));
    }
    for input in ["ROWS x\n", "ROWS 1\nm\tx\tvalue\n"] {
        let error = read_reply(&mut input.as_bytes()).expect_err(input);
        assert!(parse_cause(&error)
            .source()
            .is_some_and(|source| source.is::<ParseIntError>()));
    }
}

#[test]
fn address_and_float_errors_keep_their_sources() {
    let address = read_request(&mut &b"PEER 1 nowhere\n"[..]).expect_err("invalid address");
    let address_cause = parse_cause(&address);
    assert!(matches!(address_cause, ParseError::Address { value, .. } if value == "nowhere"));
    assert!(address_cause
        .source()
        .is_some_and(|source| source.is::<AddrParseError>()));

    let fill = read_request(&mut &b"QUERY local m f fill=bogus\n"[..]).expect_err("invalid fill");
    let fill_cause = parse_cause(&fill);
    assert!(matches!(fill_cause, ParseError::Fill { value, .. } if value == "bogus"));
    assert!(fill_cause.source().is_some_and(|source| source.is::<ParseFloatError>()));

    for value in ["NaN", "inf", "-inf"] {
        let input = format!("QUERY local m f fill={value}\n");
        let error = read_request(&mut input.as_bytes()).expect_err("non-finite fill");
        assert_eq!(parse_cause(&error), &ParseError::NonFiniteFill);
        assert!(parse_cause(&error).source().is_none());
    }
    for value in ["prev", "linear", "0", "-1.5", "1e2"] {
        let input = format!("QUERY local m f fill={value}\n");
        assert!(read_request(&mut input.as_bytes()).is_ok(), "{value}");
    }
}

#[test]
fn utf8_errors_retain_the_original_bytes_at_each_protocol_boundary() {
    let token_error = decode_token("%FF").expect_err("invalid UTF-8 token");
    let token_source = token_error.source().unwrap().downcast_ref::<FromUtf8Error>().unwrap();
    assert_eq!(token_source.as_bytes(), &[0xff]);

    for input in [&b"\xff\n"[..], &b"WRITE 1\n\xff"[..], &b"QUERY local %FF f\n"[..]] {
        let error = read_request(&mut &input[..]).expect_err("invalid request UTF-8");
        let source = parse_cause(&error)
            .source()
            .unwrap()
            .downcast_ref::<FromUtf8Error>()
            .unwrap();
        assert!(source.as_bytes().contains(&0xff));
    }
    for input in [&b"OK \xff\n"[..], &b"ROWS 1\nm\t1\t\xff\n"[..]] {
        let error = read_reply(&mut &input[..]).expect_err("invalid reply UTF-8");
        assert!(parse_cause(&error)
            .source()
            .is_some_and(|source| source.is::<FromUtf8Error>()));
    }
}

#[test]
fn structural_errors_do_not_invent_conversion_causes() {
    assert_eq!(Change::parse("unknown"), Err(ParseError::MalformedRequest));
    for input in ["%", "%0", "%GG"] {
        let error = decode_token(input).expect_err(input);
        assert_eq!(error, ParseError::PercentEscape);
        assert!(error.source().is_none());
    }
    let row = read_reply(&mut &b"ROWS 1\nm\\q\t1\tv\n"[..]).expect_err("bad row escape");
    assert_eq!(parse_cause(&row), &ParseError::RowEscape);
}

struct FailedRead;

impl Read for FailedRead {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        Err(io::Error::from_raw_os_error(5))
    }
}

#[test]
fn protocol_readers_leave_io_errors_intact() {
    for prefix in [&b""[..], &b"WRITE 1\n"[..]] {
        let mut reader = BufReader::new(prefix.chain(FailedRead));
        let error = read_request(&mut reader).expect_err("reader failed");
        assert_eq!(error.raw_os_error(), Some(5));
    }
    for prefix in [&b""[..], &b"ROWS 1\n"[..]] {
        let mut reader = BufReader::new(prefix.chain(FailedRead));
        let error = read_reply(&mut reader).expect_err("reader failed");
        assert_eq!(error.raw_os_error(), Some(5));
    }
}

#[test]
fn multiple_runtime_errors_expose_both_original_causes() {
    let error = RuntimeError::Multiple {
        previous: io::Error::from_raw_os_error(5),
        next: io::Error::from_raw_os_error(13),
    };
    assert_eq!(
        error
            .source()
            .unwrap()
            .downcast_ref::<io::Error>()
            .unwrap()
            .raw_os_error(),
        Some(5)
    );
    match error {
        RuntimeError::Multiple { previous, next } => {
            assert_eq!(previous.raw_os_error(), Some(5));
            assert_eq!(next.raw_os_error(), Some(13));
        }
        other => panic!("unexpected error: {other}"),
    }
}
