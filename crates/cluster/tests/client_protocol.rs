use lumen_cluster::client::{
    decode_token, encode_token, read_reply, read_request, Change, Code, Reply, Request, ResultRow, MAX_BODY, MAX_HEADER,
};
use std::io;
use tsvdb::{Agg, Align, Fill, Query};

fn row(series: &str, ts: i64, value: &str) -> ResultRow {
    ResultRow {
        series: series.to_string(),
        ts,
        value: value.to_string(),
    }
}

fn requests() -> Vec<Request> {
    let mut full = Query::new("my meas", "f=1")
        .range(-5, 99)
        .agg(Agg::Mean)
        .filter("host name", "a=b c")
        .filter("dc", "");
    full.every = Some(60);
    full.align = Align::Start;
    full.fill = Some(Fill::Value(-0.25));
    let mut all = vec![
        Request::Ping,
        Request::Status,
        Request::Shutdown,
        Request::Write("cpu,host=a usage=1 10\ncpu,host=a usage=2 20\n".to_string()),
        Request::Write(String::new()),
        Request::Write("héllo ✓ 100%".to_string()),
        Request::Peer(7, "127.0.0.1:4000".parse().expect("IPv4 address parses")),
        Request::Peer(7, "[::1]:4000".parse().expect("IPv6 address parses")),
        Request::Query {
            consistent: true,
            query: Query::new("flows", "bytes").latest(),
            top: None,
        },
        Request::Query {
            consistent: false,
            query: full,
            top: Some(3),
        },
    ];
    all.extend(Change::ALL.map(|change| Request::Member(change, 4)));
    all.push(Request::Transfer(4));
    all.push(Request::Retain {
        measurement: None,
        keep: 3_600_000_000_000,
    });
    all.push(Request::Retain {
        measurement: Some("my meas*".to_string()),
        keep: 1,
    });
    all
}

#[test]
fn tokens_round_trip_and_bad_escapes_are_refused() {
    for text in [
        "",
        "plain._-:/,",
        "a b",
        "k=v",
        "100%",
        "tab\t",
        "héllo ✓",
        "line\nbreak",
    ] {
        let token = encode_token(text);
        assert!(!token.contains([' ', '=', '\t', '\n']), "{token}");
        assert_eq!(decode_token(&token).expect("encoded token decodes"), text);
    }
    assert_eq!(encode_token("a b=c"), "a%20b%3Dc");
    assert_eq!(
        decode_token("a%20b%3dc").expect("hex digits are case-insensitive"),
        "a b=c"
    );
    for invalid in ["%", "%4", "%zz", "%4z"] {
        assert_eq!(
            decode_token(invalid).expect_err("bad escapes are rejected").to_string(),
            "bad %-escape"
        );
    }
    assert!(matches!(
        decode_token("%FF"),
        Err(lumen_cluster::client::ParseError::Utf8(_))
    ));
}

#[test]
fn requests_round_trip_through_the_public_codec() {
    for request in requests() {
        let encoded = request.encode();
        let mut input = &encoded[..];
        assert_eq!(
            read_request(&mut input).expect("encoded request parses"),
            Some(request.clone()),
            "{request:?}"
        );
        assert!(input.is_empty(), "{request:?} left bytes behind");
    }

    let stream: Vec<u8> = requests().iter().flat_map(Request::encode).collect();
    let mut input = &stream[..];
    for request in requests() {
        assert_eq!(read_request(&mut input).expect("request stream parses"), Some(request));
    }
    assert_eq!(read_request(&mut input).expect("end of stream parses"), None);
}

#[test]
fn malformed_requests_are_rejected_with_actionable_errors() {
    let malformed = "unknown or malformed request";
    let cases = [
        ("FROB\n", malformed),
        ("PING x\n", malformed),
        ("STATUS \n", malformed),
        ("WRITE\n", malformed),
        ("QUERY\n", malformed),
        ("QUERY local m\n", malformed),
        ("WRITE x\n", "not a number"),
        ("WRITE 5\nabc", "write cut short"),
        ("PEER x 127.0.0.1:1\n", "not a number"),
        ("PEER 1 nope\n", "bad address"),
        ("ADD-VOTER x\n", "not a number"),
        ("TRANSFER x\n", "not a number"),
        ("TRANSFER\n", malformed),
        ("RETAIN *\n", malformed),
        ("RETAIN * x\n", "not a number"),
        ("RETAIN %zz 5\n", "bad %-escape"),
        ("QUERY now m f\n", "the query mode is consistent or local"),
        ("QUERY local %zz f\n", "bad %-escape"),
        ("QUERY local m %zz\n", "bad %-escape"),
        ("QUERY local m f start\n", "expected key=value"),
        ("QUERY local m f start=x\n", "not a number"),
        ("QUERY local m f end=x\n", "not a number"),
        ("QUERY local m f every=x\n", "not a number"),
        ("QUERY local m f top=x\n", "not a number"),
        ("QUERY local m f agg=median\n", "unknown aggregate"),
        ("QUERY local m f align=never\n", "unknown alignment"),
        ("QUERY local m f fill=nan\n", "unknown fill"),
        ("QUERY local m f latest=x\n", "not a number"),
        ("QUERY local m f where=abc\n", "where= expects tag=value"),
        ("QUERY local m f where=%zz=v\n", "bad %-escape"),
        ("QUERY local m f where=k=%zz\n", "bad %-escape"),
        ("QUERY local m f bogus=1\n", "unknown query option"),
        ("PING", "line too long or cut off"),
    ];
    for (input, expected) in cases {
        let error = read_request(&mut input.as_bytes()).expect_err(input);
        assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{input:?}");
        assert!(error.to_string().contains(expected), "{input:?}: {error}");
    }
    let too_long = format!(
        "{}\n",
        "a".repeat(usize::try_from(MAX_HEADER).expect("header size fits usize") + 10)
    );
    let too_big = format!("WRITE {}\n", MAX_BODY + 1);
    for (input, expected) in [
        (&too_long[..], "line too long or cut off"),
        (&too_big[..], "write too large"),
    ] {
        let error = read_request(&mut input.as_bytes()).expect_err("oversized request is rejected");
        assert!(error.to_string().contains(expected), "{error}");
    }
    for bytes in [&b"\xff\n"[..], &b"WRITE 2\n\xff\xfe"[..]] {
        let error = read_request(&mut &bytes[..]).expect_err("invalid UTF-8 request is rejected");
        assert_eq!(error.to_string(), "not UTF-8");
    }
    assert_eq!(read_request(&mut &b""[..]).expect("empty stream is EOF"), None);
}

#[test]
fn replies_round_trip_through_the_public_codec() {
    let mut replies = vec![
        Reply::Ok("PONG".to_string()),
        Reply::Ok(String::new()),
        Reply::Rows(Vec::new()),
        Reply::Rows(vec![
            row("cpu,host=a", -5, "1.5"),
            row("a\\b\tc\nd\re", i64::MAX, "\"x\ty\""),
        ]),
        Reply::Err {
            code: Code::Bad,
            text: String::new(),
        },
    ];
    replies.extend(Code::ALL.map(|code| Reply::Err {
        code,
        text: format!("{} text", code.name()),
    }));
    let stream: Vec<u8> = replies.iter().flat_map(Reply::encode).collect();
    let mut input = &stream[..];
    for reply in &replies {
        assert_eq!(&read_reply(&mut input).expect("encoded reply parses"), reply);
    }
    assert!(input.is_empty());
    assert_eq!(Reply::Ok("two\nlines\r".to_string()).encode(), b"OK two lines \n");
}

#[test]
fn malformed_replies_are_rejected() {
    let cases = [
        ("", "unexpected end of file"),
        ("OK no newline", "line too long or cut off"),
        ("OK\n", "reply without a verb"),
        ("HUH x\n", "unknown reply"),
        ("ERR notleader\n", "ERR without a text"),
        ("ERR what x\n", "unknown error code"),
        ("ROWS x\n", "not a number"),
        ("ROWS 2\na\t1\tb\n", "unexpected end of file"),
        ("ROWS 1\na\tb\n", "a row has three fields"),
        ("ROWS 1\na\\q\t1\tb\n", "bad escape in a row"),
        ("ROWS 1\na\\\t1\tb\n", "bad escape in a row"),
        ("ROWS 1\na\tx\tb\n", "not a number"),
        ("ROWS 1\na\t1\tb\\q\n", "bad escape in a row"),
    ];
    for (input, expected) in cases {
        let error = read_reply(&mut input.as_bytes()).expect_err(input);
        assert!(error.to_string().contains(expected), "{input:?}: {error}");
    }
}
