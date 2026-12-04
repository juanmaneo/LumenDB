use lumen_tsvdb::lineproto::{self, ParseError, ValidationError};
use lumen_tsvdb::{FieldType, FieldValue, Point};

#[test]
fn parses_full_line_and_payload() {
    let point = lineproto::parse_line("cpu,host=a,region=eu usage=0.5,count=3i,big=7u,up=t,name=\"x y\" 1700")
        .expect("valid line protocol should parse");
    assert_eq!(point.measurement, "cpu");
    assert_eq!(point.tags["host"], "a");
    assert_eq!(point.tags["region"], "eu");
    assert_eq!(point.fields["usage"], FieldValue::Float(0.5));
    assert_eq!(point.fields["count"], FieldValue::Int(3));
    assert_eq!(point.fields["big"], FieldValue::UInt(7));
    assert_eq!(point.fields["up"], FieldValue::Bool(true));
    assert_eq!(point.fields["name"], FieldValue::Str("x y".into()));
    assert_eq!(point.timestamp, Some(1700));

    let point = lineproto::parse_line("  m f=1").expect("timestamp is optional");
    assert_eq!(
        (point.timestamp, point.fields["f"].clone()),
        (None, FieldValue::Float(1.0))
    );
    let points =
        lineproto::parse("# header\n\ncpu v=1 1\r\ncpu v=2 2\n").expect("comments and blank lines should be skipped");
    assert_eq!(points.len(), 2);
    let error = lineproto::parse("cpu v=1\ncpu oops\n")
        .expect_err("malformed payload should report its line number")
        .to_string();
    assert_eq!(error, "line 2: expected key=value, got \"oops\"");
}

#[test]
fn booleans_and_escapes_parse_through_the_public_entry_point() {
    for (value, expected) in [
        ("t", true),
        ("T", true),
        ("true", true),
        ("True", true),
        ("TRUE", true),
        ("f", false),
        ("F", false),
        ("false", false),
        ("False", false),
        ("FALSE", false),
    ] {
        let point = lineproto::parse_line(&format!("m v={value}")).expect("valid boolean field should parse");
        assert_eq!(point.fields["v"], FieldValue::Bool(expected));
    }
    let point = lineproto::parse_line(r#"my\ m,t\,k=v\=1\ 2 f\ k="a \"q\" \\ b,c",g=-2i"#)
        .expect("escaped measurement, tag and field text should parse");
    assert_eq!(point.measurement, "my m");
    assert_eq!(point.tags["t,k"], "v=1 2");
    assert_eq!(point.fields["f k"], FieldValue::Str(r#"a "q" \ b,c"#.into()));
    assert_eq!(point.fields["g"], FieldValue::Int(-2));
    let newline = lineproto::parse_line(r#"m f="a\nb""#).expect("escaped newline in a string should parse");
    assert_eq!(newline.fields["f"], FieldValue::Str("a\nb".into()));
}

#[test]
fn malformed_lines_are_rejected() {
    for bad in [
        "m",
        "m ",
        ",t=v f=1",
        "m,t f=1",
        "m,t= f=1",
        "m,=v f=1",
        "m,t=a,t=b f=1",
        "m f",
        "m =1",
        "m f=1,f=2",
        "m f=1 2 3",
        "m f=\"open",
        "m f=\"a\"b",
        "m f=\"",
        "m f=1x",
        "m f=xi",
        "m f=-1u",
        "m f=inf",
        "m f=1 abc",
    ] {
        assert!(lineproto::parse_line(bad).is_err(), "{bad:?} should fail");
    }
}

#[test]
fn points_roundtrip_through_line_protocol() {
    let point = Point::new("a b,c\nd")
        .tag("k=1", "v 2,\\")
        .tag("z", "\n")
        .field("q\"k", FieldValue::Int(0))
        .field("f", FieldValue::Float(-0.25))
        .field("i", FieldValue::Int(i64::MIN))
        .field("u", FieldValue::UInt(u64::MAX))
        .field("b", FieldValue::Bool(false))
        .field("s", FieldValue::Str("say \"hi\"\n\\".into()))
        .at(-5);
    let line = lineproto::to_line(&point);
    assert!(!line.contains('\n'));
    assert_eq!(
        lineproto::parse_line(&line).expect("serialized point should parse"),
        point
    );

    let no_timestamp = Point::new("m").field("x", FieldValue::Float(1e300));
    assert_eq!(
        lineproto::parse_line(&lineproto::to_line(&no_timestamp)).expect("point without timestamp should roundtrip"),
        no_timestamp
    );
}

#[test]
fn parse_errors_are_typed_at_the_public_boundary() {
    assert!(matches!(lineproto::parse_line("m"), Err(ParseError::MissingFields)));
    assert!(matches!(
        lineproto::parse_line("m f=\"open"),
        Err(ParseError::InvalidSyntax { .. })
    ));
    assert!(matches!(
        lineproto::parse_line(",t=v f=1"),
        Err(ParseError::EmptyMeasurement)
    ));
    assert!(matches!(lineproto::parse_line("m oops"), Err(ParseError::ExpectedPair { input }) if input == "oops"));
    assert!(matches!(lineproto::parse_line("m,t= f=1"), Err(ParseError::EmptyTag { key }) if key == "t"));
    assert!(matches!(lineproto::parse_line("m,t=a,t=b f=1"), Err(ParseError::DuplicateTag { key }) if key == "t"));
    assert!(matches!(lineproto::parse_line("m f=1,f=2"), Err(ParseError::DuplicateField { key }) if key == "f"));
    for value in ["NaN", "inf", "-inf", "1e999"] {
        assert!(matches!(
            lineproto::parse_line(&format!("m f={value}")),
            Err(ParseError::NonFiniteFloat { .. })
        ));
    }
    assert!(matches!(
        lineproto::parse_line("m f=\"open"),
        Err(ParseError::InvalidString { .. }) | Err(ParseError::InvalidSyntax { .. })
    ));
}

#[test]
fn points_validate_constraints_and_field_types() {
    let valid = Point::new("m").field("f", FieldValue::Int(1));
    let cases = [
        (
            Point::new("").field("f", FieldValue::Int(1)),
            ValidationError::EmptyMeasurement,
        ),
        (Point::new("m"), ValidationError::MissingFields),
        (valid.clone().tag("", "v"), ValidationError::EmptyTagKey),
        (
            valid.clone().tag("t", ""),
            ValidationError::EmptyTagValue { key: "t".into() },
        ),
        (
            valid.clone().field("", FieldValue::Int(1)),
            ValidationError::EmptyFieldKey,
        ),
        (
            valid.field("n", FieldValue::Float(f64::NAN)),
            ValidationError::NonFiniteFloat { key: "n".into() },
        ),
    ];
    for (point, expected) in cases {
        assert_eq!(point.validate(), Err(expected));
    }

    let values = [
        FieldValue::Float(1.0),
        FieldValue::Int(-1),
        FieldValue::UInt(1),
        FieldValue::Bool(true),
        FieldValue::Str("s".into()),
    ];
    for (index, value) in values.iter().enumerate() {
        let code = u8::try_from(index).expect("five field types fit in u8");
        assert_eq!(FieldType::from_u8(code), Some(value.field_type()));
        assert!(value.is_valid());
    }
    assert_eq!(FieldType::from_u8(5), None);
    assert_eq!(
        values.iter().map(FieldValue::as_f64).collect::<Vec<_>>(),
        vec![Some(1.0), Some(-1.0), Some(1.0), None, None]
    );
    assert!(!FieldValue::Float(f64::NAN).is_valid());
}
