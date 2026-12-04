use lumen_tsvdb::chunk::{normalize, Chunk, ChunkStats, Column, Num};
use lumen_tsvdb::{FieldType, FieldValue};

fn samples() -> Vec<Vec<FieldValue>> {
    vec![
        [
            0.0,
            0.0,
            1.5,
            1.5,
            1.25,
            -3.0e10,
            f64::MIN_POSITIVE,
            1.0,
            1.0000001,
            42.0,
        ]
        .map(FieldValue::Float)
        .to_vec(),
        [0, -1, i64::MAX, i64::MIN, 5, 5].map(FieldValue::Int).to_vec(),
        [0, u64::MAX, 3, 3].map(FieldValue::UInt).to_vec(),
        [true, false, false, true, true, true, false, true, true]
            .map(FieldValue::Bool)
            .to_vec(),
        ["", "a", "héllo", "a"]
            .map(|value| FieldValue::Str(value.into()))
            .to_vec(),
    ]
}

#[test]
fn public_chunks_roundtrip_every_type_and_edge_timestamp() {
    for values in samples() {
        let field_type = values[0].field_type();
        let timestamps = [-7, 0, 10, 20, 30, 1_000_000_007, i64::MAX - 1, i64::MAX, 40, 50];
        let points: Vec<_> = timestamps.iter().copied().zip(values).collect();
        let chunk = Chunk::from_points(field_type, points.clone()).expect("valid typed points should form a chunk");
        assert_eq!(chunk.field_type(), field_type);
        assert_eq!(chunk.column().field_type(), field_type);
        assert_eq!(chunk.points(), normalize(points));
        assert_eq!(
            Chunk::decode(&chunk.encode()).expect("encoded chunk should decode"),
            chunk
        );
        assert!(!chunk.is_empty() && !chunk.column().is_empty());
        assert!(chunk.timestamps().windows(2).all(|window| window[0] < window[1]));
    }
}

#[test]
fn regular_float_series_compresses_and_empty_chunks_roundtrip() {
    let points: Vec<_> = (0..1000)
        .map(|index| {
            (
                1_700_000_000_000_000_000 + index * 10_000_000_000,
                FieldValue::Float(20.0 + f64::from(u8::try_from(index % 4).expect("remainder fits in u8")) * 0.5),
            )
        })
        .collect();
    let bytes = Chunk::from_points(FieldType::Float, points)
        .expect("valid points should form a chunk")
        .encode();
    assert!(bytes.len() < 1000 * 3, "regular floats should compress compactly");

    for field_type in [
        FieldType::Float,
        FieldType::Int,
        FieldType::UInt,
        FieldType::Bool,
        FieldType::Str,
    ] {
        let chunk = Chunk::from_points(field_type, Vec::new()).expect("empty columns are valid");
        assert!(chunk.is_empty() && chunk.column().is_empty());
        assert_eq!((chunk.len(), chunk.column().len()), (0, 0));
        assert_eq!(
            Chunk::decode(&chunk.encode()).expect("empty chunk should decode"),
            chunk
        );
    }
}

#[test]
fn public_column_and_chunk_operations_keep_typed_order() {
    for values in samples() {
        let field_type = values[0].field_type();
        let points: Vec<_> = (0..).zip(values.clone()).collect();
        let chunk = Chunk::from_points(field_type, points).expect("valid points should form a chunk");
        assert_eq!(chunk.slice(1, 3).points(), chunk.points()[1..3]);
        let mut gathered = Column::new(field_type);
        gathered.push(values[2].clone()).expect("matching value should append");
        gathered.push(values[0].clone()).expect("matching value should append");
        assert_eq!(chunk.column().gather(&[2, 0]), gathered);

        let timestamps = [5, 1, 5, 3];
        let shuffled: Vec<_> = timestamps.iter().copied().zip(values.clone()).collect();
        let expected = normalize(shuffled.clone());
        let (times, values): (Vec<_>, Vec<_>) = shuffled.into_iter().unzip();
        let mut column = Column::new(field_type);
        for value in values {
            column.push(value).expect("matching values should append");
        }
        assert_eq!(Chunk::from_columns(times, column).points(), expected);
    }

    let mut ints = Column::new(FieldType::Int);
    assert!(ints.push(FieldValue::Float(1.0)).is_err());
    assert!(Chunk::from_points(FieldType::Str, vec![(1, FieldValue::Bool(true))]).is_err());
}

#[test]
fn append_preserves_value_order_for_every_column_type() {
    for values in samples() {
        let field_type = values[0].field_type();
        let mut first = Column::new(field_type);
        let mut later = Column::new(field_type);
        first.push(values[0].clone()).expect("first value matches column type");
        for value in &values[1..] {
            later.push(value.clone()).expect("later value matches column type");
        }
        first.append(later).expect("matching column types should append");
        let actual: Vec<_> = (0..first.len()).map(|index| first.get(index)).collect();
        assert_eq!(actual, values, "appending {field_type:?} must preserve value order");
    }
}

#[test]
fn corrupt_chunks_are_errors_at_the_public_decoder() {
    assert!(Chunk::decode(&[]).is_err());
    assert!(Chunk::decode(&[9, 0, 0]).is_err());
    for values in samples() {
        let field_type = values[0].field_type();
        let points: Vec<_> = (0..).zip(values).collect();
        let bytes = Chunk::from_points(field_type, points)
            .expect("valid typed points should form a chunk")
            .encode();
        for cut in 0..bytes.len() {
            assert!(Chunk::decode(&bytes[..cut]).is_err(), "{field_type:?} cut at {cut}");
        }
        let mut extra = bytes.clone();
        extra.push(0);
        assert!(Chunk::decode(&extra).is_err(), "trailing bytes should be rejected");
    }
}

#[test]
fn statistics_describe_and_roundtrip_public_chunk_values() {
    let points = [
        (5, FieldValue::Float(2.0)),
        (1, FieldValue::Float(-1.0)),
        (9, FieldValue::Float(4.5)),
    ];
    let stats = Chunk::from_points(FieldType::Float, points.to_vec())
        .expect("valid floats should form a chunk")
        .stats()
        .expect("nonempty chunk should have statistics");
    let numbers = stats.numbers.expect("float chunk should have numeric statistics");
    assert_eq!((stats.count, stats.min_ts, stats.max_ts), (3, 1, 9));
    assert_eq!((numbers.sum, numbers.min, numbers.max), (5.5, -1.0, 4.5));
    assert_eq!((numbers.first, numbers.last), (Num::Float(-1.0), Num::Float(4.5)));
    assert_eq!(numbers.first.value(), FieldValue::Float(-1.0));

    let integer_stats = Chunk::from_points(
        FieldType::Int,
        [(1, FieldValue::Int(i64::MIN)), (2, FieldValue::Int(i64::MAX))].to_vec(),
    )
    .expect("valid integers should form a chunk")
    .stats()
    .expect("nonempty integer chunk should have statistics")
    .numbers
    .expect("integer chunk should have numeric statistics");
    assert_eq!(
        (integer_stats.first, integer_stats.last),
        (Num::Int(i64::MIN), Num::Int(i64::MAX))
    );
    assert_eq!(
        (integer_stats.min, integer_stats.max),
        (i64::MIN as f64, i64::MAX as f64)
    );

    let unsigned_stats = Chunk::from_points(FieldType::UInt, vec![(1, FieldValue::UInt(u64::MAX))])
        .expect("valid unsigned values should form a chunk")
        .stats()
        .expect("nonempty unsigned chunk should have statistics")
        .numbers
        .expect("unsigned chunk should have numeric statistics");
    assert_eq!(
        (unsigned_stats.first.value(), unsigned_stats.sum),
        (FieldValue::UInt(u64::MAX), u64::MAX as f64)
    );

    for values in samples() {
        let field_type = values[0].field_type();
        let points: Vec<_> = (-3..).zip(values).collect();
        let stats = Chunk::from_points(field_type, points)
            .expect("valid typed points should form a chunk")
            .stats()
            .expect("nonempty chunk should have statistics");
        assert_eq!(
            stats.numbers.is_some(),
            !matches!(field_type, FieldType::Bool | FieldType::Str)
        );
        assert_eq!(
            ChunkStats::decode(&stats.encode()).expect("encoded statistics should decode"),
            stats
        );
    }
    assert!(Chunk::from_points(FieldType::Float, Vec::new())
        .expect("empty chunk should be valid")
        .stats()
        .is_none());
}

#[test]
fn corrupt_statistics_are_errors() {
    let stats = Chunk::from_points(FieldType::Float, vec![(1, FieldValue::Float(1.0))])
        .expect("valid float should form a chunk")
        .stats()
        .expect("nonempty chunk should have statistics");
    let bytes = stats.encode();
    for cut in 0..bytes.len() {
        assert!(ChunkStats::decode(&bytes[..cut]).is_err(), "cut at {cut}");
    }
    let mut extra = bytes.clone();
    extra.push(0);
    assert!(ChunkStats::decode(&extra).is_err());
    assert!(ChunkStats::decode(&[0, 0, 0, 0]).is_err());
    let mut unknown_type = bytes.clone();
    unknown_type[3] = 9;
    assert!(ChunkStats::decode(&unknown_type).is_err());
    assert_eq!(
        ChunkStats::decode(&bytes).expect("valid statistics should decode"),
        stats
    );
}
