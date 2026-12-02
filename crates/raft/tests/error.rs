use lumen_raft::{Error, LogError, StorageError};
#[test]
fn display() {
    assert!(format!("{}", Error::from(std::io::Error::other("s"))).contains('s'));

    let e = Error::LogInconsistency(LogError::TruncatesCommitted);
    assert_eq!(
        e.to_string(),
        "log inconsistency: append would truncate committed entries"
    );
    assert!(format!("{}", Error::NotConfigured).contains("not in peer set"));
    assert!(format!("{}", Error::NotLeader(Some(3))).contains("Some(3)"));
    assert!(Error::NotReady.to_string().ends_with("retry"));
    assert_eq!(Error::BadSnapshot("too new").to_string(), "bad snapshot: too new");
    assert_eq!(
        Error::BadMessage("unknown version").to_string(),
        "malformed message: unknown version"
    );
    assert_eq!(
        Error::Transfer("not a voter").to_string(),
        "leadership transfer failed: not a voter"
    );
    assert_eq!(Error::Timeout.to_string(), "timed out");
    assert_eq!(Error::Stopped.to_string(), "the server has stopped");
    assert_eq!(Error::from(std::io::Error::other("disk")).to_string(), "storage: disk");
    assert_eq!(
        Error::BadConfig("one at a time").to_string(),
        "membership change refused: one at a time"
    );
}

#[test]
fn log_error_display() {
    let cases = [
        (LogError::BeyondLast { index: 5, last: 3 }, "index 5 beyond last 3"),
        (
            LogError::InvalidRange {
                from: 1,
                to: 9,
                last: 3,
            },
            "range (1,9] invalid, last=3",
        ),
        (
            LogError::NotContiguous { index: 7, last: 3 },
            "entry index 7 not contiguous (last=3)",
        ),
        (
            LogError::DoesNotFollow {
                index: 4,
                term: 1,
                prev_index: 3,
                prev_term: 2,
            },
            "entry (4, term 1) does not follow (3, term 2)",
        ),
        (LogError::TruncatesCommitted, "append would truncate committed entries"),
        (
            LogError::NotAboveBase { index: 2, base: 5 },
            "snapshot at 2 is not above the base 5",
        ),
        (
            LogError::BadConfig { index: 8 },
            "configuration entry 8 holds no valid voter list",
        ),
    ];
    for (e, want) in cases {
        assert_eq!(e.to_string(), want);
    }
}

#[test]
fn storage_errors_expose_original_io_errors() {
    for storage in [
        StorageError::from(std::io::Error::from_raw_os_error(13)),
        StorageError::from(flashkv::Error::Io(std::io::Error::from_raw_os_error(13))),
    ] {
        assert_eq!(
            storage
                .io_error()
                .expect("the original I/O error must remain accessible")
                .raw_os_error(),
            Some(13)
        );
    }
    assert!(
        StorageError::StateCopiesDamaged.io_error().is_none(),
        "corruption must not invent an I/O cause"
    );
}

#[test]
fn conversions() {
    let io_error: Error = std::io::Error::other("disk on fire").into();
    assert_eq!(
        io_error
            .io_error()
            .expect("the I/O cause must survive conversion")
            .kind(),
        std::io::ErrorKind::Other
    );
    let corruption: Error = flashkv::Error::Corruption("bad".into()).into();
    assert!(
        matches!(corruption, Error::Storage(StorageError::Flashkv(flashkv::Error::Corruption(ref why))) if why == "bad")
    );
}
