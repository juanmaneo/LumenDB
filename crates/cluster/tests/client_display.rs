use lumen_cluster::client::{read_reply, read_request, Code, Reply, ResultRow};
use std::io::{self, BufReader, Read};

struct Broken;

impl Read for Broken {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        Err(io::Error::other("broken"))
    }
}

#[test]
fn connection_read_failures_are_returned_by_public_codecs() {
    let after = |head: &'static [u8]| BufReader::new(head.chain(Broken));
    for (what, error) in [
        ("a request", read_request(&mut after(b"")).expect_err("read request")),
        (
            "a write",
            read_request(&mut after(b"WRITE 5\n")).expect_err("read write body"),
        ),
        ("a reply", read_reply(&mut after(b"")).expect_err("read reply")),
        ("the rows", read_reply(&mut after(b"ROWS 1\n")).expect_err("read rows")),
    ] {
        assert_eq!(error.to_string(), "broken", "{what}");
    }
}

#[test]
fn replies_have_short_display_text() {
    assert_eq!(Reply::Ok("PONG".to_string()).to_string(), "PONG");
    assert_eq!(
        Reply::Rows(vec![ResultRow {
            series: "a".to_string(),
            ts: 1,
            value: "2".to_string(),
        }])
        .to_string(),
        "1 rows"
    );
    let error = Reply::Err {
        code: Code::NotLeader,
        text: "3".to_string(),
    };
    assert_eq!(error.to_string(), "notleader 3");
}
