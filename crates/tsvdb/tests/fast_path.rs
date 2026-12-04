//! The line protocol fast path must store what the parser and `write_points`
//! store, for the payloads it accepts, and must refuse the others with the
//! same error.

#[path = "support/scratch.rs"]
mod scratch;

use lumen_tsvdb::time::now_ns;
use lumen_tsvdb::{lineproto, Db, Query};
use scratch::{opts, Scratch};

#[test]
fn the_fast_way_makes_what_the_slow_way_makes() {
    let (a, b) = (Scratch::new("fast-a"), Scratch::new("fast-b"));
    let fast = Db::open(a.path(), opts()).expect("open the fast database");
    let slow = Db::open(b.path(), opts()).expect("open the reference database");
    let payloads = [
        // Teaches: the series, and the order of the fields. Comments are left out.
        "cpu,host=a usage=1.5,cores=4i,up=t,n=7u 100\ncpu,host=b usage=2.5,cores=8i,up=f,n=9u 100\n#c a=b\n#d a=1\n",
        // The same, the fast way, and an empty line.
        "cpu,host=a usage=2.5,cores=4i,up=f,n=8u 200\ncpu,host=b usage=3.5,cores=8i,up=t,n=10u 200\n\n",
        // Out of order, and a point that is written again.
        "cpu,host=a usage=9.5,cores=1i,up=t,n=1u 100\ncpu,host=a usage=0.5,cores=2i,up=t,n=2u 50\n",
        // A series that is new, and fields in another order.
        "cpu,host=c usage=1,cores=1i,up=t,n=1u 300\ncpu,host=a cores=5i,usage=1.25,n=3u,up=f 400\n",
        // A string, an escape, a space where it should not be.
        "cpu,host=a usage=1,cores=1i,up=t,n=1u,note=\"hi there\" 500\ncpu\\ x,host=a v=1 500\n  cpu,host=b usage=1,cores=1i,up=t,n=1u 500\n",
        // A series with a string, again: nothing fast about it. And the others.
        "cpu,host=a usage=1,cores=1i,up=t,n=1u,note=\"again\" 600\ncpu,host=b usage=4.5,cores=9i,up=f,n=11u 600\n",
        "cpu,host=c usage=2,cores=2i,up=f,n=2u 700\ncpu,host=c usage=-3.25e1,cores=-2i,up=T,n=0u 800\n",
        // Numbers that have to be parsed with care.
        "cpu,host=b usage=0.1,cores=1i,up=t,n=1u 900\ncpu,host=b usage=123456789.123456789,cores=1i,up=t,n=1u 901\ncpu,host=b usage=1e3,cores=1i,up=t,n=1u 902\n",
    ];
    let errors = [
        // The type of a field changes; a value that is nothing; a field twice; no field;
        // a number where a string is stored.
        "cpu,host=a usage=1i,cores=4i,up=t,n=7u 1000\n",
        "cpu,host=a usage=1,cores=1i,up=t,n=1u,note=5 1000\n",
        "cpu,host=a usage=abc,cores=4i,up=t,n=7u 1000\n",
        "cpu,host=a usage=1,usage=2,cores=4i,up=t,n=7u 1000\n",
        "cpu,host=a\n",
    ];
    for (i, text) in payloads.iter().enumerate() {
        let points = lineproto::parse(text).expect("a payload the parser accepts");
        slow.write_points(&points).expect("write the reference");
        assert_eq!(
            fast.write_lines(text).expect("write the fast way"),
            points.len(),
            "payload {i}"
        );
        assert_eq!(
            fast.dump().expect("dump the fast database"),
            slow.dump().expect("dump the reference database"),
            "payload {i}"
        );
    }
    let stats = fast.stats();
    assert!(stats.fast_writes >= 3, "{stats:?}");
    assert_eq!(slow.stats().fast_writes, 0, "the reference never takes the fast path");
    for text in errors {
        let want = lineproto::parse(text).and_then(|p| slow.write_points(&p));
        let got = fast.write_lines(text).map(|_| ());
        assert_eq!(
            got.expect_err("the fast way must refuse the payload").to_string(),
            want.expect_err("the reference must refuse the payload").to_string(),
            "{text:?}"
        );
    }
    assert_eq!(
        fast.dump().expect("dump"),
        slow.dump().expect("dump"),
        "a refused payload stores nothing"
    );
    fast.close().expect("close");
    let reopened = Db::open(a.path(), opts()).expect("reopen");
    assert_eq!(reopened.dump().expect("dump"), slow.dump().expect("dump"), "replayed");
    reopened.flush().expect("flush the reopened database");
    slow.flush().expect("flush the reference");
    assert_eq!(reopened.dump().expect("dump"), slow.dump().expect("dump"), "flushed");
    let before = now_ns();
    reopened
        .write_lines("cpu,host=a usage=1,cores=1i,up=t,n=1u\n")
        .expect("a payload without a timestamp");
    let q = Query::new("cpu", "usage").filter("host", "a").latest();
    let ts = reopened.query(&q).expect("query")[0].ts;
    assert!(
        (before..=now_ns()).contains(&ts),
        "a point without a timestamp gets the time of the write"
    );
}
