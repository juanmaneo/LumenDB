//! Lines the fast path cannot take, plain lines it must take, and payloads
//! large enough to be parsed in pieces: each must store what the parser
//! stores, and refuse what the parser refuses.

#[path = "support/paired.rs"]
mod paired;
#[path = "support/scratch.rs"]
mod scratch;

use paired::Pair;
use std::fmt::Write;

const KNOWN: &str = "cpu,host=a usage=1.5,cores=4i,up=t 10";

#[test]
fn lines_the_fast_path_refuses_are_stored_as_the_parser_stores_them() {
    let pair = Pair::open("refused");
    pair.write(KNOWN);
    pair.write("m n=7u 0");
    for line in [
        // A series that is not known, in the text as it is.
        "cpu,host=b usage=1.5,cores=4i,up=t 10",
        "cpu,host=a,x=y usage=1.5,cores=4i,up=t 10",
        // Fields not where they were: another order, fewer, more, other names.
        "cpu,host=a cores=4i,usage=1.5,up=t 10",
        "cpu,host=a usage=1.5,cores=4i 10",
        "cpu,host=a usage=1.5,cores=4i,up=t,extra=1 10",
        "cpu,host=a usage=1.5,cores=4i,upx=t 10",
        "cpu,host=a usage=1.5,cores=4i,up 10",
        "cpu,host=a usage=1.5 cores=4i 10",
        "cpu,host=a usage=1.5,,cores=4i,up=t 10",
        // Values of other types than the columns, or no value.
        "cpu,host=a usage=1i,cores=4i,up=t 10",
        "cpu,host=a usage=1u,cores=4i,up=t 10",
        "cpu,host=a usage=t,cores=4i,up=t 10",
        "cpu,host=a usage=1.5,cores=4,up=t 10",
        "cpu,host=a usage=1.5,cores=4.5i,up=t 10",
        "cpu,host=a usage=1.5,cores=4u,up=t 10",
        "cpu,host=a usage=1.5,cores=4i,up=yes 10",
        "cpu,host=a usage=nan,cores=4i,up=t 10",
        "cpu,host=a usage=inf,cores=4i,up=t 10",
        "cpu,host=a usage=,cores=4i,up=t 10",
        "m n=-1u",
        "m n=1",
        // A string column, which is never fast.
        "s text=a",
        // A timestamp that is not one.
        "cpu,host=a usage=1.5,cores=4i,up=t 1.5",
        "cpu,host=a usage=1.5,cores=4i,up=t x",
        "cpu,host=a usage=1.5,cores=4i,up=t 99999999999999999999",
        // Not plain.
        "cpu\\,host=a usage=1.5,cores=4i,up=t 10",
        "cpu,host=a usage=1.5,cores=4i,up=t\r",
        "cpu v=1 5 6",
        "  cpu,host=a usage=1.5,cores=4i,up=t 11",
        "",
        "\n\n",
    ] {
        pair.write(line);
        pair.write(&format!("{KNOWN}\n{line}"));
    }
    pair.assert_same("refused lines");
}

#[test]
fn string_fields_of_a_known_series_are_stored_as_the_parser_stores_them() {
    let pair = Pair::open("strings");
    pair.write("s,host=a text=\"hello\",n=1i 10");
    pair.write("s,host=a text=\"world\",n=2i 20\ns,host=a text=\"x\",n=3i 30");
    pair.assert_same("string fields of a known series");
}

#[test]
fn teaching_payloads_are_stored_as_the_parser_stores_them() {
    let pair = Pair::open("teaching");
    for payload in [
        // Teaches the series and the order of the fields. Comments are left out.
        "cpu,host=a usage=1.5,cores=4i,up=t,n=7u 100\ncpu,host=b usage=2.5,cores=8i,up=f,n=9u 100\n#c a=b\n#d a=1\n",
        // The same, the fast way, and an empty line.
        "cpu,host=a usage=2.5,cores=4i,up=f,n=8u 200\ncpu,host=b usage=3.5,cores=8i,up=t,n=10u 200\n\n",
        // Out of order, and a point that is written again.
        "cpu,host=a usage=9.5,cores=1i,up=t,n=1u 100\ncpu,host=a usage=0.5,cores=2i,up=t,n=2u 50\n",
        // A series that is new, and fields in another order.
        "cpu,host=c usage=1,cores=1i,up=t,n=1u 300\ncpu,host=a cores=5i,usage=1.25,n=3u,up=f 400\n",
        // A string, an escape, a space where it should not be.
        "cpu,host=a usage=1,cores=1i,up=t,n=1u,note=\"hi there\" 500\ncpu\\ x,host=a v=1 500\n  cpu,host=b usage=1,cores=1i,up=t,n=1u 500\n",
        // A series with a string: nothing fast about it.
        "cpu,host=a usage=1,cores=1i,up=t,n=1u,note=\"again\" 600\ncpu,host=b usage=4.5,cores=9i,up=f,n=11u 600\n",
        "cpu,host=c usage=2,cores=2i,up=f,n=2u 700\ncpu,host=c usage=-3.25e1,cores=-2i,up=T,n=0u 800\n",
        // Numbers that have to be parsed with care.
        "cpu,host=b usage=0.1,cores=1i,up=t,n=1u 900\ncpu,host=b usage=123456789.123456789,cores=1i,up=t,n=1u 901\ncpu,host=b usage=1e3,cores=1i,up=t,n=1u 902\n",
        // Escaped and quoted text, a carriage return, and timestamps that are not.
        "cpu,host=a\\ b usage=1,cores=1i,up=t,n=1u 1000\ncpu,host=\"q\" usage=1,cores=1i,up=t,n=1u 1000\n",
        "cpu,host=a usage=1,cores=1i,up=t,n=1u 1001\r\n",
        "cpu,host=a usage=1,cores=1i,up=t,n=1u 1.5\n",
        // Duplicate tags, and a name that is twice.
        "cpu,host=a,host=b usage=1,cores=1i,up=t,n=1u 1100\n",
        "cpu,host=a usage=1,usage=2,cores=1i,up=t,n=1u 1100\n",
        // Non-ASCII series and values.
        "café,host=é usage=1,cores=1i,up=t,n=1u 1200\ncafé,host=é usage=2,cores=2i,up=f,n=2u 1201\n",
        "cpu,host=a usage=1,cores=1i,up=t,n=1u 1300\nnope\n",
    ] {
        pair.write(payload);
    }
    pair.assert_same("teaching payloads");
}

#[test]
fn comments_with_incomplete_fields_do_not_poison_the_fast_path_cache() {
    let pair = Pair::open("comment-fields");
    pair.write("# ignored=a,incomplete\n");
    pair.write(KNOWN);
    pair.write("cpu,host=a usage=2.5,cores=8i,up=f 20");
    pair.assert_same("comment with an incomplete field");
    assert!(
        pair.fast.stats().fast_writes > 0,
        "a comment must not prevent learning valid fields"
    );
}

#[test]
fn an_unterminated_line_longer_than_a_segment_is_not_split() {
    let pair = Pair::open("long-unterminated");
    let tag = "x".repeat(300_000);
    let line = format!("cpu,host={tag} usage=1.5 10");
    pair.write(&line);
    pair.write(&line);
    pair.assert_same("long unterminated line");
    assert!(
        pair.fast.stats().fast_writes > 0,
        "the complete long line must be learned"
    );
}

#[test]
fn a_payload_ending_at_a_segment_boundary_has_no_spurious_empty_piece() {
    let pair = Pair::open("segment-boundary");
    let tag = "x".repeat(300_000);
    let line = format!("cpu,host={tag} usage=1.5 10\n");
    pair.write(&line);
    pair.write(&line);
    pair.assert_same("line ending at a segment boundary");
    assert!(
        pair.fast.stats().fast_writes > 0,
        "the line before the final newline must be learned"
    );
}

#[test]
fn a_large_payload_is_parsed_in_pieces_and_stored_as_the_parser_stores_it() {
    let pair = Pair::open("large");
    let mut teach = String::new();
    for host in 0..50 {
        writeln!(teach, "cpu,host=h{host} usage=1.5,cores=1i,up=t 0").expect("write to a string");
        writeln!(teach, "cpu,host=é{host} usage=1.5,cores=1i,up=t 0").expect("write to a string");
    }
    pair.write(&teach);
    let mut text = String::new();
    for i in 0..60_000 {
        let host = if i % 2 == 0 { "h" } else { "é" };
        writeln!(text, "cpu,host={host}{} usage={i}.5,cores={i}i,up=t {}", i % 50, i + 1).expect("write to a string");
    }
    assert!(text.len() > 256 << 10, "the payload must span several pieces");
    pair.write(&text);
    pair.assert_same("large payload");
    assert!(pair.fast.stats().fast_writes > 0, "the fast path took no piece");
}
