//! How to talk to a node from outside: a line-based text protocol over TCP,
//! the server that answers it for a [`ReplicatedDb`] ([`ClientServer`]), and
//! two clients ([`Client`]: one node; [`ClusterClient`]: a cluster, which
//! finds the leader).
//!
//! One request per line, the reply to each in order, on a connection that
//! stays open:
//!
//! | request | reply |
//! |---|---|
//! | `PING` | `OK PONG` |
//! | `STATUS` | `OK id=1 role=leader term=3 leader=1 voters=1,2,3 learners= commit=9 applied=9 snapshot=0 raft=ADDR` |
//! | `WRITE <bytes>`, a newline, then that many bytes of line protocol | `OK <points>` |
//! | `QUERY <consistent\|local> <measurement> <field> [start=NS] [end=NS] [agg=A] [every=NS] [align=calendar\|start] [fill=prev\|linear\|NUMBER] [latest=1] [top=N] [where=<tag>=<value>]...` | `ROWS <n>`, then n lines `series TAB ts TAB value` |
//! | `RETAIN <measurement\|*> <keep-ns>` | `OK <cutoff-ns>`, or `OK nothing`: on every node, the partitions that end before the cutoff (the earlier of the leader's clock and its newest point, minus `keep`) are dropped |
//! | `PEER <id> <addr>` | `OK ok`: where to send messages to node `id` (saved: it is still known after a restart) |
//! | `ADD-LEARNER <id>`, `REMOVE-LEARNER <id>` | `OK added`, `OK removed` |
//! | `ADD-VOTER <id>`, `REMOVE-VOTER <id>` | `OK <index of the configuration entry>` |
//! | `TRANSFER <id>` | `OK transferred`: leadership is handed to voter `id`, which now leads |
//! | `SHUTDOWN` | `OK stopping`, and the node stops |
//!
//! Anything can fail with `ERR <code> <text>`; see [`Code`]. A request that
//! cannot be parsed gets `ERR bad`, and the connection is closed. Names in a
//! query (measurement, field, tags, values) are percent-encoded: everything
//! but ASCII letters, digits and `._-:/,` is `%XX`, so a space or `=` never
//! occurs inside one. In rows, a backslash, tab, newline and carriage return
//! are written `\\`, `\t`, `\n` and `\r`.
//!
//! **Which node.** Writes, consistent queries and membership changes only
//! work on the leader (so does `TRANSFER`): elsewhere the reply is `ERR
//! notleader <id of the leader, or "unknown">`. A [`ClusterClient`] tries the nodes it was given
//! until one is the leader. It retries only when the request cannot have
//! been applied: a node that cannot be reached, `notleader` and `notready`.
//! A write that fails with `timeout` or a lost connection may or may not have
//! been applied, and the client does not guess.
//!
//! **Limits.** A request line is at most [`MAX_HEADER`] bytes and a write
//! at most [`MAX_BODY`] bytes.
//!
//! **Authentication.** With a [`Secret`] ([`ClientServer::start_with`],
//! [`Client::connect_with`], [`ClusterClient::set_secret`]), a connection
//! starts with a handshake that proves both ends know it, and everything
//! after is checked (see [`raft::auth`]). A client that has none, or another,
//! never gets a reply, so it cannot write, read or change the membership: with
//! another secret it is told so, and with none it just times out (or cannot
//! read what it gets). This is the same secret as the nodes use
//! among themselves, and whoever has it is trusted with everything: there are
//! no roles. There is **no encryption**: the requests and rows cross the
//! network as they are. The handshake of a connection that is not
//! authenticated waits as long as the server's `timeout`, and costs a thread
//! until then. Both sides must agree: a server without a secret does not
//! speak the handshake.

use crate::{Error, ReplicatedDb};
use parking_lot::{Condvar, Mutex};
use raft::{AuthStream, NodeId, Secret};
use std::collections::BTreeMap;
use std::fmt;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{AddrParseError, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::num::{ParseFloatError, ParseIntError};
use std::string::FromUtf8Error;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use tsvdb::{Agg, Align, Fill, Query};

#[derive(Clone, Default)]
struct SocketFaults {
    #[cfg(test)]
    next: Arc<Mutex<BTreeMap<&'static str, io::Error>>>,
}

impl SocketFaults {
    // Not generic: a generic body would get one copy per instantiation, and each copy
    // would count the injected-failure branch as missed unless that exact type faults.
    //
    // Both fault sources fold into one `Option` instead of each having its own early
    // return: the unit-test build never sets the coverage environment variable, so a
    // separate coverage branch would always count as missed there.
    fn check(&self, _operation: &'static str) -> io::Result<()> {
        let fault = None;
        #[cfg(test)]
        let fault = fault.or_else(|| self.next.lock().remove(_operation));
        #[cfg(coverage)]
        let fault = fault.or_else(|| coverage_fault(_operation));
        fault.map_or(Ok(()), Err)
    }

    fn run<T>(&self, operation: &'static str, action: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
        self.check(operation).and_then(|()| action())
    }

    #[cfg(test)]
    fn fail_next(&self, operation: &'static str, kind: io::ErrorKind) {
        self.next
            .lock()
            .insert(operation, io::Error::new(kind, "injected socket failure"));
    }
}

#[cfg(coverage)]
fn coverage_fault(operation: &'static str) -> Option<io::Error> {
    static CLAIMED: AtomicBool = AtomicBool::new(false);
    injected_fault(
        std::env::var_os("LUMEN_CLUSTER_COVERAGE_FAULT").as_deref(),
        operation,
        &CLAIMED,
    )
}

// Split out of `coverage_fault` so that unit tests run this logic too: the environment is
// process-wide, and the unit-test binary never sets it.
#[cfg(any(coverage, test))]
fn injected_fault(
    requested: Option<&std::ffi::OsStr>,
    operation: &'static str,
    claimed: &AtomicBool,
) -> Option<io::Error> {
    if requested? != std::ffi::OsStr::new(operation) {
        return None;
    }
    if claimed.swap(true, Ordering::SeqCst) {
        return None;
    }
    Some(match operation {
        "listener.accept" => io::Error::from(io::ErrorKind::Interrupted),
        _ => io::Error::other("coverage-injected failure"),
    })
}

fn configure_listener(listener: &TcpListener, faults: &SocketFaults) -> io::Result<SocketAddr> {
    faults.run("listener.set_nonblocking", || listener.set_nonblocking(true))?;
    faults.run("listener.local_addr", || listener.local_addr())
}

fn bind_listener(listen: SocketAddr, faults: &SocketFaults) -> io::Result<(TcpListener, SocketAddr)> {
    let listener = faults.run("listener.bind", || TcpListener::bind(listen))?;
    let addr = configure_listener(&listener, faults)?;
    Ok((listener, addr))
}

fn configure_accepted_stream(stream: &TcpStream, faults: &SocketFaults) -> io::Result<TcpStream> {
    faults.run("accepted.set_nonblocking", || stream.set_nonblocking(false))?;
    faults.run("accepted.set_nodelay", || stream.set_nodelay(true))?;
    faults.run("accepted.try_clone", || stream.try_clone())
}

fn configure_client_stream(stream: &TcpStream, timeout: Duration, faults: &SocketFaults) -> io::Result<()> {
    faults.run("client.set_nodelay", || stream.set_nodelay(true))?;
    faults.run("client.set_read_timeout", || stream.set_read_timeout(Some(timeout)))?;
    faults.run("client.set_write_timeout", || stream.set_write_timeout(Some(timeout)))
}

/// The longest request line, in bytes.
pub const MAX_HEADER: u64 = 64 * 1024;

/// The most line protocol one `WRITE` carries, in bytes.
pub const MAX_BODY: u64 = 64 * 1024 * 1024;

/// What the handshake of a client connection is for: see [`raft::auth`].
const PURPOSE: &str = "client";

/// The longest line a client accepts in a reply (a row).
const MAX_REPLY_LINE: u64 = 1024 * 1024;

/// How long a [`ClusterClient`] waits before it goes through the nodes again.
const RETRY_PAUSE: Duration = Duration::from_millis(20);

/// A malformed client-protocol token, request, or reply.
///
/// [`read_request`] and [`read_reply`] retain this error inside an
/// `io::Error` of kind `InvalidData`. Only a wire reply formats it as text.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ParseError {
    #[error("unknown or malformed request")]
    MalformedRequest,
    #[error("bad %-escape")]
    PercentEscape,
    #[error("not UTF-8")]
    Utf8(#[from] FromUtf8Error),
    #[error("bad escape in a row")]
    RowEscape,
    #[error("not a number: {value:?}")]
    Integer {
        value: String,
        #[source]
        source: ParseIntError,
    },
    #[error("bad address {value:?}")]
    Address {
        value: String,
        #[source]
        source: AddrParseError,
    },
    #[error("line too long or cut off")]
    LineTooLongOrCutOff,
    #[error("write too large")]
    WriteTooLarge,
    #[error("write cut short")]
    WriteCutShort,
    #[error("the query mode is consistent or local")]
    QueryMode,
    #[error("expected key=value")]
    ExpectedOption,
    #[error("unknown alignment")]
    Alignment,
    #[error("unknown fill")]
    Fill {
        value: String,
        #[source]
        source: ParseFloatError,
    },
    #[error("unknown fill")]
    NonFiniteFill,
    #[error("unknown aggregate")]
    Aggregate,
    #[error("where= expects tag=value")]
    ExpectedTagValue,
    #[error("unknown query option {0:?}")]
    QueryOption(String),
    #[error("a row has three fields")]
    RowFields,
    #[error("reply without a verb")]
    MissingReplyVerb,
    #[error("ERR without a text")]
    MissingErrorText,
    #[error("unknown error code")]
    ErrorCode,
    #[error("unknown reply")]
    ReplyVerb,
}

/// A client runtime failure retained inside an `io::Error`.
#[derive(Debug, thiserror::Error)]
pub enum RuntimeError {
    /// Cleanup continues after the first error; neither cause is discarded.
    #[error("{previous}; {next}")]
    Multiple {
        #[source]
        previous: io::Error,
        next: io::Error,
    },
    #[error("client worker panicked: {message}")]
    WorkerPanic { message: String },
    #[error("client patience exceeds the clock range")]
    DeadlineOverflow,
}

type Parse<T> = std::result::Result<T, ParseError>;

fn invalid(error: ParseError) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

/// A membership change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Change {
    AddLearner,
    AddVoter,
    RemoveVoter,
    RemoveLearner,
}

impl Change {
    pub const ALL: [Change; 4] = [
        Change::AddLearner,
        Change::AddVoter,
        Change::RemoveVoter,
        Change::RemoveLearner,
    ];

    /// The word that starts the request.
    pub fn verb(self) -> &'static str {
        match self {
            Change::AddLearner => "ADD-LEARNER",
            Change::AddVoter => "ADD-VOTER",
            Change::RemoveVoter => "REMOVE-VOTER",
            Change::RemoveLearner => "REMOVE-LEARNER",
        }
    }

    pub fn parse(verb: &str) -> Parse<Change> {
        Change::ALL
            .into_iter()
            .find(|c| c.verb() == verb)
            .ok_or(ParseError::MalformedRequest)
    }
}

/// A request to a node.
#[derive(Clone, Debug, PartialEq)]
pub enum Request {
    Ping,
    Status,
    /// Line protocol, as text.
    Write(String),
    Query {
        /// Linearizable, on the leader; otherwise the node's own copy.
        consistent: bool,
        query: Query,
        /// Keep the `n` rows with the largest values.
        top: Option<u64>,
    },
    /// Messages for this node go to this address.
    Peer(NodeId, SocketAddr),
    Member(Change, NodeId),
    /// Hand leadership to this voter.
    Transfer(NodeId),
    /// Keep the last `keep` ns of the data of a measurement (of everything
    /// if `None`), on every node.
    Retain {
        measurement: Option<String>,
        keep: i64,
    },
    Shutdown,
}

/// Why a request failed; the word after `ERR`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Code {
    /// Not the leader; the text is the leader's id, or `unknown`.
    NotLeader,
    /// The leader has not committed an entry of its own term yet: retry.
    NotReady,
    /// Not done in time. A write may still commit.
    Timeout,
    /// The node is shutting down.
    Stopped,
    /// A membership change or a leadership transfer the leader refuses, or
    /// that the target did not complete: the text says why.
    Refused,
    /// The write committed and the database refused it (for example, a
    /// field that already has another type).
    Rejected,
    /// The request is malformed, or the query is invalid.
    Bad,
    /// Anything else, such as a failing disk.
    Internal,
}

impl Code {
    pub const ALL: [Code; 8] = [
        Code::NotLeader,
        Code::NotReady,
        Code::Timeout,
        Code::Stopped,
        Code::Refused,
        Code::Rejected,
        Code::Bad,
        Code::Internal,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Code::NotLeader => "notleader",
            Code::NotReady => "notready",
            Code::Timeout => "timeout",
            Code::Stopped => "stopped",
            Code::Refused => "refused",
            Code::Rejected => "rejected",
            Code::Bad => "bad",
            Code::Internal => "internal",
        }
    }

    fn parse(name: &str) -> Option<Code> {
        Code::ALL.into_iter().find(|c| c.name() == name)
    }
}

/// A row of a query result: [`tsvdb::Row`] with the value as text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResultRow {
    pub series: String,
    pub ts: i64,
    pub value: String,
}

/// The reply to a request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    Ok(String),
    Rows(Vec<ResultRow>),
    Err { code: Code, text: String },
}

impl fmt::Display for Reply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Reply::Ok(text) => f.write_str(text),
            Reply::Rows(rows) => write!(f, "{} rows", rows.len()),
            Reply::Err { code, text } => write!(f, "{} {text}", code.name()),
        }
    }
}

/// Everything but ASCII letters, digits and `._-:/,` as `%XX`.
pub fn encode_token(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b.is_ascii_alphanumeric() || b"._-:/,".contains(&b) {
            true => out.push(char::from(b)),
            false => {
                const HEX: &[u8; 16] = b"0123456789ABCDEF";
                out.push('%');
                out.push(char::from(HEX[usize::from(b >> 4)]));
                out.push(char::from(HEX[usize::from(b & 0x0f)]));
            }
        }
    }
    out
}

/// The inverse of [`encode_token`].
pub fn decode_token(s: &str) -> Parse<String> {
    let mut out = Vec::with_capacity(s.len());
    let mut bytes = s.bytes();
    while let Some(b) = bytes.next() {
        if b != b'%' {
            out.push(b);
            continue;
        }
        let mut digit = || {
            bytes.next().and_then(|c| match c {
                b'0'..=b'9' => Some(c - b'0'),
                b'a'..=b'f' => Some(c - b'a' + 10),
                b'A'..=b'F' => Some(c - b'A' + 10),
                _ => None,
            })
        };
        match (digit(), digit()) {
            (Some(hi), Some(lo)) => out.push((hi << 4) | lo),
            _ => return Err(ParseError::PercentEscape),
        }
    }
    String::from_utf8(out).map_err(ParseError::Utf8)
}

fn escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            other_char => out.push(other_char),
        }
    }
    out
}

fn unescape(s: &str) -> Parse<String> {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        out.push(match chars.next() {
            Some('\\') => '\\',
            Some('t') => '\t',
            Some('n') => '\n',
            Some('r') => '\r',
            _ => return Err(ParseError::RowEscape),
        });
    }
    Ok(out)
}

fn uint(s: &str) -> Parse<u64> {
    s.parse().map_err(|source| ParseError::Integer {
        value: s.to_owned(),
        source,
    })
}

fn int(s: &str) -> Parse<i64> {
    s.parse().map_err(|source| ParseError::Integer {
        value: s.to_owned(),
        source,
    })
}

fn parse_fill(value: &str) -> Parse<Fill> {
    match value {
        "prev" => Ok(Fill::Prev),
        "linear" => Ok(Fill::Linear),
        _ => {
            let number: f64 = value.parse().map_err(|source| ParseError::Fill {
                value: value.to_owned(),
                source,
            })?;
            if !number.is_finite() {
                return Err(ParseError::NonFiniteFill);
            }
            Ok(Fill::Value(number))
        }
    }
}

/// The next line without its newline; `None` at the end of the input. Fails
/// on a line longer than `limit` bytes, one that ends before its newline,
/// and one that is not UTF-8.
fn read_line(r: &mut dyn BufRead, limit: u64) -> io::Result<Option<String>> {
    let mut buf = Vec::new();
    if (&mut *r).take(limit).read_until(b'\n', &mut buf)? == 0 {
        return Ok(None);
    }
    if buf.pop() != Some(b'\n') {
        return Err(invalid(ParseError::LineTooLongOrCutOff));
    }
    String::from_utf8(buf)
        .map(Some)
        .map_err(|source| invalid(ParseError::Utf8(source)))
}

impl Request {
    /// The bytes to send: the line, and for a write its body.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = match self {
            Request::Ping => "PING".to_string(),
            Request::Status => "STATUS".to_string(),
            Request::Shutdown => "SHUTDOWN".to_string(),
            Request::Write(text) => format!("WRITE {}", text.len()),
            Request::Peer(id, addr) => format!("PEER {id} {addr}"),
            Request::Member(change, id) => format!("{} {id}", change.verb()),
            Request::Transfer(id) => format!("TRANSFER {id}"),
            Request::Retain { measurement, keep } => {
                let name = measurement.as_deref().map_or("*".to_string(), encode_token);
                format!("RETAIN {name} {keep}")
            }
            Request::Query { consistent, query, top } => query_line(*consistent, query, *top),
        };
        out.push('\n');
        if let Request::Write(text) = self {
            out.push_str(text);
        }
        out.into_bytes()
    }
}

fn query_line(consistent: bool, q: &Query, top: Option<u64>) -> String {
    let mode = if consistent { "consistent" } else { "local" };
    let mut s = format!(
        "QUERY {mode} {} {} start={} end={}",
        encode_token(&q.measurement),
        encode_token(&q.field),
        q.start,
        q.end
    );
    if let Some(agg) = q.agg {
        s.push_str(&format!(" agg={}", agg.name()));
    }
    if let Some(every) = q.every {
        s.push_str(&format!(" every={every}"));
    }
    if q.align != Align::Calendar {
        s.push_str(&format!(" align={}", q.align.name()));
    }
    if let Some(fill) = q.fill {
        s.push_str(&format!(" fill={}", fill.name()));
    }
    if q.latest {
        s.push_str(" latest=1");
    }
    if let Some(n) = top {
        s.push_str(&format!(" top={n}"));
    }
    for (k, v) in &q.filters {
        s.push_str(&format!(" where={}={}", encode_token(k), encode_token(v)));
    }
    s
}

/// Reads one request; `None` when the peer has closed the connection.
/// A malformed request is an `InvalidData` error (the connection is of no
/// further use: where the next request starts is unknown).
pub fn read_request(r: &mut dyn BufRead) -> io::Result<Option<Request>> {
    let Some(line) = read_line(r, MAX_HEADER)? else {
        return Ok(None);
    };
    if let Some(length_text) = line.strip_prefix("WRITE ") {
        let len = uint(length_text).map_err(invalid)?;
        if len > MAX_BODY {
            return Err(invalid(ParseError::WriteTooLarge));
        }
        let mut body = Vec::new();
        (&mut *r).take(len).read_to_end(&mut body)?;
        if body.len() as u64 != len {
            return Err(invalid(ParseError::WriteCutShort));
        }
        let text = String::from_utf8(body).map_err(|source| invalid(ParseError::Utf8(source)))?;
        return Ok(Some(Request::Write(text)));
    }
    parse_request(&line).map(Some).map_err(invalid)
}

fn parse_request(line: &str) -> Parse<Request> {
    let t: Vec<&str> = line.split(' ').collect();
    Ok(match t[..] {
        ["PING"] => Request::Ping,
        ["STATUS"] => Request::Status,
        ["SHUTDOWN"] => Request::Shutdown,
        ["PEER", id, addr] => Request::Peer(
            uint(id)?,
            addr.parse().map_err(|source| ParseError::Address {
                value: addr.to_owned(),
                source,
            })?,
        ),
        ["QUERY", mode, measurement, field, ref options @ ..] => parse_query(mode, measurement, field, options)?,
        ["TRANSFER", id] => Request::Transfer(uint(id)?),
        ["RETAIN", name, keep] => Request::Retain {
            measurement: match name {
                "*" => None,
                token => Some(decode_token(token)?),
            },
            keep: int(keep)?,
        },
        [verb, id] => Request::Member(Change::parse(verb)?, uint(id)?),
        _ => return Err(ParseError::MalformedRequest),
    })
}

fn parse_query(mode: &str, measurement: &str, field: &str, options: &[&str]) -> Parse<Request> {
    let consistent = match mode {
        "consistent" => true,
        "local" => false,
        _ => return Err(ParseError::QueryMode),
    };
    let mut query = Query::new(decode_token(measurement)?, decode_token(field)?);
    let mut top = None;
    for option in options {
        let (key, value) = option.split_once('=').ok_or(ParseError::ExpectedOption)?;
        match key {
            "start" => query.start = int(value)?,
            "end" => query.end = int(value)?,
            "every" => query.every = Some(int(value)?),
            "align" => query.align = Align::parse(value).ok_or(ParseError::Alignment)?,
            "fill" => query.fill = Some(parse_fill(value)?),
            "latest" => query.latest = uint(value)? != 0,
            "top" => top = Some(uint(value)?),
            "agg" => query.agg = Some(Agg::parse(value).ok_or(ParseError::Aggregate)?),
            "where" => {
                let (tag, tag_value) = value.split_once('=').ok_or(ParseError::ExpectedTagValue)?;
                query = query.filter(decode_token(tag)?, decode_token(tag_value)?);
            }
            _ => return Err(ParseError::QueryOption(key.to_owned())),
        }
    }
    Ok(Request::Query { consistent, query, top })
}

impl Reply {
    /// The bytes to send. Text that has a newline in it is cut into one line.
    pub fn encode(&self) -> Vec<u8> {
        let one_line = |s: &str| s.replace(['\n', '\r'], " ");
        match self {
            Reply::Ok(text) => format!("OK {}\n", one_line(text)),
            Reply::Err { code, text } => format!("ERR {} {}\n", code.name(), one_line(text)),
            Reply::Rows(rows) => {
                let mut s = format!("ROWS {}\n", rows.len());
                for r in rows {
                    s.push_str(&format!("{}\t{}\t{}\n", escape(&r.series), r.ts, escape(&r.value)));
                }
                s
            }
        }
        .into_bytes()
    }
}

fn parse_row(line: &str) -> Parse<ResultRow> {
    let f: Vec<&str> = line.split('\t').collect();
    let [series, ts, value] = f[..] else {
        return Err(ParseError::RowFields);
    };
    Ok(ResultRow {
        series: unescape(series)?,
        ts: int(ts)?,
        value: unescape(value)?,
    })
}

/// Reads one reply (`ERR` included: that is an answer, not a failure).
pub fn read_reply(r: &mut dyn BufRead) -> io::Result<Reply> {
    let line = read_line(r, MAX_REPLY_LINE)?.ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
    let (verb, rest) = line
        .split_once(' ')
        .ok_or_else(|| invalid(ParseError::MissingReplyVerb))?;
    match verb {
        "OK" => Ok(Reply::Ok(rest.to_string())),
        "ERR" => {
            let (code_text, text) = rest
                .split_once(' ')
                .ok_or_else(|| invalid(ParseError::MissingErrorText))?;
            let code = Code::parse(code_text).ok_or_else(|| invalid(ParseError::ErrorCode))?;
            Ok(Reply::Err {
                code,
                text: text.to_string(),
            })
        }
        "ROWS" => {
            let n = uint(rest).map_err(invalid)?;
            let mut rows = Vec::new();
            for _ in 0..n {
                let row = read_line(r, MAX_REPLY_LINE)?.ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
                rows.push(parse_row(&row).map_err(invalid)?);
            }
            Ok(Reply::Rows(rows))
        }
        _ => Err(invalid(ParseError::ReplyVerb)),
    }
}

/// The reply for a failure.
fn error_reply(e: &Error) -> Reply {
    let (code, text) = match e {
        Error::Raft(raft::Error::NotLeader(hint))
        | Error::Server(raft::server::Error::Raft(raft::Error::NotLeader(hint))) => (
            Code::NotLeader,
            hint.map_or("unknown".to_string(), |leader| leader.to_string()),
        ),
        Error::Raft(raft::Error::NotReady) | Error::Server(raft::server::Error::Raft(raft::Error::NotReady)) => {
            (Code::NotReady, e.to_string())
        }
        Error::Raft(raft::Error::Timeout) | Error::Server(raft::server::Error::Raft(raft::Error::Timeout)) => {
            (Code::Timeout, e.to_string())
        }
        Error::Raft(raft::Error::Stopped)
        | Error::Server(raft::server::Error::Raft(raft::Error::Stopped) | raft::server::Error::Failed(_)) => {
            (Code::Stopped, e.to_string())
        }
        Error::Raft(raft::Error::BadConfig(_) | raft::Error::Transfer(_))
        | Error::Server(raft::server::Error::Raft(raft::Error::BadConfig(_) | raft::Error::Transfer(_))) => {
            (Code::Refused, e.to_string())
        }
        Error::Rejected(_) => (Code::Rejected, e.to_string()),
        Error::Db(tsvdb::Error::Parse { .. } | tsvdb::Error::Query(_) | tsvdb::Error::Schema(_)) => {
            (Code::Bad, e.to_string())
        }
        _ => (Code::Internal, e.to_string()),
    };
    Reply::Err { code, text }
}

fn status(db: &ReplicatedDb) -> String {
    let node = db.server().node();
    let list = |ids: Vec<NodeId>| ids.iter().map(NodeId::to_string).collect::<Vec<_>>().join(",");
    let leader = node.leader().map_or("none".to_string(), |l| l.to_string());
    let role = format!("{:?}", node.role()).to_lowercase();
    format!(
        "id={} role={role} term={} leader={leader} voters={} learners={} commit={} applied={} snapshot={} raft={}",
        node.id(),
        node.term(),
        list(node.voters()),
        list(node.learners()),
        node.commit_index(),
        db.stats().applied_index,
        node.snapshot_index(),
        db.local_addr()
    )
}

fn run_query(
    db: &ReplicatedDb,
    consistent: bool,
    query: &Query,
    top: Option<u64>,
    timeout: Duration,
) -> crate::Result<Reply> {
    let query_rows = if consistent {
        db.query_consistent(query, timeout)
    } else {
        db.query(query)
    }?;
    let selected_rows = match top {
        Some(n) => tsvdb::query::top_n(query_rows, usize::try_from(n).unwrap_or(usize::MAX)),
        None => query_rows,
    };
    let result_rows = selected_rows.iter().map(|r| ResultRow {
        series: r.series.to_string(),
        ts: r.ts,
        value: r.value.to_string(),
    });
    Ok(Reply::Rows(result_rows.collect()))
}

fn change_membership(db: &ReplicatedDb, change: Change, id: NodeId) -> crate::Result<String> {
    let node = db.server().node();
    let done = match change {
        Change::AddLearner => node.add_learner(id).map(|()| "added".to_string()),
        Change::RemoveLearner => node.remove_learner(id).map(|()| "removed".to_string()),
        Change::AddVoter => node.add_voter(id).map(|index| index.to_string()),
        Change::RemoveVoter => node.remove_voter(id).map(|index| index.to_string()),
    };
    Ok(done?)
}

fn transfer(db: &ReplicatedDb, id: NodeId, timeout: Duration) -> crate::Result<String> {
    db.server().transfer_leadership(id, timeout)?;
    Ok("transferred".to_string())
}

/// Does what `req` asks on `db`; waits up to `timeout` for a write to be
/// applied, a read barrier to be reached or a leadership transfer to be done. `SHUTDOWN` only answers: stopping
/// is up to the caller ([`ClientServer`] does it).
pub fn execute(db: &ReplicatedDb, req: &Request, timeout: Duration) -> Reply {
    let done = match req {
        Request::Ping => Ok(Reply::Ok("PONG".to_string())),
        Request::Status => Ok(Reply::Ok(status(db))),
        Request::Shutdown => Ok(Reply::Ok("stopping".to_string())),
        Request::Write(text) => db.write_lines(text, timeout).map(|n| Reply::Ok(n.to_string())),
        Request::Query { consistent, query, top } => run_query(db, *consistent, query, *top, timeout),
        Request::Peer(id, addr) => db.set_peer(*id, *addr).map(|()| Reply::Ok("ok".to_string())),
        Request::Member(change, id) => change_membership(db, *change, *id).map(Reply::Ok),
        Request::Transfer(id) => transfer(db, *id, timeout).map(Reply::Ok),
        Request::Retain { measurement, keep } => db
            .retain(measurement.as_deref(), *keep, timeout)
            .map(|cutoff| Reply::Ok(cutoff.map_or("nothing".to_string(), |ns| ns.to_string()))),
    };
    done.unwrap_or_else(|e| error_reply(&e))
}

/// What the listener, the connections and the owner of a [`ClientServer`]
/// share.
struct Shared {
    stop: AtomicBool,
    next_conn: AtomicU64,
    conns: Mutex<BTreeMap<u64, TcpStream>>,
    /// Set by `SHUTDOWN`, [`ClientServer::stop`], or an unexpected worker failure.
    down: Mutex<bool>,
    down_changed: Condvar,
}

impl Shared {
    fn signal(&self) {
        *self.down.lock() = true;
        self.down_changed.notify_all();
    }
}

/// Answers the client protocol for a [`ReplicatedDb`]: a thread listens, and
/// each connection has a thread of its own.
pub struct ClientServer {
    addr: SocketAddr,
    shared: Arc<Shared>,
    acceptor: Mutex<Option<JoinHandle<io::Result<()>>>>,
    handlers: Arc<Mutex<Vec<JoinHandle<io::Result<()>>>>>,
}

impl ClientServer {
    /// Listens on `listen` (port 0 lets the system pick one: see
    /// [`ClientServer::local_addr`]). A write or a consistent read waits up
    /// to `timeout` for the node. Listener setup and thread creation failures
    /// are returned to the caller.
    pub fn start(db: Arc<ReplicatedDb>, listen: SocketAddr, timeout: Duration) -> io::Result<ClientServer> {
        ClientServer::start_with(db, listen, timeout, None)
    }

    /// [`ClientServer::start`], and with a `secret` a client has to prove it
    /// knows it first, within `timeout`: see the module docs.
    pub fn start_with(
        db: Arc<ReplicatedDb>,
        listen: SocketAddr,
        timeout: Duration,
        secret: Option<Secret>,
    ) -> io::Result<ClientServer> {
        Self::start_with_faults(db, listen, timeout, secret, SocketFaults::default())
    }

    fn start_with_faults(
        db: Arc<ReplicatedDb>,
        listen: SocketAddr,
        timeout: Duration,
        secret: Option<Secret>,
        faults: SocketFaults,
    ) -> io::Result<ClientServer> {
        let (listener, addr) = bind_listener(listen, &faults)?;
        let shared = Arc::new(Shared {
            stop: AtomicBool::new(false),
            next_conn: AtomicU64::new(0),
            conns: Mutex::new(BTreeMap::new()),
            down: Mutex::new(false),
            down_changed: Condvar::new(),
        });
        let handlers = Arc::new(Mutex::new(Vec::new()));
        let accept_shared = shared.clone();
        let accept_handlers = handlers.clone();
        let acceptor = faults.clone().run("acceptor.spawn", move || {
            thread::Builder::new().spawn(move || {
                let result = accept_loop(
                    &listener,
                    &db,
                    &accept_shared,
                    &accept_handlers,
                    timeout,
                    secret,
                    faults,
                );
                accept_shared.signal();
                result
            })
        })?;
        Ok(ClientServer {
            addr,
            shared,
            acceptor: Mutex::new(Some(acceptor)),
            handlers,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Blocks until a client sent `SHUTDOWN`, [`ClientServer::stop`] ran, or
    /// accepting or serving connections failed unexpectedly. Call `stop` to
    /// receive any failure.
    pub fn wait_shutdown(&self) {
        let mut down_guard = self.shared.down.lock();
        self.shared
            .down_changed
            .wait_while(&mut down_guard, |is_down| !*is_down);
    }

    /// Stops listening, closes every connection and waits for the threads.
    /// Returns unexpected background I/O/setup failures and cleanup failures after
    /// attempting all cleanup. A failure is reported only once.
    /// Idempotent; also done on drop, which can only log failures. It does not
    /// stop the node.
    pub fn stop(&self) -> io::Result<()> {
        self.shared.stop.store(true, Ordering::SeqCst);
        let mut result = Ok(());
        // The acceptor first: after it, no connection is registered anymore.
        if let Some(acceptor) = self.acceptor.lock().take() {
            record_error(&mut result, join_worker(acceptor).and_then(|accepted| accepted));
        }
        let connections = std::mem::take(&mut *self.shared.conns.lock());
        for conn in connections.into_values() {
            record_error(&mut result, ignore_disconnected(conn.shutdown(Shutdown::Both)));
        }
        let handlers: Vec<JoinHandle<io::Result<()>>> = self.handlers.lock().drain(..).collect();
        for handler in handlers {
            record_error(&mut result, join_worker(handler).and_then(|served| served));
        }
        self.shared.signal();
        result
    }
}

impl Drop for ClientServer {
    fn drop(&mut self) {
        if let Err(error) = self.stop() {
            // Drop cannot return the error; even stderr may be unavailable.
            let _ = writeln!(io::stderr(), "client server shutdown failed: {error}");
        }
    }
}

fn reap_finished_handlers(handlers: &mut Vec<JoinHandle<io::Result<()>>>) -> io::Result<()> {
    #[cfg(coverage)]
    if let Some(error) = coverage_fault("client.reap-handler-error") {
        handlers.push(thread::spawn(move || Err(error)));
        let injected_index = handlers.len() - 1;
        while !handlers[injected_index].is_finished() {
            thread::yield_now();
        }
    }
    let mut index = 0;
    while index < handlers.len() {
        if handlers[index].is_finished() {
            match join_worker(handlers.swap_remove(index)) {
                Ok(Ok(())) => {}
                Ok(Err(error)) | Err(error) => return Err(error),
            }
        } else {
            index += 1;
        }
    }
    Ok(())
}

fn signal_on_connection_error(shared: &Shared, result: &io::Result<()>) {
    if result.is_err() {
        shared.signal();
    }
}

fn ignore_disconnected(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(error) if error.kind() == io::ErrorKind::NotConnected => Ok(()),
        outcome => outcome,
    }
}

fn record_error(result: &mut io::Result<()>, next: io::Result<()>) {
    if let Err(error) = next {
        *result = Err(match std::mem::replace(result, Ok(())) {
            Ok(()) => error,
            Err(previous) => io::Error::new(previous.kind(), RuntimeError::Multiple { previous, next: error }),
        });
    }
}

fn join_worker<T>(worker: JoinHandle<T>) -> io::Result<T> {
    worker.join().map_err(|payload| {
        io::Error::other(RuntimeError::WorkerPanic {
            message: panic_message(&*payload).to_owned(),
        })
    })
}

// Not generic: a generic body would be instantiated per worker type, and a
// payload kind that only one instantiation sees would leave regions uncovered.
fn panic_message(payload: &(dyn std::any::Any + Send)) -> &str {
    payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .unwrap_or("non-string panic payload")
}

/// Accepts connections until told to stop, a thread for each.
fn accept_loop(
    listener: &TcpListener,
    db: &Arc<ReplicatedDb>,
    shared: &Arc<Shared>,
    handlers: &Mutex<Vec<JoinHandle<io::Result<()>>>>,
    timeout: Duration,
    secret: Option<Secret>,
    faults: SocketFaults,
) -> io::Result<()> {
    while !shared.stop.load(Ordering::SeqCst) {
        let accepted = faults.run("listener.accept", || listener.accept());
        match accepted {
            Ok((stream, _)) => {
                // Not inheriting the listener's mode is not guaranteed.
                let copy = configure_accepted_stream(&stream, &faults)?;
                let mut active_handlers = handlers.lock();
                reap_finished_handlers(&mut active_handlers)?;
                let id = shared.next_conn.fetch_add(1, Ordering::Relaxed);
                shared.conns.lock().insert(id, copy);
                let connection_db = db.clone();
                let connection_shared = shared.clone();
                let connection_secret = secret.clone();
                let spawned = faults.run("handler.spawn", move || {
                    thread::Builder::new().spawn(move || {
                        let result = serve_connection(
                            stream,
                            &connection_db,
                            &connection_shared,
                            timeout,
                            connection_secret.as_ref(),
                        );
                        connection_shared.conns.lock().remove(&id);
                        signal_on_connection_error(&connection_shared, &result);
                        result
                    })
                });
                match spawned {
                    Ok(handler) => active_handlers.push(handler),
                    Err(error) => {
                        shared.conns.lock().remove(&id);
                        return Err(error);
                    }
                }
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(5)),
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Answers the requests of one connection until it ends, a request is
/// malformed, or one asks the node to stop. With a secret, a client that
/// cannot prove it knows it is dropped without a reply.
fn serve_connection(
    stream: TcpStream,
    db: &ReplicatedDb,
    shared: &Shared,
    timeout: Duration,
    secret: Option<&Secret>,
) -> io::Result<()> {
    let authenticated = match secret {
        None => AuthStream::plain(stream),
        // (a timeout of zero would mean no timeout at all)
        Some(auth_secret) => {
            match AuthStream::accept(stream, auth_secret, PURPOSE, timeout.max(Duration::from_millis(1))) {
                Ok(accepted) => accepted,
                Err(error) if authentication_rejected(&error) => return Ok(()),
                Err(error) => return connection_result(Err(error)),
            }
        }
    };
    let mut conn = BufReader::new(authenticated);
    loop {
        let req = match read_request(&mut conn) {
            Ok(Some(req)) => req,
            Ok(None) => return Ok(()),
            Err(error) => {
                if error.get_ref().is_some_and(|cause| cause.is::<ParseError>()) {
                    let bad = Reply::Err {
                        code: Code::Bad,
                        text: error.to_string(),
                    };
                    return connection_result(conn.get_mut().write_all(&bad.encode()));
                }
                if secret.is_some() && authentication_rejected(&error) {
                    return Ok(());
                }
                return connection_result(Err(error));
            }
        };
        let sent = conn.get_mut().write_all(&execute(db, &req, timeout).encode());
        // The reply is on its way before the owner is told to stop.
        let stop = req == Request::Shutdown;
        if stop {
            shared.signal();
        }
        if stop || sent.is_err() {
            return connection_result(sent);
        }
    }
}

/// The authentication layer uses these kinds for a bad proof or record.
fn authentication_rejected(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::PermissionDenied | io::ErrorKind::InvalidData
    )
}

/// Disconnects and timeouts only end that connection. Local failures (for
/// example resource exhaustion) must reach the owner.
fn connection_result(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::UnexpectedEof
                    | io::ErrorKind::NotConnected
                    | io::ErrorKind::TimedOut
                    | io::ErrorKind::WouldBlock
            ) =>
        {
            Ok(())
        }
        outcome => outcome,
    }
}

/// A connection to one node.
pub struct Client {
    stream: BufReader<AuthStream>,
}

impl Client {
    /// Connects, waiting up to `timeout`; the same time limits every wait for
    /// a reply later. Socket option and timeout setup failures are returned.
    pub fn connect(addr: SocketAddr, timeout: Duration) -> io::Result<Client> {
        Client::connect_with(addr, timeout, None)
    }

    /// [`Client::connect`], and with a `secret` the handshake that proves
    /// both ends know it, which also has to finish within `timeout`. The
    /// server must have the same secret.
    pub fn connect_with(addr: SocketAddr, timeout: Duration, secret: Option<&Secret>) -> io::Result<Client> {
        Self::connect_with_faults(addr, timeout, secret, SocketFaults::default())
    }

    fn connect_with_faults(
        addr: SocketAddr,
        timeout: Duration,
        secret: Option<&Secret>,
        faults: SocketFaults,
    ) -> io::Result<Client> {
        let stream = TcpStream::connect_timeout(&addr, timeout)?;
        configure_client_stream(&stream, timeout, &faults)?;
        let authenticated = match secret {
            None => AuthStream::plain(stream),
            Some(auth_secret) => AuthStream::connect(stream, auth_secret, PURPOSE)?,
        };
        Ok(Client {
            stream: BufReader::new(authenticated),
        })
    }

    /// Sends `req` and waits for the reply. An error means the outcome is
    /// not known: a write may have been applied.
    pub fn call(&mut self, req: &Request) -> io::Result<Reply> {
        let sent = self.stream.get_mut().write_all(&req.encode());
        sent.and_then(|()| read_reply(&mut self.stream))
    }
}

/// Finds the leader of a cluster among the nodes it knows; see the module
/// docs for what it retries.
pub struct ClusterClient {
    nodes: Vec<SocketAddr>,
    timeout: Duration,
    patience: Duration,
    /// Where the next call starts: the node that answered the last one.
    first: usize,
    secret: Option<Secret>,
}

impl ClusterClient {
    /// `nodes` are client addresses (see [`ClientServer`]). `timeout` limits
    /// one connection attempt and one wait for a reply; `patience` is how
    /// long [`ClusterClient::call`] keeps looking for a leader.
    pub fn new(nodes: Vec<SocketAddr>, timeout: Duration, patience: Duration) -> Self {
        ClusterClient {
            nodes,
            timeout,
            patience,
            first: 0,
            secret: None,
        }
    }

    /// Authenticates to the nodes from now on, which must have the same
    /// secret; `None` goes back to none.
    pub fn set_secret(&mut self, secret: Option<Secret>) {
        self.secret = secret;
    }

    /// Sends `req` to the nodes in turn until one that is the leader (or,
    /// for a request that does not need it, any node) answers. After the
    /// patience is used up, the last answer is returned: `ERR notleader`
    /// if the nodes were up but there was no leader, or the error of the
    /// last attempt to connect. Returns `InvalidInput` if `patience` cannot
    /// be represented as a deadline on this platform.
    pub fn call(&mut self, req: &Request) -> io::Result<Reply> {
        let deadline = Instant::now()
            .checked_add(self.patience)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, RuntimeError::DeadlineOverflow))?;
        let mut last = Err(io::Error::from(io::ErrorKind::NotConnected));
        loop {
            for k in 0..self.nodes.len() {
                let i = (self.first + k) % self.nodes.len();
                let mut client = match Client::connect_with(self.nodes[i], self.timeout, self.secret.as_ref()) {
                    Ok(client) => client,
                    Err(e) => {
                        last = Err(e);
                        continue;
                    }
                };
                match client.call(req) {
                    r @ Ok(Reply::Err {
                        code: Code::NotLeader | Code::NotReady,
                        ..
                    }) => last = r,
                    answer => {
                        self.first = i;
                        return answer;
                    }
                }
            }
            if Instant::now() >= deadline {
                return last;
            }
            thread::sleep(RETRY_PAUSE);
        }
    }

    /// Sends `req` to every node, whatever it answers.
    pub fn each(&self, req: &Request) -> Vec<(SocketAddr, io::Result<Reply>)> {
        let ask = |addr| {
            Client::connect_with(addr, self.timeout, self.secret.as_ref()).and_then(|mut client| client.call(req))
        };
        self.nodes.iter().map(|&addr| (addr, ask(addr))).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::{
        bind_listener, configure_accepted_stream, ignore_disconnected, injected_fault, join_worker, read_reply,
        read_request, reap_finished_handlers, record_error, signal_on_connection_error, Shared, SocketFaults,
    };
    use std::io::{self, BufRead, BufReader, Cursor, Read};
    use std::net::TcpListener;
    use std::sync::atomic::AtomicBool;
    use std::thread;
    use std::time::Duration;

    struct FailingRead;

    impl Read for FailingRead {
        fn read(&mut self, _buffer: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other("injected read failure"))
        }
    }

    fn failing_input(prefix: &'static [u8]) -> impl BufRead {
        BufReader::new(Cursor::new(prefix).chain(FailingRead))
    }

    /// Not a literal, so that the panic below happens at run time.
    fn worker_failure() -> Result<(), &'static str> {
        Err("worker failed")
    }

    #[test]
    fn injected_fault_is_claimed_once_by_the_named_operation() {
        let claimed = AtomicBool::new(false);
        assert!(injected_fault(None, "listener.accept", &claimed).is_none());
        let other = std::ffi::OsStr::new("listener.local_addr");
        assert!(injected_fault(Some(other), "listener.accept", &claimed).is_none());
        let accept = std::ffi::OsStr::new("listener.accept");
        let injected = injected_fault(Some(accept), "listener.accept", &claimed);
        assert_eq!(injected.map(|e| e.kind()), Some(io::ErrorKind::Interrupted));
        assert!(injected_fault(Some(accept), "listener.accept", &claimed).is_none());

        let claimed = AtomicBool::new(false);
        let setup = std::ffi::OsStr::new("accepted.set_nodelay");
        let injected = injected_fault(Some(setup), "accepted.set_nodelay", &claimed);
        assert_eq!(injected.map(|e| e.kind()), Some(io::ErrorKind::Other));
    }

    #[test]
    fn protocol_readers_preserve_input_errors() {
        for prefix in [&b""[..], &b"WRITE 1\n"[..]] {
            let error = read_request(&mut failing_input(prefix)).expect_err("request input failure propagates");
            assert_eq!(error.kind(), io::ErrorKind::Other);
        }
        for prefix in [&b""[..], &b"ROWS 1\n"[..]] {
            let error = read_reply(&mut failing_input(prefix)).expect_err("reply input failure propagates");
            assert_eq!(error.kind(), io::ErrorKind::Other);
        }
    }

    #[test]
    fn protocol_readers_handle_clean_eof() {
        let mut request_input = &b""[..];
        assert_eq!(read_request(&mut request_input).expect("request EOF is clean"), None);

        let mut reply_input = &b""[..];
        let error = read_reply(&mut reply_input).expect_err("reply EOF is unexpected");
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn malformed_headers_and_truncated_rows_are_reported() {
        let error = read_request(&mut &b"WRITE x\n"[..]).expect_err("a non-numeric length is invalid");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);

        let error = read_reply(&mut &b"ROWS x\n"[..]).expect_err("a non-numeric row count is invalid");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);

        let error = read_reply(&mut &b"ROWS 1\n"[..]).expect_err("a missing row is unexpected EOF");
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn client_connect_configures_a_connected_socket() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener binds");
        let address = listener.local_addr().expect("listener has an address");
        let acceptor = thread::spawn(move || listener.accept().expect("client connects"));

        let client = super::Client::connect(address, Duration::from_secs(1)).expect("client options are set");

        acceptor.join().expect("acceptor thread does not panic");
        drop(client);
    }

    #[test]
    fn client_connect_to_a_closed_port_is_refused() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener binds");
        let address = listener.local_addr().expect("listener has an address");
        drop(listener);

        let error = super::Client::connect(address, Duration::from_secs(1))
            .err()
            .expect("nothing listens there");
        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
    }

    #[test]
    fn listener_setup_propagates_each_socket_setup_failure() {
        let address = "127.0.0.1:0".parse().expect("listen address parses");
        let (_, bound_address) = bind_listener(address, &SocketFaults::default())
            .expect("listener setup succeeds when no failure is injected");
        assert_ne!(bound_address.port(), 0);

        for operation in ["listener.bind", "listener.set_nonblocking", "listener.local_addr"] {
            let faults = SocketFaults::default();
            faults.fail_next(operation, io::ErrorKind::Other);
            let error = bind_listener(address, &faults).expect_err("injected listener setup failure propagates");
            assert_eq!(error.kind(), io::ErrorKind::Other);
        }
    }

    #[test]
    fn accepted_socket_setup_propagates_each_socket_option_failure() {
        for operation in ["accepted.set_nonblocking", "accepted.set_nodelay", "accepted.try_clone"] {
            let listener = TcpListener::bind("127.0.0.1:0").expect("listener binds");
            let peer = std::net::TcpStream::connect(listener.local_addr().expect("listener address is available"))
                .expect("peer connects");
            let (stream, _) = listener.accept().expect("listener accepts");
            let faults = SocketFaults::default();
            faults.fail_next(operation, io::ErrorKind::Other);
            let error = configure_accepted_stream(&stream, &faults).expect_err("socket setup failure propagates");
            assert_eq!(error.kind(), io::ErrorKind::Other);
            drop(peer);
        }
    }

    #[test]
    fn client_socket_setup_propagates_each_socket_option_failure() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener binds");
        let address = listener.local_addr().expect("listener address is available");
        for operation in [
            "client.set_nodelay",
            "client.set_read_timeout",
            "client.set_write_timeout",
        ] {
            let faults = SocketFaults::default();
            faults.fail_next(operation, io::ErrorKind::Other);
            let result = super::Client::connect_with_faults(address, Duration::from_secs(1), None, faults);
            assert!(matches!(result, Err(error) if error.kind() == io::ErrorKind::Other));
            let _peer = listener.accept().expect("listener accepts the connected client");
        }
    }

    fn open_database(name: &str) -> (std::path::PathBuf, std::sync::Arc<crate::ReplicatedDb>) {
        let dir = std::env::temp_dir().join(format!("lumen-client-{name}-{}", std::process::id()));
        let mut options = crate::ClusterOptions::default();
        options.db.kv.background = false;
        let db = crate::ReplicatedDb::open(
            &dir,
            1,
            "127.0.0.1:0".parse().expect("listener address parses"),
            &[1],
            &[],
            options,
        )
        .expect("database opens for the accept loop");
        (dir, std::sync::Arc::new(db))
    }

    fn close_database(dir: std::path::PathBuf, db: std::sync::Arc<crate::ReplicatedDb>) {
        db.shutdown().expect("database shuts down");
        drop(db);
        std::fs::remove_dir_all(dir).expect("test database directory is removed");
    }

    fn new_shared() -> std::sync::Arc<Shared> {
        std::sync::Arc::new(Shared {
            stop: std::sync::atomic::AtomicBool::new(false),
            next_conn: std::sync::atomic::AtomicU64::new(0),
            conns: super::Mutex::new(super::BTreeMap::new()),
            down: super::Mutex::new(false),
            down_changed: super::Condvar::new(),
        })
    }

    #[test]
    fn accept_loop_propagates_an_error_from_a_reaped_handler() {
        let (dir, db) = open_database("accept-reap");
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener binds");
        listener.set_nonblocking(true).expect("listener becomes nonblocking");
        let _client = std::net::TcpStream::connect(listener.local_addr().expect("listener has an address"))
            .expect("client connects before the accept loop runs");
        let worker = thread::spawn(|| Err(io::Error::other("handler failed")));
        while !worker.is_finished() {
            thread::yield_now();
        }
        let handlers = super::Mutex::new(vec![worker]);
        let shared = new_shared();

        let faults = SocketFaults::default();
        faults.fail_next("listener.accept", io::ErrorKind::Interrupted);
        let error = super::accept_loop(&listener, &db, &shared, &handlers, Duration::from_secs(1), None, faults)
            .expect_err("a reaped handler error stops accepting");

        assert_eq!(error.to_string(), "handler failed");
        close_database(dir, db);
    }

    #[test]
    fn accept_loop_propagates_a_handler_thread_that_cannot_start() {
        let (dir, db) = open_database("accept-spawn");
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener binds");
        listener.set_nonblocking(true).expect("listener becomes nonblocking");
        let _client = std::net::TcpStream::connect(listener.local_addr().expect("listener has an address"))
            .expect("client connects before the accept loop runs");
        let handlers = super::Mutex::new(Vec::new());
        let shared = new_shared();

        let faults = SocketFaults::default();
        faults.fail_next("handler.spawn", io::ErrorKind::Other);
        let error = super::accept_loop(&listener, &db, &shared, &handlers, Duration::from_secs(1), None, faults)
            .expect_err("a handler thread that cannot start stops accepting");

        assert_eq!(error.kind(), io::ErrorKind::Other);
        assert!(shared.conns.lock().is_empty(), "the refused connection is not kept");
        assert!(handlers.lock().is_empty());
        close_database(dir, db);
    }

    #[test]
    fn server_start_reports_an_acceptor_thread_that_cannot_start() {
        let (dir, db) = open_database("acceptor-spawn");
        let faults = SocketFaults::default();
        faults.fail_next("acceptor.spawn", io::ErrorKind::Other);
        let result = super::ClientServer::start_with_faults(
            db.clone(),
            "127.0.0.1:0".parse().expect("listen address parses"),
            Duration::from_secs(1),
            None,
            faults,
        );
        assert!(matches!(result, Err(error) if error.kind() == io::ErrorKind::Other));
        close_database(dir, db);
    }

    #[test]
    fn server_start_reports_a_listener_that_cannot_bind() {
        let (dir, db) = open_database("listener-bind");
        let faults = SocketFaults::default();
        faults.fail_next("listener.bind", io::ErrorKind::AddrInUse);
        let result = super::ClientServer::start_with_faults(
            db.clone(),
            "127.0.0.1:0".parse().expect("listen address parses"),
            Duration::from_secs(1),
            None,
            faults,
        );
        assert!(matches!(result, Err(error) if error.kind() == io::ErrorKind::AddrInUse));
        close_database(dir, db);
    }

    #[test]
    fn accept_loop_propagates_a_failed_accepted_socket_setup() {
        let (dir, db) = open_database("accept-setup");
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener binds");
        listener.set_nonblocking(true).expect("listener becomes nonblocking");
        let _client = std::net::TcpStream::connect(listener.local_addr().expect("listener has an address"))
            .expect("client connects before the accept loop runs");
        let handlers = super::Mutex::new(Vec::new());
        let shared = new_shared();

        let faults = SocketFaults::default();
        faults.fail_next("accepted.set_nonblocking", io::ErrorKind::Other);
        let error = super::accept_loop(&listener, &db, &shared, &handlers, Duration::from_secs(1), None, faults)
            .expect_err("an accepted socket that cannot be set up stops accepting");

        assert_eq!(error.kind(), io::ErrorKind::Other);
        assert!(shared.conns.lock().is_empty(), "the refused connection is not kept");
        close_database(dir, db);
    }

    #[test]
    fn accept_loop_stops_on_a_fatal_accept_error() {
        let (dir, db) = open_database("accept-fatal");
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener binds");
        listener.set_nonblocking(true).expect("listener becomes nonblocking");
        let handlers = super::Mutex::new(Vec::new());
        let shared = new_shared();

        let faults = SocketFaults::default();
        faults.fail_next("listener.accept", io::ErrorKind::Other);
        let error = super::accept_loop(&listener, &db, &shared, &handlers, Duration::from_secs(1), None, faults)
            .expect_err("a fatal accept error stops accepting");

        assert_eq!(error.kind(), io::ErrorKind::Other);
        close_database(dir, db);
    }

    #[test]
    fn a_started_server_answers_a_client_and_stops_cleanly() {
        let (dir, db) = open_database("serve-ping");
        let server = super::ClientServer::start_with_faults(
            db.clone(),
            "127.0.0.1:0".parse().expect("listen address parses"),
            Duration::from_secs(5),
            None,
            SocketFaults::default(),
        )
        .expect("server starts without injected failures");
        let mut client = super::Client::connect(server.local_addr(), Duration::from_secs(5)).expect("client connects");
        let reply = client.call(&super::Request::Ping).expect("ping is answered");
        assert_eq!(reply, super::Reply::Ok("PONG".to_string()));
        drop(client);
        server.stop().expect("server stops cleanly");
        close_database(dir, db);
    }

    #[test]
    fn reaping_discards_a_successful_finished_handler() {
        let worker = thread::spawn(|| Ok(()));
        while !worker.is_finished() {
            thread::yield_now();
        }
        let mut handlers = vec![worker];

        reap_finished_handlers(&mut handlers).expect("successful handler is reaped");

        assert!(handlers.is_empty());
    }

    #[test]
    fn reaping_propagates_an_error_returned_by_a_finished_handler() {
        let worker = thread::spawn(|| Err(io::Error::other("handler failed")));
        while !worker.is_finished() {
            thread::yield_now();
        }
        let mut handlers = vec![worker];

        let error = reap_finished_handlers(&mut handlers).expect_err("handler error is propagated");

        assert_eq!(error.to_string(), "handler failed");
        assert!(handlers.is_empty());
    }

    #[test]
    fn record_error_keeps_the_first_and_chains_later_errors() {
        let first = io::Error::new(io::ErrorKind::NotFound, "first failure");
        let next = io::Error::new(io::ErrorKind::PermissionDenied, "next failure");
        let mut result = Err(first);

        record_error(&mut result, Err(next));

        let combined = result.expect_err("both failures must be reported");
        assert_eq!(combined.kind(), io::ErrorKind::NotFound);
        assert_eq!(combined.to_string(), "first failure; next failure");
    }

    #[test]
    fn record_error_leaves_success_alone_and_keeps_the_first_failure() {
        let mut result = Ok(());
        record_error(&mut result, Ok(()));
        assert!(result.is_ok(), "two successes are a success");
        record_error(
            &mut result,
            Err(io::Error::new(io::ErrorKind::NotFound, "first failure")),
        );
        let first = result.expect_err("the failure must be kept");
        assert_eq!(first.kind(), io::ErrorKind::NotFound);
        assert_eq!(first.to_string(), "first failure");
    }

    #[test]
    fn a_finished_panicked_handler_is_reported_while_reaping() {
        let worker = thread::spawn(|| {
            worker_failure().expect("test handler deliberately panics");
            Ok::<(), io::Error>(())
        });
        while !worker.is_finished() {
            thread::yield_now();
        }
        let mut handlers = vec![worker];

        let error = reap_finished_handlers(&mut handlers).expect_err("handler panic is reported");

        assert_eq!(
            error.to_string(),
            "client worker panicked: test handler deliberately panics: \"worker failed\""
        );
        assert!(handlers.is_empty());
    }

    #[test]
    fn connection_failure_signals_the_server_owner() {
        let shared = Shared {
            stop: std::sync::atomic::AtomicBool::new(false),
            next_conn: std::sync::atomic::AtomicU64::new(0),
            conns: parking_lot::Mutex::new(std::collections::BTreeMap::new()),
            down: parking_lot::Mutex::new(false),
            down_changed: parking_lot::Condvar::new(),
        };

        signal_on_connection_error(&shared, &Err(io::Error::other("local connection failure")));

        assert!(*shared.down.lock());
    }

    #[test]
    fn shutdown_ignores_an_already_disconnected_connection() {
        assert!(ignore_disconnected(Err(io::Error::from(io::ErrorKind::NotConnected))).is_ok());
        let error = ignore_disconnected(Err(io::Error::other("local shutdown failure")))
            .expect_err("a different shutdown error must propagate");
        assert_eq!(error.kind(), io::ErrorKind::Other);
    }

    #[test]
    fn join_worker_preserves_a_borrowed_panic_message() {
        let worker = thread::spawn(|| -> io::Result<()> { std::panic::panic_any("borrowed message") });
        let error = join_worker(worker).expect_err("worker panic must be returned");
        assert_eq!(error.to_string(), "client worker panicked: borrowed message");
    }

    #[test]
    fn join_worker_names_a_panic_whose_payload_is_not_text() {
        let worker = thread::spawn(|| -> io::Result<()> { std::panic::panic_any(7_u8) });
        let error = join_worker(worker).expect_err("worker panic must be returned");
        assert_eq!(error.to_string(), "client worker panicked: non-string panic payload");
    }

    #[test]
    fn join_worker_turns_an_expect_panic_into_an_io_error() {
        let worker = thread::spawn(|| {
            worker_failure().expect("the test worker deliberately fails");
        });

        let error = join_worker(worker).expect_err("worker panic must be returned");
        assert_eq!(
            error.to_string(),
            "client worker panicked: the test worker deliberately fails: \"worker failed\""
        );
    }

    #[test]
    fn join_io_worker_reports_a_panic() {
        let worker = thread::spawn(|| -> io::Result<()> {
            worker_failure().expect("the test worker deliberately fails");
            Ok(())
        });

        let error = join_worker(worker).expect_err("worker panic must be returned");
        assert_eq!(
            error.to_string(),
            "client worker panicked: the test worker deliberately fails: \"worker failed\""
        );
    }
}
