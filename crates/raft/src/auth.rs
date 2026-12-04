//! Authenticating TCP connections with a pre-shared secret, on `std` only.
//!
//! LumenDB has no TLS: that would take a dependency. This is what can be done
//! without one, and it is not the same thing. **It authenticates and protects
//! integrity; it does not encrypt.** Whoever can read the network sees the
//! data. Run it over a VPN or stunnel where that matters.
//!
//! What a connection gets from it:
//!
//! - **Both ends prove they know the secret** before anything else is
//!   accepted (a challenge-response with HMAC-SHA256), so a stranger cannot
//!   write, read or change the membership, and cannot pose as a node.
//!   Nonces are fresh for each connection, so a recorded handshake is of no
//!   use later.
//! - **Every byte after it is authenticated.** Each direction has a key of its
//!   own, derived from the secret and both nonces. Data travels in records
//!   `len u32le | payload | tag`, with
//!   `tag = HMAC-SHA256(key, sequence u64le | len u32le | payload)`. A record
//!   that was changed, replayed, reordered or reflected, or is missing from
//!   the middle of the stream, fails its check, and the connection ends.
//!   Cutting a connection short cannot be prevented (anyone on the path can
//!   reset a TCP connection): to the layers above it looks like any other
//!   lost connection.
//! - A *purpose* (`"raft"`, `"client"`) is mixed into every proof and key, so
//!   a handshake for one port is of no use on the other.
//!
//! What it does not do:
//!
//! - **Hide anything.** There is no confidentiality.
//! - **Tell the holders of the secret apart.** Every node and every client
//!   that has it is trusted with everything: a node can pose as any other,
//!   and a client can stop nodes and change the membership. A node's `from`
//!   field is as good as the secret.
//! - **Resist guessing offline.** The proofs are keyed with the secret, so
//!   someone who recorded a handshake can test guesses against it. Use a long
//!   random secret (`head -c 32 /dev/urandom | base64 > secret`), not a
//!   password, and keep the file readable by its owner only.
//! - **Stop a stranger from connecting.** A connection that has not
//!   authenticated costs a thread until the handshake times out.
//!
//! A [`Secret`] is at least [`MIN_SECRET`] bytes. Nonces come from std's
//! hasher keys (the operating system's randomness), a counter and the clock,
//! mixed through SHA-256.

use std::collections::hash_map::RandomState;
use std::fmt;
use std::hash::{BuildHasher, Hasher};
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::path::Path;
#[cfg(coverage)]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// The shortest secret accepted, in bytes.
pub const MIN_SECRET: usize = 16;

/// The most data one record carries, in bytes.
pub const MAX_RECORD: usize = 64 * 1024;

/// The size of a SHA-256 digest, an HMAC and a record's tag.
pub const TAG: usize = 32;

const NONCE: usize = 32;

/// FIPS 180-4: the first 32 bits of the fractional parts of the cube roots of
/// the first 64 primes.
const K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5, 0xd807aa98,
    0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786,
    0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8,
    0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13,
    0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819,
    0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a,
    0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
    0xc67178f2,
];

/// The first 32 bits of the fractional parts of the square roots of the first
/// 8 primes.
const H0: [u32; 8] = [
    0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
];

fn compress(state: &mut [u32; 8], block: &[u8; 64]) {
    let mut w = [0u32; 64];
    for (word, bytes) in w.iter_mut().zip(block.as_chunks::<4>().0) {
        *word = u32::from_be_bytes(*bytes);
    }
    for i in 16..64 {
        let (a, b) = (w[i - 15], w[i - 2]);
        let s0 = a.rotate_right(7) ^ a.rotate_right(18) ^ (a >> 3);
        let s1 = b.rotate_right(17) ^ b.rotate_right(19) ^ (b >> 10);
        w[i] = w[i - 16].wrapping_add(s0).wrapping_add(w[i - 7]).wrapping_add(s1);
    }
    let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = *state;
    for (k, wi) in K.iter().zip(w) {
        let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
        let ch = (e & f) ^ (!e & g);
        let t1 = h.wrapping_add(s1).wrapping_add(ch).wrapping_add(*k).wrapping_add(wi);
        let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
        let maj = (a & b) ^ (a & c) ^ (b & c);
        let t2 = s0.wrapping_add(maj);
        (h, g, f, e) = (g, f, e, d.wrapping_add(t1));
        (d, c, b, a) = (c, b, a, t1.wrapping_add(t2));
    }
    for (s, v) in state.iter_mut().zip([a, b, c, d, e, f, g, h]) {
        *s = s.wrapping_add(v);
    }
}

/// An incremental SHA-256.
struct Sha256 {
    state: [u32; 8],
    block: [u8; 64],
    /// Bytes in `block`, always below 64 between calls.
    filled: usize,
    /// Bytes hashed so far.
    total: u64,
}

impl Sha256 {
    fn new() -> Sha256 {
        Sha256 {
            state: H0,
            block: [0; 64],
            filled: 0,
            total: 0,
        }
    }

    fn update(&mut self, mut data: &[u8]) {
        self.total = self.total.wrapping_add(data.len() as u64);
        if self.filled > 0 {
            let take = (64 - self.filled).min(data.len());
            self.block[self.filled..self.filled + take].copy_from_slice(&data[..take]);
            self.filled += take;
            data = &data[take..];
            if self.filled < 64 {
                return;
            }
            compress(&mut self.state, &self.block);
            self.filled = 0;
        }
        let (blocks, rest) = data.as_chunks::<64>();
        for block in blocks {
            compress(&mut self.state, block);
        }
        self.block[..rest.len()].copy_from_slice(rest);
        self.filled = rest.len();
    }

    fn finish(mut self) -> [u8; 32] {
        let bits = self.total.wrapping_mul(8);
        // A 1 bit, zeros up to 8 bytes short of a block, then the length.
        let mut pad = [0u8; 64];
        pad[0] = 0x80;
        let zeros = (119 - self.filled) % 64;
        self.update(&pad[..1 + zeros]);
        self.update(&bits.to_be_bytes());
        let mut out = [0u8; 32];
        for (bytes, word) in out.as_chunks_mut::<4>().0.iter_mut().zip(self.state) {
            *bytes = word.to_be_bytes();
        }
        out
    }
}

/// The SHA-256 digest of `data` (FIPS 180-4).
pub fn sha256(data: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(data);
    hash.finish()
}

/// HMAC-SHA256 (RFC 2104) of the concatenation of `parts`, so that nothing
/// has to be copied together first.
pub fn hmac_sha256(key: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut block = [0u8; 64];
    match key.len() > 64 {
        true => block[..32].copy_from_slice(&sha256(key)),
        false => block[..key.len()].copy_from_slice(key),
    }
    let mut inner = Sha256::new();
    inner.update(&block.map(|b| b ^ 0x36));
    for part in parts {
        inner.update(part);
    }
    let mut outer = Sha256::new();
    outer.update(&block.map(|b| b ^ 0x5c));
    outer.update(&inner.finish());
    outer.finish()
}

/// Whether `a` and `b` are equal, in a time that does not depend on where
/// they differ.
fn same(a: &[u8; TAG], b: &[u8; TAG]) -> bool {
    a.iter().zip(b).fold(0u8, |diff, (x, y)| diff | (x ^ y)) == 0
}

/// A pre-shared secret. Its `Debug` output does not show it.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(Vec<u8>);

#[derive(Debug, thiserror::Error)]
#[error("{}: {source}", path.display())]
struct SecretFileError {
    path: std::path::PathBuf,
    #[source]
    source: io::Error,
}

#[derive(Debug, thiserror::Error)]
#[error("authentication failed ({source}): do both sides use the same secret?")]
struct HandshakeError {
    #[source]
    source: io::Error,
}

impl Secret {
    /// `bytes` as a secret; at least [`MIN_SECRET`] of them.
    pub fn new(bytes: &[u8]) -> io::Result<Secret> {
        match bytes.len() >= MIN_SECRET {
            true => Ok(Secret(bytes.to_vec())),
            false => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "a secret takes at least {MIN_SECRET} bytes, this one has {}",
                    bytes.len()
                ),
            )),
        }
    }

    /// The contents of a file, without the newline an editor or `echo` puts
    /// at its end.
    pub fn from_file(path: &Path) -> io::Result<Secret> {
        let named = |source: io::Error| {
            io::Error::new(
                source.kind(),
                SecretFileError {
                    path: path.to_owned(),
                    source,
                },
            )
        };
        let mut bytes = std::fs::read(path).map_err(named)?;
        while bytes.ends_with(b"\n") | bytes.ends_with(b"\r") {
            bytes.pop();
        }
        Secret::new(&bytes).map_err(named)
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(..)")
    }
}

/// 32 bytes that nobody can predict.
fn nonce() -> [u8; NONCE] {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut seed = [0u8; 32];
    // Each `RandomState` is keyed from the operating system's randomness.
    for bytes in seed.as_chunks_mut::<8>().0 {
        *bytes = RandomState::new().build_hasher().finish().to_le_bytes();
    }
    let count = COUNTER.fetch_add(1, Ordering::Relaxed);
    hmac_sha256(b"lumendb nonce", &[&seed, &count.to_le_bytes()])
}

/// What one side proves, or what one direction is keyed with: the secret,
/// the purpose, a label that says which, and both nonces.
fn derive(secret: &Secret, purpose: &str, label: &str, nonce_s: &[u8; NONCE], nonce_c: &[u8; NONCE]) -> [u8; TAG] {
    let purpose_len = (purpose.len() as u32).to_le_bytes();
    let parts: [&[u8]; 7] = [
        b"lumendb auth v1\0",
        &purpose_len,
        purpose.as_bytes(),
        label.as_bytes(),
        b"\0",
        nonce_s,
        nonce_c,
    ];
    hmac_sha256(&secret.0, &parts)
}

fn denied() -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, "the other side's proof is wrong")
}

fn handshake_failed(source: io::Error) -> io::Error {
    io::Error::new(source.kind(), HandshakeError { source })
}

/// The keys and counters of one connection.
struct Session {
    send_key: [u8; TAG],
    recv_key: [u8; TAG],
    send_seq: u64,
    recv_seq: u64,
}

impl Session {
    fn new(secret: &Secret, purpose: &str, nonce_s: &[u8; NONCE], nonce_c: &[u8; NONCE], server: bool) -> Session {
        let key = |label| derive(secret, purpose, label, nonce_s, nonce_c);
        let (to_server, to_client) = (key("client-to-server key"), key("server-to-client key"));
        let (send_key, recv_key) = match server {
            true => (to_client, to_server),
            false => (to_server, to_client),
        };
        Session {
            send_key,
            recv_key,
            send_seq: 0,
            recv_seq: 0,
        }
    }
}

/// The connecting side. The server speaks first: its nonce, then the client
/// sends its own with a proof, and the server answers with a proof.
fn client_handshake(
    r: &mut dyn Read,
    w: &mut dyn Write,
    secret: &Secret,
    purpose: &str,
    nonce_c: [u8; NONCE],
) -> io::Result<Session> {
    let mut nonce_s = [0u8; NONCE];
    r.read_exact(&mut nonce_s)?;
    let mut hello = [0u8; NONCE + TAG];
    hello[..NONCE].copy_from_slice(&nonce_c);
    hello[NONCE..].copy_from_slice(&derive(secret, purpose, "client proof", &nonce_s, &nonce_c));
    w.write_all(&hello)?;
    let mut theirs = [0u8; TAG];
    r.read_exact(&mut theirs)?;
    if !same(&theirs, &derive(secret, purpose, "server proof", &nonce_s, &nonce_c)) {
        return Err(denied());
    }
    Ok(Session::new(secret, purpose, &nonce_s, &nonce_c, false))
}

#[cfg(coverage)]
fn coverage_fault(operation: &'static str) -> Option<io::Error> {
    static CLAIMED: AtomicBool = AtomicBool::new(false);
    let requested = std::env::var_os("LUMEN_RAFT_AUTH_COVERAGE_FAULT")?;
    if requested != std::ffi::OsStr::new(operation) {
        return None;
    }
    if CLAIMED.swap(true, Ordering::SeqCst) {
        return None;
    }
    Some(io::Error::new(
        io::ErrorKind::BrokenPipe,
        "coverage-injected proof write failure",
    ))
}

#[cfg(coverage)]
struct CoverageWrite<'a>(&'a mut dyn Write);

#[cfg(coverage)]
impl Write for CoverageWrite<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if let Some(error) = coverage_fault("auth.server-final-proof-write") {
            return Err(error);
        }
        self.0.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

/// The accepting side of [`client_handshake`].
fn server_handshake(
    r: &mut dyn Read,
    w: &mut dyn Write,
    secret: &Secret,
    purpose: &str,
    nonce_s: [u8; NONCE],
) -> io::Result<Session> {
    w.write_all(&nonce_s)?;
    let (mut nonce_c, mut theirs) = ([0u8; NONCE], [0u8; TAG]);
    r.read_exact(&mut nonce_c)?;
    r.read_exact(&mut theirs)?;
    if !same(&theirs, &derive(secret, purpose, "client proof", &nonce_s, &nonce_c)) {
        return Err(denied());
    }
    let proof = derive(secret, purpose, "server proof", &nonce_s, &nonce_c);
    #[cfg(coverage)]
    {
        let mut writer = CoverageWrite(w);
        writer.write_all(&proof)?;
    }
    #[cfg(not(coverage))]
    w.write_all(&proof)?;
    Ok(Session::new(secret, purpose, &nonce_s, &nonce_c, true))
}

/// The tag of the record that has the number `seq`.
fn record_tag(key: &[u8; TAG], seq: u64, payload: &[u8]) -> [u8; TAG] {
    let len = (payload.len() as u32).to_le_bytes();
    hmac_sha256(key, &[&seq.to_le_bytes(), &len, payload])
}

/// `len u32le | payload | tag`.
fn seal(key: &[u8; TAG], seq: u64, payload: &[u8]) -> Vec<u8> {
    let mut record = Vec::with_capacity(4 + payload.len() + TAG);
    record.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    record.extend_from_slice(payload);
    record.extend_from_slice(&record_tag(key, seq, payload));
    record
}

fn invalid(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

/// Reads and checks the next record into `out`. `Ok(false)`: the stream ended
/// between records. Anything wrong is an error, and ends the stream's use:
/// `InvalidData` for a record that is too large or fails its check,
/// `UnexpectedEof` for one that is cut short.
fn read_record(inner: &mut dyn Duplex, session: &mut Session, out: &mut Vec<u8>) -> io::Result<bool> {
    let mut head = [0u8; 4];
    if inner.read(&mut head[..1])? == 0 {
        return Ok(false);
    }
    inner.read_exact(&mut head[1..])?;
    let len = u32::from_le_bytes(head) as usize;
    if len > MAX_RECORD {
        return Err(invalid("authenticated record too large"));
    }
    out.clear();
    out.resize(len, 0);
    inner.read_exact(out)?;
    let mut tag = [0u8; TAG];
    inner.read_exact(&mut tag)?;
    if !same(&tag, &record_tag(&session.recv_key, session.recv_seq, out)) {
        return Err(invalid("authenticated record fails its check"));
    }
    session.recv_seq += 1;
    Ok(true)
}

/// What an [`AuthStream`] runs over: a `TcpStream`, or a stand-in in tests.
trait Duplex: Read + Write + Send {}

impl<T: Read + Write + Send> Duplex for T {}

/// A connection, authenticated or not (see the module docs). Not
/// authenticated, it passes bytes through; authenticated, it turns each write
/// into records and hands out only data from records that passed their check.
///
/// After any error, drop it: a record cut in two or a stream that is out of
/// step cannot be taken up again.
pub struct AuthStream {
    inner: Box<dyn Duplex>,
    session: Option<Session>,
    /// The record being read, and how much of it was handed out.
    pending: Vec<u8>,
    used: usize,
}

impl AuthStream {
    fn over(inner: Box<dyn Duplex>, session: Option<Session>) -> AuthStream {
        AuthStream {
            inner,
            session,
            pending: Vec::new(),
            used: 0,
        }
    }

    /// `stream`, with no authentication.
    pub fn plain(stream: TcpStream) -> AuthStream {
        AuthStream::over(Box::new(stream), None)
    }

    /// The handshake of the side that connected. It waits for the other side
    /// as long as `stream`'s read timeout allows, and leaves the timeouts
    /// alone. `purpose` must be the same on both sides.
    pub fn connect(stream: TcpStream, secret: &Secret, purpose: &str) -> io::Result<AuthStream> {
        let (mut r, mut w) = (&stream, &stream);
        let session = client_handshake(&mut r, &mut w, secret, purpose, nonce()).map_err(handshake_failed)?;
        Ok(AuthStream::over(Box::new(stream), Some(session)))
    }

    /// The handshake of the side that accepted, which must finish within
    /// `timeout` (not zero). After it, reads wait as long as it takes.
    pub fn accept(stream: TcpStream, secret: &Secret, purpose: &str, timeout: Duration) -> io::Result<AuthStream> {
        Self::accept_with_timeout_reset(stream, secret, purpose, timeout, |stream, read_timeout| {
            stream.set_read_timeout(read_timeout)
        })
    }

    /// `set_timeout` is a plain function pointer so that every caller shares one
    /// compiled copy of this body; a generic closure would give each caller its
    /// own copy, and the error paths of the public one could never be reached.
    fn accept_with_timeout_reset(
        stream: TcpStream,
        secret: &Secret,
        purpose: &str,
        timeout: Duration,
        set_timeout: fn(&TcpStream, Option<Duration>) -> io::Result<()>,
    ) -> io::Result<AuthStream> {
        set_timeout(&stream, Some(timeout))?;
        let (mut r, mut w) = (&stream, &stream);
        let session = server_handshake(&mut r, &mut w, secret, purpose, nonce()).map_err(handshake_failed)?;
        set_timeout(&stream, None)?;
        Ok(AuthStream::over(Box::new(stream), Some(session)))
    }

    /// Whether the other side proved it knows the secret.
    pub fn is_authenticated(&self) -> bool {
        self.session.is_some()
    }
}

impl Read for AuthStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let Some(session) = self.session.as_mut() else {
            return self.inner.read(buf);
        };
        if buf.is_empty() {
            return Ok(0);
        }
        // (an empty record is no end of the stream)
        while self.used == self.pending.len() {
            if !read_record(&mut *self.inner, session, &mut self.pending)? {
                return Ok(0);
            }
            self.used = 0;
        }
        let n = buf.len().min(self.pending.len() - self.used);
        buf[..n].copy_from_slice(&self.pending[self.used..self.used + n]);
        self.used += n;
        Ok(n)
    }
}

impl Write for AuthStream {
    /// Sends at most [`MAX_RECORD`] bytes of `buf` as one record.
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let Some(session) = self.session.as_mut() else {
            return self.inner.write(buf);
        };
        let payload = &buf[..buf.len().min(MAX_RECORD)];
        if payload.is_empty() {
            return Ok(0);
        }
        self.inner
            .write_all(&seal(&session.send_key, session.send_seq, payload))?;
        session.send_seq += 1;
        Ok(payload.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::{client_handshake, derive, server_handshake, AuthStream, Secret, NONCE, TAG};
    use std::io::{self, Cursor, Write};
    use std::net::{TcpListener, TcpStream};
    use std::thread;
    use std::time::Duration;

    /// Fails the write with the number `fail_at` (from 1); 0 never fails.
    struct FailOnWrite {
        writes: usize,
        fail_at: usize,
    }

    impl FailOnWrite {
        fn new(fail_at: usize) -> Self {
            Self { writes: 0, fail_at }
        }
    }

    impl Write for FailOnWrite {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.writes += 1;
            if self.writes == self.fail_at {
                Err(io::Error::new(io::ErrorKind::BrokenPipe, "proof write failed"))
            } else {
                Ok(bytes.len())
            }
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    const NONCE_S: [u8; NONCE] = [1; NONCE];
    const NONCE_C: [u8; NONCE] = [2; NONCE];

    fn secret() -> Secret {
        Secret::new(b"a test secret of 16 bytes").expect("secret is long enough")
    }

    /// What a client with `secret` sends after the server's nonce.
    fn hello(secret: &Secret) -> Vec<u8> {
        let mut input = NONCE_C.to_vec();
        input.extend_from_slice(&derive(secret, "raft", "client proof", &NONCE_S, &NONCE_C));
        input
    }

    fn handshake(input: Vec<u8>, fail_at: usize) -> io::Result<()> {
        let mut writer = FailOnWrite::new(fail_at);
        let outcome = server_handshake(&mut Cursor::new(input), &mut writer, &secret(), "raft", NONCE_S);
        writer.flush().expect("the fake writer flushes");
        outcome.map(|_| ())
    }

    /// What a server with `secret` sends: its nonce, then its proof.
    fn server_reply(secret: &Secret) -> Vec<u8> {
        let mut input = NONCE_S.to_vec();
        input.extend_from_slice(&derive(secret, "raft", "server proof", &NONCE_S, &NONCE_C));
        input
    }

    fn client_outcome(input: Vec<u8>, fail_at: usize) -> io::Result<()> {
        let mut writer = FailOnWrite::new(fail_at);
        let outcome = client_handshake(&mut Cursor::new(input), &mut writer, &secret(), "raft", NONCE_C);
        writer.flush().expect("the fake writer flushes");
        outcome.map(|_| ())
    }

    #[test]
    fn client_handshake_accepts_the_right_server_proof() {
        client_outcome(server_reply(&secret()), 0).expect("the right server proof is accepted");
    }

    #[test]
    fn client_handshake_denies_a_wrong_server_proof() {
        let other = Secret::new(b"another secret of 16 bytes").expect("secret is long enough");
        let error = client_outcome(server_reply(&other), 0).expect_err("the server proof is for another secret");
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    }

    #[test]
    fn client_handshake_fails_when_the_server_stops_early() {
        for cut in [NONCE / 2, NONCE + TAG / 2] {
            let mut input = server_reply(&secret());
            input.truncate(cut);
            let error = client_outcome(input, 0).expect_err("the server reply is cut short");
            assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        }
    }

    #[test]
    fn client_handshake_propagates_a_failed_hello_write() {
        let error = client_outcome(server_reply(&secret()), 1).expect_err("hello write must fail");
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
    }

    #[test]
    fn accept_propagates_failure_to_clear_the_handshake_timeout() {
        let secret = secret();
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener binds");
        let address = listener.local_addr().expect("listener has an address");
        let server_secret = secret.clone();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("client connects");
            AuthStream::accept_with_timeout_reset(
                stream,
                &server_secret,
                "raft",
                Duration::from_secs(2),
                |stream, read_timeout| {
                    if read_timeout.is_none() {
                        Err(io::Error::other("timeout reset failed"))
                    } else {
                        stream.set_read_timeout(read_timeout)
                    }
                },
            )
        });

        let stream = TcpStream::connect(address).expect("client connects");
        let client = AuthStream::connect(stream, &secret, "raft").expect("handshake completes before timeout reset");
        assert!(client.is_authenticated());
        let result = server.join().expect("server thread does not panic");
        assert!(matches!(result, Err(error) if error.to_string() == "timeout reset failed"));
    }

    #[test]
    fn accept_propagates_failure_to_set_the_handshake_timeout() {
        let secret = secret();
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener binds");
        let address = listener.local_addr().expect("listener has an address");
        let server_secret = secret.clone();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("client connects");
            AuthStream::accept_with_timeout_reset(stream, &server_secret, "raft", Duration::from_secs(2), |_, _| {
                Err(io::Error::other("timeout setup failed"))
            })
        });

        let _client = TcpStream::connect(address).expect("client connects");
        let result = server.join().expect("server thread does not panic");
        assert!(matches!(result, Err(error) if error.to_string() == "timeout setup failed"));
    }

    #[test]
    fn accept_completes_an_authenticated_handshake() {
        let secret = secret();
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener binds");
        let address = listener.local_addr().expect("listener has an address");
        let server_secret = secret.clone();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("client connects");
            AuthStream::accept(stream, &server_secret, "raft", Duration::from_secs(2))
                .expect("server authenticates the client")
        });

        let stream = TcpStream::connect(address).expect("client connects");
        let client = AuthStream::connect(stream, &secret, "raft").expect("client authenticates the server");

        assert!(client.is_authenticated());
        assert!(server.join().expect("server thread does not panic").is_authenticated());
    }

    fn connected_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener binds");
        let address = listener.local_addr().expect("listener has an address");
        let client = TcpStream::connect(address).expect("client connects");
        let (server, _) = listener.accept().expect("server accepts");
        (server, client)
    }

    #[test]
    fn accept_rejects_a_zero_handshake_timeout() {
        let (server, _client) = connected_pair();
        let error = AuthStream::accept(server, &secret(), "raft", Duration::ZERO)
            .err()
            .expect("a zero timeout cannot be set on a socket");
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn accept_fails_when_the_client_leaves_before_the_handshake() {
        let (server, client) = connected_pair();
        drop(client);
        assert!(AuthStream::accept(server, &secret(), "raft", Duration::from_secs(2)).is_err());
    }

    #[test]
    fn connect_fails_against_a_server_with_another_secret() {
        let (server, client) = connected_pair();
        let other = Secret::new(b"another secret of 16 bytes").expect("secret is long enough");
        let server_thread = thread::spawn(move || AuthStream::accept(server, &other, "raft", Duration::from_secs(2)));
        assert!(AuthStream::connect(client, &secret(), "raft").is_err());
        assert!(server_thread.join().expect("server thread does not panic").is_err());
    }

    #[test]
    fn server_handshake_propagates_a_failed_final_proof_write() {
        let error = handshake(hello(&secret()), 2).expect_err("final proof write must fail");
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
    }

    #[test]
    fn server_handshake_propagates_a_failed_nonce_write() {
        let error = handshake(hello(&secret()), 1).expect_err("nonce write must fail");
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
    }

    #[test]
    fn server_handshake_fails_on_a_short_hello() {
        for cut in [NONCE / 2, NONCE + 1] {
            let mut input = hello(&secret());
            input.truncate(cut);
            let error = handshake(input, 0).expect_err("the hello is cut short");
            assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        }
    }

    #[test]
    fn server_handshake_denies_a_wrong_proof_and_accepts_a_right_one() {
        let other = Secret::new(b"another secret of 16 bytes").expect("secret is long enough");
        let error = handshake(hello(&other), 0).expect_err("the proof is for another secret");
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        handshake(hello(&secret()), 0).expect("the right proof is accepted");
    }

    #[cfg(coverage)]
    #[test]
    fn coverage_writer_ignores_unmatched_faults_and_flushes_its_inner_writer() {
        const VARIABLE: &str = "LUMEN_RAFT_AUTH_COVERAGE_FAULT";
        const CHILD_MARKER: &str = "coverage-writer-fault-test";
        const OPERATION: &str = "auth.server-final-proof-write";
        if std::env::var_os("LUMEN_RAFT_AUTH_COVERAGE_TEST").as_deref() != Some(std::ffi::OsStr::new(CHILD_MARKER)) {
            let status = std::process::Command::new(std::env::current_exe().expect("test executable path"))
                .args([
                    "--exact",
                    "auth::tests::coverage_writer_ignores_unmatched_faults_and_flushes_its_inner_writer",
                ])
                .env(VARIABLE, OPERATION)
                .env("LUMEN_RAFT_AUTH_COVERAGE_TEST", CHILD_MARKER)
                .status()
                .expect("coverage child starts");
            assert!(status.success(), "coverage child failed");
            return;
        }

        assert!(super::coverage_fault("auth.other-operation").is_none());
        let mut output = Cursor::new(Vec::new());
        let mut writer = super::CoverageWrite(&mut output);
        let error = writer
            .write_all(b"first write")
            .expect_err("the injected write failure reaches the writer");
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
        writer
            .write_all(b"retry")
            .expect("the injected fault is claimed only once");
        writer.flush().expect("flush delegates to the inner writer");
        drop(writer);
        assert_eq!(output.into_inner(), b"retry");
    }
}
