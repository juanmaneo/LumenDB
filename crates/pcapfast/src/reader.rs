//! Parallel capture reader: detect pcap vs pcapng, mmap the file read-only,
//! cut it into record-aligned chunks, decode chunks on scoped threads (each
//! with its own [`FlowTable`] and timeline) and merge.
//!
//! Results are always identical to a single-threaded pass: every chunk must
//! stop exactly where the next one starts; if a pcap resync heuristic ever
//! picked a false boundary the whole buffer is re-parsed sequentially.

use crate::error::{Error, Result};
use crate::flow::FlowTable;
use crate::packet::flow_key;
use crate::pcap::{self, PcapHeader, GLOBAL_HEADER_LEN};
use crate::pcapng::{self, NgState, BT_SHB};
use memmap2::Mmap;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Format {
    #[default]
    Pcap,
    PcapNg,
}

impl Format {
    /// Detect the format from the first bytes.
    pub fn detect(buf: &[u8]) -> Result<Format> {
        let m = buf.get(..4).ok_or(Error::Malformed {
            offset: 0,
            what: "capture shorter than its magic",
        })?;
        let magic = u32::from_le_bytes([m[0], m[1], m[2], m[3]]);
        if magic == BT_SHB {
            Ok(Format::PcapNg)
        } else if pcap::classify_magic(magic).is_some() {
            Ok(Format::Pcap)
        } else {
            Err(Error::BadMagic(magic))
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParseOptions {
    /// Worker threads; 0 = available parallelism.
    pub threads: usize,
    /// Width of timeline buckets in ns (0 is treated as 1).
    pub bucket_ns: u64,
    /// Minimum chunk size in bytes handed to one thread.
    pub min_chunk: usize,
}

impl Default for ParseOptions {
    fn default() -> Self {
        ParseOptions {
            threads: 0,
            bucket_ns: 1_000_000_000,
            min_chunk: 4 << 20,
        }
    }
}

impl ParseOptions {
    fn effective_threads(&self) -> usize {
        match self.threads {
            0 => std::thread::available_parallelism().map_or(1, |n| n.get()),
            n => n,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ParseStats {
    pub packets: u64,
    /// Sum of original (on-the-wire) lengths.
    pub bytes: u64,
    pub flows: FlowTable,
    /// Bucket start (ns) -> (packets, bytes).
    pub timeline: BTreeMap<u64, (u64, u64)>,
    /// Packets that carried no IP flow (ARP, unknown link types, garbage).
    pub non_ip: u64,
    /// The capture ended with an incomplete record/block (ignored).
    pub torn_tail: bool,
    pub format: Format,
    /// Number of chunks actually parsed in parallel.
    pub chunks: usize,
    pub elapsed: Duration,
}

impl ParseStats {
    fn absorb(&mut self, a: Acc) {
        self.packets += a.packets;
        self.bytes += a.bytes;
        self.non_ip += a.non_ip;
        self.flows.merge(a.flows);
        for (b, (p, by)) in a.timeline {
            let e = self.timeline.entry(b).or_default();
            e.0 += p;
            e.1 += by;
        }
    }
}

/// Per-thread accumulator; the current timeline bucket is cached so the
/// BTreeMap is only touched when time crosses a bucket boundary.
struct Acc {
    bucket_ns: u64,
    packets: u64,
    bytes: u64,
    non_ip: u64,
    flows: FlowTable,
    timeline: BTreeMap<u64, (u64, u64)>,
    cur: Option<(u64, u64, u64)>,
}

impl Acc {
    fn new(bucket_ns: u64) -> Self {
        Acc {
            bucket_ns: bucket_ns.max(1),
            packets: 0,
            bytes: 0,
            non_ip: 0,
            flows: FlowTable::new(),
            timeline: BTreeMap::new(),
            cur: None,
        }
    }

    #[inline]
    fn packet(&mut self, linktype: u32, ts_ns: u64, orig_len: u32, data: &[u8]) {
        self.packets += 1;
        self.bytes += u64::from(orig_len);
        match flow_key(linktype, data) {
            Some(k) => self.flows.record(k, ts_ns, orig_len),
            None => self.non_ip += 1,
        }
        let bucket = ts_ns - ts_ns % self.bucket_ns;
        match &mut self.cur {
            Some((b, p, by)) if *b == bucket => {
                *p += 1;
                *by += u64::from(orig_len);
            }
            cur => {
                if let Some((b, p, by)) = cur.replace((bucket, 1, u64::from(orig_len))) {
                    Self::bump(&mut self.timeline, b, p, by);
                }
            }
        }
    }

    fn bump(t: &mut BTreeMap<u64, (u64, u64)>, b: u64, p: u64, by: u64) {
        let e = t.entry(b).or_default();
        e.0 += p;
        e.1 += by;
    }

    fn finish(mut self) -> Acc {
        if let Some((b, p, by)) = self.cur.take() {
            Self::bump(&mut self.timeline, b, p, by);
        }
        self
    }
}

/// One unit of parallel work: a byte range plus the decoder state at its start.
#[derive(Clone, Debug)]
struct Chunk {
    start: usize,
    end: usize,
    kind: Kind,
}

#[derive(Clone, Debug)]
enum Kind {
    Pcap(PcapHeader),
    Ng(NgState),
}

struct ChunkOut {
    acc: Acc,
    stop: usize,
    torn: bool,
}

fn run_chunk(buf: &[u8], c: &Chunk, bucket_ns: u64) -> Result<ChunkOut> {
    let mut acc = Acc::new(bucket_ns);
    let (stop, torn) = match &c.kind {
        Kind::Pcap(hdr) => pcap::parse_range(buf, hdr, c.start, c.end, &mut |lt, ts, ol, d| acc.packet(lt, ts, ol, d)),
        Kind::Ng(st) => {
            let s = pcapng::parse_range(buf, c.start, c.end, st.clone(), &mut |lt, ts, ol, d| {
                acc.packet(lt, ts, ol, d)
            })?;
            (s.end_offset, s.torn)
        }
    };
    Ok(ChunkOut {
        acc: acc.finish(),
        stop,
        torn,
    })
}

fn plan(buf: &[u8], format: Format, chunk_size: usize) -> Result<Vec<Chunk>> {
    match format {
        Format::Pcap => {
            let hdr = pcap::parse_header(buf)?;
            let mut starts = vec![GLOBAL_HEADER_LEN];
            let mut probe = GLOBAL_HEADER_LEN.saturating_add(chunk_size);
            while probe < buf.len() {
                match pcap::find_next_record(buf, probe, &hdr) {
                    Some(s) => {
                        starts.push(s);
                        probe = s.saturating_add(chunk_size);
                    }
                    None => break,
                }
            }
            starts.push(buf.len());
            Ok(starts
                .windows(2)
                .map(|w| Chunk {
                    start: w[0],
                    end: w[1],
                    kind: Kind::Pcap(hdr),
                })
                .collect())
        }
        Format::PcapNg => {
            let mut cuts = pcapng::scan(buf, chunk_size)?.cuts;
            let ends: Vec<usize> = cuts.iter().skip(1).map(|c| c.0).chain([buf.len()]).collect();
            Ok(cuts
                .drain(..)
                .zip(ends)
                .map(|((start, st), end)| Chunk {
                    start,
                    end,
                    kind: Kind::Ng(st),
                })
                .collect())
        }
    }
}

fn run_parallel(buf: &[u8], chunks: &[Chunk], threads: usize, bucket_ns: u64) -> Vec<Result<ChunkOut>> {
    let next = std::sync::atomic::AtomicUsize::new(0);
    let mut slots: Vec<Option<Result<ChunkOut>>> = chunks.iter().map(|_| None).collect();
    let results = parking_lot::Mutex::new(&mut slots);
    std::thread::scope(|s| {
        for _ in 0..threads.min(chunks.len()) {
            s.spawn(|| loop {
                let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let Some(c) = chunks.get(i) else { break };
                let r = run_chunk(buf, c, bucket_ns);
                results.lock()[i] = Some(r);
            });
        }
    });
    slots.into_iter().flatten().collect()
}

/// Parse an in-memory capture.
pub fn parse_bytes(buf: &[u8], opts: &ParseOptions) -> Result<ParseStats> {
    let t0 = Instant::now();
    let format = Format::detect(buf)?;
    let threads = opts.effective_threads();
    let chunk_size = (buf.len() / threads).max(opts.min_chunk).max(1);
    let mut chunks = plan(buf, format, chunk_size)?;
    loop {
        if let Some(mut stats) = merge(buf, &chunks, threads, opts.bucket_ns)? {
            stats.format = format;
            stats.elapsed = t0.elapsed();
            return Ok(stats);
        }
        // A resync point was inside a record: redo the buffer as one chunk
        // (a single chunk always verifies, so this loops at most once).
        chunks.truncate(1);
        chunks[0].end = buf.len();
    }
}

/// Run chunks in parallel and merge in order. `Ok(None)` if some chunk did
/// not stop exactly where its successor starts.
fn merge(buf: &[u8], chunks: &[Chunk], threads: usize, bucket_ns: u64) -> Result<Option<ParseStats>> {
    let outs = run_parallel(buf, chunks, threads, bucket_ns);
    let mut stats = ParseStats {
        chunks: chunks.len(),
        ..ParseStats::default()
    };
    let mut expect = chunks[0].start;
    for (chunk, chunk_out) in chunks.iter().zip(outs) {
        if chunk.start != expect {
            return Ok(None);
        }
        let parsed = chunk_out?;
        expect = parsed.stop;
        stats.torn_tail = parsed.torn;
        stats.absorb(parsed.acc);
    }
    Ok(Some(stats))
}

/// mmap `path` read-only (capture files are input, never written) and parse.
pub fn parse_file(path: &Path, opts: &ParseOptions) -> Result<ParseStats> {
    let file = File::open(path)?;
    // SAFETY: the map is read-only and private to this call; if another
    // process truncates the capture concurrently we may fault, which is the
    // documented memmap2 caveat for input files (DB files are never mmapped).
    let map = unsafe { Mmap::map(&file)? };
    // Best-effort: the advice only tunes read-ahead; parsing is correct without it.
    #[cfg(unix)]
    let _ = map.advise(memmap2::Advice::Sequential);
    parse_bytes(&map, opts)
}

/// Read everything from `r` and parse on a single thread.
pub fn parse_reader(r: &mut dyn Read, opts: &ParseOptions) -> Result<ParseStats> {
    parse_reader_parallel(
        r,
        &ParseOptions {
            threads: 1,
            ..opts.clone()
        },
    )
}

/// Read everything from `r` and parse in parallel.
pub fn parse_reader_parallel(r: &mut dyn Read, opts: &ParseOptions) -> Result<ParseStats> {
    let mut buf = Vec::new();
    r.read_to_end(&mut buf)?;
    parse_bytes(&buf, opts)
}
