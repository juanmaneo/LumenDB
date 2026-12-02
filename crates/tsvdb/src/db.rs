//! The database: chunks, their statistics and the catalog live in flashkv
//! (crash-safe, no mmap); the write-ahead log is a file of its own.
//!
//! Write path (InfluxDB v3 style WAL + write buffer):
//! 1. points are validated against the schema (a field keeps its first type)
//!    and turned into typed columns (`batch`; plain lines of known
//!    series go straight there, see `fast`);
//! 2. new series / schema / column entries are stored in flashkv, then the
//!    columns are appended to the log as one CRC-framed record (fsynced with
//!    `sync`) — when the write returns `Ok` the points survive a power loss;
//! 3. the columns join the in-memory write buffer.
//!
//! When the buffer is large enough it is flushed: one batch writes a
//! compressed [`Chunk`] and its [`ChunkStats`] per column and partition, and
//! names the new log that writes go to from then on; the old logs are
//! removed. At open the index is rebuilt and the live logs replayed (a torn
//! tail is dropped, damage is an error).
//!
//! Reads take a flashkv snapshot, the statistics of the chunks and a copy of
//! the matching buffered points under a short lock, then work without any
//! lock; compaction ([`crate::compact`]) rewrites chunks with atomic batches,
//! so it never blocks nor disturbs readers.
//!
//! Any storage failure poisons the database (like LevelDB's background
//! error): later calls fail until it is reopened, which recovers exactly the
//! acknowledged writes.
//!
//! Key space: `C`+sid+field → column, `D`+col+bucket+seq → chunk,
//! `E`+col+bucket+seq → statistics of that chunk (see [`ChunkStats`]),
//! `F`+measurement+field → type, `Mseq` → sequence, `S`+series key → series,
//! `V` → format of the database, `Z` → the first live log.

use crate::agg::{self, Aggregator};
use crate::batch::{self, Batch, ColumnPoints};
use crate::chunk::{normalize, Chunk, ChunkStats, Numbers};
use crate::error::{BackgroundError, Error, Result};
use crate::fast;
use crate::lineproto::{self, FieldType, FieldValue, Point};
use crate::par;
use crate::partition::{decode_bucket, encode_bucket, Partitioner};
use crate::query::{self, Query, Row};
use crate::tags::{series_key, Series, SeriesIndex};
use crate::time::now_ns;
use flashkv::codec::Decoder;
use flashkv::log::{self, LogWriter};
use flashkv::varint::put_len_prefixed;
use flashkv::WriteBatch;
use parking_lot::{Mutex, RwLock};
use pcapfast::flow::proto_name;
use pcapfast::{FlowKey, FlowStats, FlowTable, ParseStats};
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// The size of the pieces that a large write is parsed in, on several
/// threads: parsing a piece is much more than starting a thread.
const SEGMENT_BYTES: usize = 256 << 10;

/// The most points that wait in memory for [`DbOptions::chunk_points`].
pub const MAX_BUFFERED_POINTS: usize = 8 << 20;

/// Points per `write_points` call when ingesting captures.
pub const INGEST_BATCH: usize = 50_000;
const META_SEQ: &[u8] = b"Mseq";
/// Where the format of the database is: 2 had the statistics of the chunks;
/// 3 has records of the log that are binary, and holds a column at a time.
const FORMAT_KEY: &[u8] = b"V";
/// Where the first log that is to be read is: older ones are of points that
/// are in chunks (it is one of the things a flush stores).
const WAL_KEY: &[u8] = b"Z";
const FORMAT: u8 = 3;

#[derive(Clone)]
pub struct DbOptions {
    pub kv: flashkv::DbOptions,
    pub partition: Partitioner,
    /// Buffered points that trigger a flush to chunks...
    pub flush_points: usize,
    /// ...but not before the columns that have points buffered hold this
    /// many on average (at most [`MAX_BUFFERED_POINTS`] in all), so that the
    /// chunks are not tiny: a flush writes a chunk per column and partition,
    /// and every chunk is something to look at in each query and to merge.
    /// 0 for a flush as soon as `flush_points` are buffered.
    pub chunk_points: usize,
    /// Chunks of one column/partition that make compaction merge them.
    pub compact_min_chunks: usize,
    /// The most rows a query may make by filling empty windows.
    pub max_fill_rows: usize,
    /// The most threads to use for a query (to read the columns of its
    /// series), for parsing a large write, and for building the chunks of a
    /// flush; 0 for as many as there are cores.
    pub threads: usize,
}

impl Default for DbOptions {
    fn default() -> Self {
        // What the store holds is chunks, which are compressed already, and a
        // block that is compressed again is only slower to write: and a flush
        // of the buffer is several megabytes, so a memtable that is larger
        // than the default means the writer waits for the tables less often.
        let kv = flashkv::DbOptions {
            write_buffer_size: 32 << 20,
            table: flashkv::sstable::TableOptions {
                compress: false,
                ..Default::default()
            },
            ..Default::default()
        };
        DbOptions {
            kv,
            partition: Partitioner::hourly(),
            flush_points: 100_000,
            chunk_points: 512,
            compact_min_chunks: 4,
            max_fill_rows: query::MAX_FILL_ROWS,
            threads: 0,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DbStats {
    pub series: usize,
    pub columns: usize,
    pub buffered_points: usize,
    pub wal_records: usize,
    pub flushes: u64,
    pub compactions: u64,
    /// Writes of lines that were turned into columns straight away.
    pub fast_writes: u64,
}

pub(crate) struct State {
    index: SeriesIndex,
    /// measurement → field → type.
    schema: HashMap<String, HashMap<String, FieldType>>,
    /// series id → field → column id.
    cols: HashMap<u64, HashMap<String, u64>>,
    col_types: HashMap<u64, FieldType>,
    next_col: u64,
    buffer: Batch,
    buffered: usize,
    /// The log that writes go to until the next flush, which is a file of the
    /// directory of the database (not a key of the store: the store would
    /// write them again, in a table, and again when merging tables, to
    /// delete them at the flush).
    wal: LogWriter,
    /// Which one it is, and the older ones (their points are in the buffer
    /// still) that are left.
    wal_gen: u64,
    wal_older: Vec<u64>,
    wal_records: usize,
    seq: u64,
    poisoned: Option<Arc<flashkv::error::BackgroundError>>,
    deferred: Option<Arc<BackgroundError>>,
    flushes: u64,
    /// The statistics of the chunks of the columns that queries have read,
    /// by column, then (partition, sequence number). Whoever writes or
    /// deletes a chunk does so under the lock of the state, and updates this.
    pub(crate) catalog: HashMap<u64, Arc<Catalog>>,
}

/// Metadata prepared without changing the live index; published after the WAL.
#[derive(Default)]
struct Registration {
    series: HashMap<String, Series>,
    schema: HashMap<String, HashMap<String, FieldType>>,
    cols: HashMap<u64, HashMap<String, u64>>,
    col_types: HashMap<u64, FieldType>,
    next_col: u64,
}

impl Registration {
    fn publish(self, st: &mut State) {
        for series in self.series.into_values() {
            st.index.restore(series);
        }
        for (measurement, fields) in self.schema {
            st.schema.entry(measurement).or_default().extend(fields);
        }
        for (sid, cols) in self.cols {
            st.cols.entry(sid).or_default().extend(cols);
        }
        st.col_types.extend(self.col_types);
        st.next_col = self.next_col;
    }
}

struct BufferCheckpoint {
    lengths: HashMap<u64, Option<usize>>,
    buffered: usize,
}

/// The statistics of the chunks of one column, by (partition, sequence number).
pub(crate) type Catalog = BTreeMap<(i64, u64), ChunkStats>;

fn corrupt(what: &str) -> Error {
    Error::Corrupt(format!("bad {what} entry"))
}

fn lossy(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

fn series_kv_key(key: &str) -> Vec<u8> {
    [b"S", key.as_bytes()].concat()
}

fn field_key(measurement: &str, field: &str) -> Vec<u8> {
    let mut k = vec![b'F'];
    put_len_prefixed(&mut k, measurement.as_bytes());
    k.extend_from_slice(field.as_bytes());
    k
}

fn column_key(sid: u64, field: &str) -> Vec<u8> {
    [&b"C"[..], &sid.to_le_bytes(), field.as_bytes()].concat()
}

pub(crate) fn data_key(col: u64, bucket: i64, seq: u64) -> Vec<u8> {
    [
        &b"D"[..],
        &col.to_be_bytes(),
        &encode_bucket(bucket),
        &seq.to_be_bytes(),
    ]
    .concat()
}

/// The column, partition and sequence number that a `D` or `E` key is of.
/// `what` names the entry in the error when the key is damaged.
pub(crate) fn key_parts(key: &[u8], what: &str) -> Result<(u64, i64, u64)> {
    if key.len() != 25 {
        return Err(corrupt(what));
    }
    let mut column_bytes = [0; 8];
    column_bytes.copy_from_slice(&key[1..9]);
    let mut bucket_bytes = [0; 8];
    bucket_bytes.copy_from_slice(&key[9..17]);
    let mut sequence_bytes = [0; 8];
    sequence_bytes.copy_from_slice(&key[17..25]);
    Ok((
        u64::from_be_bytes(column_bytes),
        decode_bucket(bucket_bytes),
        u64::from_be_bytes(sequence_bytes),
    ))
}

/// The key of the statistics of the chunk that `data_key` is the key of.
pub(crate) fn stats_key(data_key: &[u8]) -> Vec<u8> {
    let mut key = data_key.to_vec();
    key[0] = b'E';
    key
}

fn wal_name(gen: u64) -> String {
    format!("{gen:016x}.tswal")
}

/// Creates the log `gen` in `dir`: the one that writes go to from now on.
fn start_wal(opts: &DbOptions, dir: &Path, gen: u64) -> flashkv::Result<LogWriter> {
    let env = &opts.kv.env;
    let file = env.create(&dir.join(wal_name(gen)))?;
    if opts.kv.sync {
        env.sync_dir(dir)?;
    }
    Ok(LogWriter::new(file))
}

fn wal_generation(name: &str) -> Result<Option<u64>> {
    let Some(stem) = name.strip_suffix(".tswal") else {
        return Ok(None);
    };
    u64::from_str_radix(stem, 16)
        .map(Some)
        .map_err(|source| Error::WalName {
            name: name.to_owned(),
            source,
        })
}

/// Timestamped values of one column.
type Points = Vec<(i64, FieldValue)>;

/// Appends the rows of a series, which share its key and tags.
fn push_rows(rows: &mut Vec<Row>, series: &Series, points: Points) {
    rows.extend(points.into_iter().map(|(ts, value)| Row {
        series: series.key.clone(),
        tags: series.tags.clone(),
        ts,
        value,
    }));
}

/// A chunk that a query may read: what is known of it, and where it is.
struct Piece {
    stats: ChunkStats,
    source: Source,
}

enum Source {
    /// The partition and the sequence number of the chunk, which is of a
    /// column that is known.
    Stored(i64, u64),
    /// The write buffer, as a chunk.
    Buffered(Chunk),
}

/// A column that a query reads, and the points of it that are only buffered.
struct Target {
    series: Arc<Series>,
    col: u64,
    buffered: Option<ColumnPoints>,
    /// The statistics of the stored chunks of the column, at the time of the
    /// query; those of the partitions in the range are the ones to look at.
    stored: Arc<Catalog>,
}

/// The newest point of a chunk in the range of `q`.
fn newest_in(chunk: &Chunk, q: &Query) -> Option<(i64, FieldValue)> {
    let ts = chunk.timestamps();
    // (A chunk that is looked at has a timestamp before the end.)
    let last = ts.partition_point(|&t| t < q.end).wrapping_sub(1);
    ts.get(last)
        .filter(|&&t| t >= q.start)
        .map(|&t| (t, chunk.column().get(last)))
}

fn in_range(q: &Query, p: &(i64, FieldValue)) -> bool {
    (p.0 >= q.start) & (p.0 < q.end)
}

/// Length of the `D`+col+bucket prefix shared by the chunks of a partition.
pub(crate) const PARTITION_PREFIX: usize = 17;

impl State {
    /// Empty, writing to the log `wal_gen`; `wal_older` are the logs whose
    /// points are not yet in a table.
    fn new(wal: LogWriter, wal_gen: u64, wal_older: Vec<u64>) -> State {
        State {
            index: SeriesIndex::default(),
            schema: HashMap::new(),
            cols: HashMap::new(),
            col_types: HashMap::new(),
            next_col: 0,
            buffer: Batch::default(),
            buffered: 0,
            wal,
            wal_gen,
            wal_older,
            wal_records: 0,
            seq: 0,
            poisoned: None,
            deferred: None,
            flushes: 0,
            catalog: HashMap::new(),
        }
    }

    /// The statistics of the chunks of column `col`, read from the store
    /// the first time they are wanted.
    fn stats_of(&mut self, kv: &flashkv::Db, col: u64) -> Result<Arc<Catalog>> {
        match self.catalog.entry(col) {
            Entry::Occupied(known) => Ok(known.get().clone()),
            Entry::Vacant(unknown) => {
                let mut stats = Catalog::new();
                for (key, value) in kv.scan_prefix(&[&b"E"[..], &col.to_be_bytes()].concat())? {
                    let (_, bucket, seq) = key_parts(&key, "chunk statistics key")?;
                    stats.insert((bucket, seq), ChunkStats::decode(&value)?);
                }
                Ok(unknown.insert(Arc::new(stats)).clone())
            }
        }
    }

    pub(crate) fn healthy(&self) -> Result<()> {
        match &self.poisoned {
            Some(e) => Err(Error::Kv(flashkv::Error::Background(e.clone()))),
            None => match &self.deferred {
                Some(error) => Err(Error::Background(Arc::clone(error))),
                None => Ok(()),
            },
        }
    }

    fn load_field(&mut self, k: &[u8], v: &[u8]) -> Result<()> {
        let mut d = Decoder::new(&k[1..]);
        let m = lossy(d.lp());
        let f = lossy(d.bytes(d.remaining()));
        match (d.finish("field key"), v.first().copied().and_then(FieldType::from_u8)) {
            (Ok(()), Some(ty)) => {
                self.schema.entry(m).or_default().insert(f, ty);
                Ok(())
            }
            _ => Err(corrupt("field")),
        }
    }

    fn load_column(&mut self, k: &[u8], v: &[u8]) -> Result<()> {
        let mut d = Decoder::new(&k[1..]);
        let sid = d.u64();
        let field = lossy(d.bytes(d.remaining()));
        let mut dv = Decoder::new(v);
        let col = dv.u64();
        let ty = FieldType::from_u8(dv.u8());
        match (d.finish("column key").and(dv.finish("column")), ty) {
            (Ok(()), Some(field_type)) => {
                self.cols.entry(sid).or_default().insert(field, col);
                self.col_types.insert(col, field_type);
                self.next_col = self
                    .next_col
                    .max(col.checked_add(1).ok_or_else(|| corrupt("exhausted column ids"))?);
                Ok(())
            }
            _ => Err(corrupt("column")),
        }
    }

    /// Resolves series and columns into a private registration. A failed
    /// stage cannot reserve a series id, field type, or column in live state.
    fn stage(&self, points: &[Point], now: i64, batch: &mut WriteBatch) -> Result<(Batch, Registration)> {
        let mut staged = Batch::default();
        let mut registration = Registration {
            next_col: self.next_col,
            ..Default::default()
        };
        let mut next_series = self.index.next_id();
        for point in points {
            let ts = point.timestamp.unwrap_or(now);
            let key = series_key(&point.measurement, &point.tags);
            let sid = match self.index.get(&key) {
                Some(id) => id,
                None => match registration.series.entry(key) {
                    Entry::Occupied(known) => known.get().id,
                    Entry::Vacant(new) => {
                        let id = next_series;
                        next_series = next_series
                            .checked_add(1)
                            .ok_or_else(|| corrupt("exhausted series ids"))?;
                        let series = Series::new(id, point.measurement.clone(), point.tags.clone());
                        batch.put(&series_kv_key(series.key()), &series.encode());
                        new.insert(series);
                        id
                    }
                },
            };
            for (field, value) in &point.fields {
                let ty = value.field_type();
                if self
                    .schema
                    .get(&point.measurement)
                    .and_then(|fields| fields.get(field))
                    .is_none()
                {
                    let fields = registration.schema.entry(point.measurement.clone()).or_default();
                    if let Entry::Vacant(new) = fields.entry(field.clone()) {
                        batch.put(&field_key(&point.measurement, field), &[ty as u8]);
                        new.insert(ty);
                    }
                }
                let col = match self.cols.get(&sid).and_then(|cols| cols.get(field)) {
                    Some(&known) => {
                        if self.col_types.get(&known) != Some(&ty) {
                            return Err(corrupt("column type disagrees with schema"));
                        }
                        known
                    }
                    None => {
                        let cols = registration.cols.entry(sid).or_default();
                        match cols.entry(field.clone()) {
                            Entry::Occupied(known) => *known.get(),
                            Entry::Vacant(new) => {
                                let id = registration.next_col;
                                registration.next_col =
                                    id.checked_add(1).ok_or_else(|| corrupt("exhausted column ids"))?;
                                registration.col_types.insert(id, ty);
                                batch.put(&column_key(sid, field), &[&id.to_le_bytes()[..], &[ty as u8]].concat());
                                new.insert(id);
                                id
                            }
                        }
                    }
                };
                staged
                    .entry(col)
                    .or_insert_with(|| ColumnPoints::new(ty))
                    .push(ts, value.clone())?;
            }
        }
        Ok((staged, registration))
    }

    /// Appends without copying existing values. The checkpoint rolls back
    /// every appended column if either preparation or durable publication fails.
    fn apply(&mut self, staged: Vec<Batch>, room: usize) -> Result<BufferCheckpoint> {
        let mut checkpoint = BufferCheckpoint {
            lengths: HashMap::new(),
            buffered: self.buffered,
        };
        let mut buffered = self.buffered;
        for batch in &staged {
            buffered = buffered.saturating_add(batch::points_in(batch));
            for (&col, points) in batch {
                if points.ts.len() != points.values.len() {
                    return Err(corrupt("buffer timestamps and values differ in length"));
                }
                checkpoint
                    .lengths
                    .entry(col)
                    .or_insert_with(|| self.buffer.get(&col).map(ColumnPoints::len));
            }
        }
        for batch in staged {
            for (col, mut points) in batch {
                match self.buffer.entry(col) {
                    Entry::Occupied(mut held) => {
                        if let Err(error) = held.get_mut().append(points) {
                            self.restore_buffer(checkpoint);
                            return Err(error);
                        }
                    }
                    Entry::Vacant(free) => {
                        points.reserve(room.saturating_sub(points.len()));
                        free.insert(points);
                    }
                }
            }
        }
        self.buffered = buffered;
        Ok(checkpoint)
    }

    fn restore_buffer(&mut self, checkpoint: BufferCheckpoint) {
        self.buffer.retain(|col, points| match checkpoint.lengths.get(col) {
            Some(Some(len)) => {
                points.ts.truncate(*len);
                points.values.truncate(*len);
                true
            }
            Some(None) => false,
            None => true,
        });
        self.buffered = checkpoint.buffered;
    }

    /// Puts a record of the log back in the buffer.
    fn replay(&mut self, record: &[u8]) -> Result<()> {
        let staged = batch::decode(record)?;
        let known = |(col, points): (&u64, &ColumnPoints)| self.col_types.get(col) == Some(&points.values.field_type());
        if !staged.iter().all(known) {
            return Err(Error::Corrupt(
                "record of the log: a column that is not there or not of that type".into(),
            ));
        }
        self.apply(vec![staged], 0)?;
        Ok(())
    }
}

/// Every point well-formed and every field consistent with the schema and
/// with the other points of the batch.
fn check_points(schema: &HashMap<String, HashMap<String, FieldType>>, points: &[Point]) -> Result<()> {
    let mut seen: HashMap<(&str, &str), FieldType> = HashMap::new();
    for p in points {
        p.validate()?;
        for (f, v) in &p.fields {
            let ty = v.field_type();
            let known = schema.get(&p.measurement).and_then(|m| m.get(f)).copied();
            let want = *seen.entry((&p.measurement, f)).or_insert(known.unwrap_or(ty));
            if want != ty {
                return Err(Error::Schema(format!(
                    "field {f:?} of {:?} is {want:?}, got {ty:?}",
                    p.measurement
                )));
            }
        }
    }
    Ok(())
}

fn flow_points(flows: &FlowTable) -> Vec<Point> {
    flows.iter().map(|(k, s)| flow_point(k, s)).collect()
}

fn timeline_points(timeline: &BTreeMap<u64, (u64, u64)>) -> Vec<Point> {
    timeline
        .iter()
        .map(|(&ts, &(packets, bytes))| {
            Point::new("traffic")
                .field("packets", FieldValue::UInt(packets))
                .field("bytes", FieldValue::UInt(bytes))
                .at(i64::try_from(ts).unwrap_or(i64::MAX))
        })
        .collect()
}

fn flow_point(k: &FlowKey, s: &FlowStats) -> Point {
    let proto = proto_name(k.proto).map_or_else(|| k.proto.to_string(), str::to_string);
    Point::new("flows")
        .tag("src", k.src.to_string())
        .tag("dst", k.dst.to_string())
        .tag("sport", k.src_port.to_string())
        .tag("dport", k.dst_port.to_string())
        .tag("proto", proto)
        .field("packets", FieldValue::UInt(s.packets))
        .field("bytes", FieldValue::UInt(s.bytes))
        .field(
            "duration_ns",
            FieldValue::UInt(s.last_ts_ns.saturating_sub(s.first_ts_ns)),
        )
        .at(i64::try_from(s.first_ts_ns).unwrap_or(i64::MAX))
}

/// The points [`Db::ingest_capture`] writes: one `flows` point per flow and
/// one `traffic` point per timeline bucket.
pub fn capture_points(stats: &ParseStats) -> Vec<Point> {
    [flow_points(&stats.flows), timeline_points(&stats.timeline)].concat()
}

pub struct Db {
    dir: PathBuf,
    pub(crate) kv: flashkv::Db,
    pub(crate) opts: DbOptions,
    pub(crate) state: Mutex<State>,
    pub(crate) compact_lock: Mutex<()>,
    pub(crate) compactions: AtomicU64,
    /// The series that lines can be turned into columns for without making
    /// points of them (see [`crate::fast`]). Series and columns are never
    /// removed or changed, so what is in here stays true.
    fast: RwLock<fast::Cache>,
    fast_writes: AtomicU64,
}

impl Db {
    pub fn open(dir: &Path, opts: DbOptions) -> Result<Db> {
        let kv = flashkv::Db::open(dir, opts.kv.clone())?;
        let older = || Error::Corrupt("the database was made by an older version, whose format is not read".into());
        match kv.get(FORMAT_KEY)?.as_deref() {
            Some([FORMAT]) => {}
            Some([older_format]) if *older_format < FORMAT => return Err(older()),
            Some(_) => return Err(corrupt("format")),
            None if kv.iter(b"D", Some(b"E")).next().is_some() => return Err(older()),
            None => kv.put(FORMAT_KEY, &[FORMAT])?,
        }
        let env = opts.kv.env.clone();
        let live_from = match kv.get(WAL_KEY)? {
            Some(v) => {
                let mut d = Decoder::new(&v);
                let first = d.u64();
                d.finish("first log")?;
                first
            }
            None => 0,
        };
        let mut gens = Vec::new();
        for name in env.list(dir)? {
            gens.extend(wal_generation(&name)?);
        }
        gens.sort_unstable();
        // A failed unlink only leaves an obsolete log; recovery ignores it below `live_from`.
        for gen in gens.iter().filter(|&&g| g < live_from) {
            let _ = env.remove(&dir.join(wal_name(*gen)));
        }
        gens.retain(|&g| g >= live_from);
        // Writes go to a log of their own: no record is added after a torn one.
        let wal_gen = match gens.last() {
            Some(last) => last
                .checked_add(1)
                .ok_or_else(|| corrupt("exhausted log generations"))?,
            None => live_from,
        };
        let wal = start_wal(&opts, dir, wal_gen)?;
        let mut st = State::new(wal, wal_gen, Vec::new());
        let mut entries = kv.scan(b"C", Some(b"D"))?;
        entries.extend(kv.scan(b"F", Some(b"X"))?);
        // Key order guarantees series, schema and columns precede the WAL.
        for (k, v) in entries {
            match k[0] {
                b'C' => st.load_column(&k, &v)?,
                b'F' => st.load_field(&k, &v)?,
                b'M' => {
                    let mut d = Decoder::new(&v);
                    st.seq = d.u64();
                    d.finish("sequence")?;
                }
                b'S' => st.index.restore(Series::decode(&v)?),
                _ => {}
            }
        }
        for gen in &gens {
            let name = wal_name(*gen);
            let data = env.read_all(&dir.join(&name))?;
            for record in log::parse_checked(&data, &name)? {
                st.replay(record)?;
                // A log record takes at least one byte, so this count cannot overflow.
                st.wal_records = st.wal_records.saturating_add(1);
            }
        }
        st.wal_older = gens;
        Ok(Db {
            dir: dir.to_path_buf(),
            kv,
            opts,
            state: Mutex::new(st),
            compact_lock: Mutex::new(()),
            compactions: AtomicU64::new(0),
            fast: RwLock::default(),
            fast_writes: AtomicU64::new(0),
        })
    }

    /// Writes `points` durably (see module docs). Points without a timestamp
    /// get the current time. All or nothing.
    pub fn write_points(&self, points: &[Point]) -> Result<()> {
        let mut guard = self.state.lock();
        let st = &mut *guard;
        st.healthy()?;
        check_points(&st.schema, points)?;
        let mut batch = WriteBatch::new();
        let (staged, registration) = st.stage(points, now_ns(), &mut batch)?;
        let record = batch::encode(&staged);
        self.write_staged(st, vec![staged], &record, batch, Some(registration))
    }

    /// Makes `staged`, whose series and columns are known and whose points
    /// are of the types of the columns, durable and puts it in the buffer, a
    /// batch after the other.
    /// `batch` has what is to be stored before the record of the log: the new
    /// series, fields and columns.
    fn write_staged(
        &self,
        st: &mut State,
        staged: Vec<Batch>,
        record: &[u8],
        batch: WriteBatch,
        registration: Option<Registration>,
    ) -> Result<()> {
        let checkpoint = st.apply(staged, self.opts.chunk_points)?;
        let publish = (|| {
            // Metadata precedes the WAL, so replay can resolve every column.
            if !batch.is_empty() {
                self.commit(st, &batch)?;
            }
            let logged = st.wal.add(record, self.opts.kv.sync);
            logged.map_err(|error| self.poison(st, error))
        })();
        if let Err(error) = publish {
            st.restore_buffer(checkpoint);
            return Err(error);
        }
        if let Some(metadata) = registration {
            metadata.publish(st);
        }
        st.wal_records = st.wal_records.saturating_add(1);
        let wanted = self.opts.chunk_points.saturating_mul(st.buffer.len());
        if st.buffered >= self.opts.flush_points.max(wanted.min(MAX_BUFFERED_POINTS)) {
            // The points are already durable: a failed flush only poisons
            // the database (reported by the next call), the write stands.
            if let Err(error) = self.flush_locked(st) {
                if st.poisoned.is_none() {
                    st.deferred = Some(Arc::new(BackgroundError(error)));
                }
            }
        }
        Ok(())
    }

    /// Parses line protocol and writes it; returns the number of points. A
    /// large text is parsed in pieces, on several threads.
    pub fn write_lines(&self, text: &str) -> Result<usize> {
        let now = now_ns();
        let parse_results = {
            let cache = self.fast.read();
            let pieces = fast::segments(text, SEGMENT_BYTES);
            let parse = |piece: &str| {
                let (staged, lines) = fast::parse(piece, &cache, now)?;
                Some((batch::encode_body(&staged), staged, lines))
            };
            let threads = par::threads_for(self.opts.threads);
            par::map(threads, pieces, parse)?
                .into_iter()
                .collect::<Option<Vec<_>>>()
        };
        let lines = parse_results.iter().flatten().map(|p| p.2).sum::<usize>();
        if let Some(results) = parse_results.filter(|_| lines > 0) {
            let (bodies, staged): (Vec<_>, Vec<_>) =
                results.into_iter().map(|(body, staged, _)| (body, staged)).unzip();
            let record = batch::record(&bodies);
            let mut guard = self.state.lock();
            guard.healthy()?;
            self.write_staged(&mut guard, staged, &record, WriteBatch::new(), None)?;
            self.fast_writes.fetch_add(1, Ordering::Relaxed);
            return Ok(lines);
        }
        let points = lineproto::parse(text)?;
        self.write_points(&points)?;
        self.learn(text);
        Ok(points.len())
    }

    /// Remembers the series of the plain lines of `text`, which has just been
    /// written, so that the next lines of them can go the fast way.
    fn learn(&self, text: &str) {
        let st = self.state.lock();
        let mut cache = self.fast.write();
        for line in text.lines() {
            let Some((series, names)) = fast::plain_fields(line) else {
                continue;
            };
            if (cache.len() >= fast::MAX_SERIES) | cache.contains_key(series) {
                continue;
            }
            let Ok(point) = lineproto::parse_line(line) else {
                continue;
            };
            let Some(cols) = st
                .index
                .get(&series_key(&point.measurement, &point.tags))
                .and_then(|sid| st.cols.get(&sid))
            else {
                continue;
            };
            let slots: Vec<(Box<str>, u64, FieldType)> = names
                .iter()
                .filter_map(|field_name| {
                    let owned_name: Box<str> = (*field_name).into();
                    cols.get(&*owned_name).map(|&col| (owned_name, col, st.col_types[&col]))
                })
                .collect();
            // A name that is twice is not for the fast way. String values may be
            // cached: the fast path leaves them to the parser.
            let distinct = names.iter().collect::<std::collections::HashSet<_>>().len() == names.len();
            let fine = (slots.len() == names.len()) & distinct;
            cache.extend(fine.then(|| (series.into(), fast::Fields(slots))));
        }
    }

    fn commit(&self, st: &mut State, batch: &WriteBatch) -> Result<()> {
        self.kv.write(batch).map_err(|e| self.poison(st, e))
    }

    /// Every later call fails until the database is opened again, which
    /// recovers what was acknowledged.
    fn poison(&self, st: &mut State, e: flashkv::Error) -> Error {
        let first_error = st
            .poisoned
            .get_or_insert_with(|| Arc::new(flashkv::error::BackgroundError(e)));
        Error::Kv(flashkv::Error::Background(Arc::clone(first_error)))
    }

    /// Moves the write buffer into chunks.
    pub fn flush(&self) -> Result<()> {
        let mut guard = self.state.lock();
        guard.healthy()?;
        self.flush_locked(&mut guard)
    }

    fn flush_locked(&self, st: &mut State) -> Result<()> {
        let mut batch = WriteBatch::new();
        let mut written = Vec::new();
        let partition = self.opts.partition;
        // Keep the acknowledged buffer until every worker and storage write
        // succeeds. A worker failure must not consume replayable live points.
        let columns: Vec<_> = st.buffer.iter().collect();
        let build = |(&col, points): (&u64, &ColumnPoints)| -> Result<Vec<_>> {
            if points.ts.windows(2).all(|pair| pair[0] < pair[1]) {
                let runs = partition.runs(&points.ts);
                if let [(bucket, _)] = runs.as_slice() {
                    let stats = Chunk::column_stats(&points.ts, &points.values)
                        .ok_or_else(|| corrupt("empty flush partition"))?;
                    return Ok(vec![(
                        col,
                        *bucket,
                        Chunk::encode_column(&points.ts, &points.values),
                        stats,
                    )]);
                }
                return runs
                    .into_iter()
                    .map(|(bucket, range)| {
                        let timestamps = &points.ts[range.clone()];
                        let values = points.values.range(range.start, range.end);
                        let stats =
                            Chunk::column_stats(timestamps, &values).ok_or_else(|| corrupt("empty flush partition"))?;
                        Ok((col, bucket, Chunk::encode_column(timestamps, &values), stats))
                    })
                    .collect();
            }
            let chunk = Chunk::from_columns(points.ts.clone(), points.values.clone());
            let runs = partition.runs(chunk.timestamps());
            let parts: Vec<(i64, Chunk)> = match runs.as_slice() {
                [(bucket, _)] => vec![(*bucket, chunk)],
                _ => runs
                    .into_iter()
                    .map(|(b, r)| (b, chunk.slice(r.start, r.end)))
                    .collect(),
            };
            parts
                .into_iter()
                .map(|(bucket, part)| {
                    let stats = part.stats().ok_or_else(|| corrupt("empty flush partition"))?;
                    Ok((col, bucket, part.encode(), stats))
                })
                .collect()
        };
        let threads = par::threads_for(self.opts.threads);
        let mut sequence = st.seq;
        for outcome in par::map(threads, columns, build)? {
            for (col, bucket, chunk, stats) in outcome? {
                sequence = sequence
                    .checked_add(1)
                    .ok_or_else(|| corrupt("exhausted chunk sequences"))?;
                let key = data_key(col, bucket, sequence);
                batch.put(&key, &chunk);
                batch.put(&stats_key(&key), &stats.encode());
                written.push((col, (bucket, sequence), stats));
            }
        }
        // From now on, writes go to a new log: the points of the old ones are
        // in these chunks, and the first log to read is the new one.
        let next = st
            .wal_gen
            .checked_add(1)
            .ok_or_else(|| corrupt("exhausted log generations"))?;
        let wal = start_wal(&self.opts, &self.dir, next).map_err(|e| self.poison(st, e))?;
        batch.put(WAL_KEY, &next.to_le_bytes());
        batch.put(META_SEQ, &sequence.to_le_bytes());
        self.commit(st, &batch)?;
        st.seq = sequence;
        st.buffer.clear();
        st.wal = wal;
        let older = std::mem::take(&mut st.wal_older);
        // The committed WAL pointer makes failed unlinks harmless; recovery ignores older logs.
        for gen in older.into_iter().chain([st.wal_gen]) {
            let _ = self.opts.kv.env.remove(&self.dir.join(wal_name(gen)));
        }
        st.wal_gen = next;
        st.wal_records = 0;
        for (col, key, stats) in written {
            if let Some(catalog) = st.catalog.get_mut(&col) {
                Arc::make_mut(catalog).insert(key, stats);
            }
        }
        st.buffered = 0;
        st.flushes += 1;
        Ok(())
    }

    /// The columns that `q` reads, with a flashkv snapshot that goes with the
    /// buffered points and the statistics copied here (taken together, under
    /// the lock: whoever changes the chunks does it under the lock too).
    fn targets(&self, q: &Query) -> Result<(Vec<Target>, flashkv::Snapshot)> {
        let mut guard = self.state.lock();
        let st = &mut *guard;
        st.healthy()?;
        let mut targets = Vec::new();
        for sid in st.index.lookup(&q.measurement, &q.filters) {
            let cols = st
                .cols
                .get(&sid)
                .ok_or_else(|| corrupt("indexed series has no columns"))?;
            let Some(&col) = cols.get(&q.field) else {
                continue;
            };
            let series = st
                .index
                .series(sid)
                .ok_or_else(|| corrupt("missing indexed series"))?
                .clone();
            let stored = st.stats_of(&self.kv, col)?;
            targets.push(Target {
                series,
                col,
                buffered: st.buffer.get(&col).cloned(),
                stored,
            });
        }
        Ok((targets, self.kv.snapshot()))
    }

    /// The chunks of one column that may hold points in the range of `q`,
    /// with their statistics, the buffered points last, as one more chunk.
    fn pieces(&self, target: Target, q: &Query) -> Vec<Piece> {
        let buckets = self.opts.partition.buckets(q.start, q.end);
        let mut pieces: Vec<Piece> = target
            .stored
            .range((*buckets.start(), 0)..=(*buckets.end(), u64::MAX))
            .filter(|(_, stats)| (stats.max_ts >= q.start) & (stats.min_ts < q.end))
            .map(|(&(bucket, seq), stats)| Piece {
                stats: stats.clone(),
                source: Source::Stored(bucket, seq),
            })
            .collect();
        let in_range = |stats: &ChunkStats| (stats.max_ts >= q.start) & (stats.min_ts < q.end);
        if let Some(buffered_data) = target.buffered {
            let buffered_chunk = Chunk::from_columns(buffered_data.ts, buffered_data.values);
            if let Some(stats) = buffered_chunk.stats().filter(in_range) {
                pieces.push(Piece {
                    stats,
                    source: Source::Buffered(buffered_chunk),
                });
            }
        }
        pieces
    }

    fn load(&self, snapshot: &flashkv::Snapshot, col: u64, piece: Piece) -> Result<Chunk> {
        match piece.source {
            Source::Buffered(chunk) => Ok(chunk),
            Source::Stored(bucket, seq) => self.chunk_at(snapshot, &data_key(col, bucket, seq)),
        }
    }

    /// The chunk stored under `key`, which is there if its statistics are.
    pub(crate) fn chunk_at(&self, snapshot: &flashkv::Snapshot, key: &[u8]) -> Result<Chunk> {
        let value = self.kv.get_at(key, snapshot)?;
        Chunk::decode(&value.ok_or_else(|| corrupt("chunk (it has statistics)"))?)
    }

    /// The points of the pieces in the range of `q`, sorted, the last write
    /// of a timestamp winning.
    fn points_of(&self, snapshot: &flashkv::Snapshot, col: u64, pieces: Vec<Piece>, q: &Query) -> Result<Points> {
        let mut points = Vec::new();
        for piece in pieces {
            points.extend(self.load(snapshot, col, piece)?.points());
        }
        Ok(normalize(points).into_iter().filter(|p| in_range(q, p)).collect())
    }

    /// The points of one column in `[q.start, q.end)` that `q` asks for, or
    /// its aggregate windows: the rows, as (timestamp, value).
    ///
    /// When no two chunks have a timestamp in common, nothing has to be
    /// sorted or dropped, and an aggregate or the latest point is made from
    /// the statistics of the chunks that are in the range and in one window,
    /// and from the points of the others only.
    fn evaluate_target(
        &self,
        snapshot: &flashkv::Snapshot,
        target: Target,
        q: &Query,
        budget: usize,
    ) -> Result<Vec<(i64, FieldValue)>> {
        if q.latest {
            return self.newest(snapshot, target, q);
        }
        let col = target.col;
        let pieces = self.pieces(target, q);
        // Chunks come in the order they were written, which is time order
        // when the points were written in time order.
        let in_order = pieces.windows(2).all(|w| w[0].stats.max_ts < w[1].stats.min_ts);
        let disjoint = in_order || agg::disjoint(pieces.iter().map(|p| (p.stats.min_ts, p.stats.max_ts)));
        if let Some(agg) = q.agg.filter(|_| disjoint) {
            let numbers: Option<Vec<Numbers>> = pieces.iter().map(|p| p.stats.numbers).collect();
            if let Some(numbers) = numbers {
                let mut ordered: Vec<(Piece, Numbers)> = pieces.into_iter().zip(numbers).collect();
                ordered.sort_by_key(|(p, _)| p.stats.min_ts);
                let mut aggregator = Aggregator::new(q, agg);
                for (piece, n) in ordered {
                    if aggregator.push_stats(&piece.stats, &n)? {
                        continue;
                    }
                    aggregator.push(&self.load(snapshot, col, piece)?)?;
                }
                return query::fill_windows(aggregator.finish(), q, budget);
            }
        }
        // The pieces are in the order they were written, which decides who
        // wins a timestamp.
        let points = self.points_of(snapshot, col, pieces, q)?;
        query::evaluate_within(&points, q, budget)
    }

    /// The newest point of a column in the range of `q`, as a list of at most
    /// one point. The chunks of a partition hold only timestamps of it, so
    /// the newest point is in the newest partition that has one in the range,
    /// and nothing older is looked at; and a chunk that lies in the range
    /// has its newest point in its statistics. A chunk of the same partition
    /// that was written later wins a tie, and the buffer wins over all.
    fn newest(&self, snapshot: &flashkv::Snapshot, target: Target, q: &Query) -> Result<Points> {
        let buckets = self.opts.partition.buckets(q.start, q.end);
        let chunks = target.stored.range((*buckets.start(), 0)..=(*buckets.end(), u64::MAX));
        let mut stored: Option<(i64, FieldValue)> = None;
        let mut bucket = None;
        for (&(b, seq), stats) in chunks.rev() {
            if stored.is_some() & (bucket != Some(b)) {
                break;
            }
            bucket = Some(b);
            let inside = (stats.min_ts >= q.start) & (stats.max_ts < q.end);
            let candidate = match stats.numbers.filter(|_| inside) {
                Some(n) => Some((stats.max_ts, n.last.value())),
                None if (stats.max_ts < q.start) | (stats.min_ts >= q.end) => None,
                None => newest_in(&self.chunk_at(snapshot, &data_key(target.col, b, seq))?, q),
            };
            // Later chunks come first: a point of the same timestamp is theirs.
            stored = match (stored, candidate) {
                (Some(old), Some(new)) if new.0 > old.0 => Some(new),
                (None, new) => new,
                (old, _) => old,
            };
        }
        // Of equal timestamps, the point that was written last is the newest.
        let buffered = target.buffered.and_then(|b| {
            let (i, &t) = (b.ts.iter().enumerate())
                .filter(|&(_, &t)| (t >= q.start) & (t < q.end))
                .max_by_key(|&(i, &t)| (t, i))?;
            Some((t, b.values.get(i)))
        });
        let newest = match (stored, buffered) {
            (Some(old), Some(new)) if new.0 < old.0 => Some(old),
            (old, new) => new.or(old),
        };
        Ok(newest.into_iter().collect())
    }

    /// Runs `q`: one row per point (raw) or per series and window (aggregate).
    /// The columns of the series are read on several threads when that pays,
    /// unless there is a fill, whose rows are counted over all the series.
    pub fn query(&self, q: &Query) -> Result<Vec<Row>> {
        q.validate()?;
        let (targets, snapshot) = self.targets(q)?;
        let mut rows = Vec::new();
        let max = self.opts.max_fill_rows;
        let evaluate = |target: Target, budget: usize| {
            let series = target.series.clone();
            self.evaluate_target(&snapshot, target, q, budget)
                .map(|points| (series, points))
        };
        // With a fill, a series has what the others left of the budget; so
        // the series go one at a time.
        if q.fill.is_some() {
            for target in targets {
                let (series, points) = evaluate(target, max.saturating_sub(rows.len()))?;
                push_rows(&mut rows, &series, points);
            }
        } else {
            let threads = par::threads_for(self.opts.threads);
            for outcome in par::map(threads, targets, |t| evaluate(t, max))? {
                let (series, points) = outcome?;
                push_rows(&mut rows, &series, points);
            }
        }
        Ok(rows)
    }

    /// Like [`Db::query`] then [`query::top_n`].
    pub fn top(&self, q: &Query, n: usize) -> Result<Vec<Row>> {
        Ok(query::top_n(self.query(q)?, n))
    }

    pub(crate) fn write_all(&self, points: &[Point]) -> Result<usize> {
        for batch in points.chunks(INGEST_BATCH) {
            self.write_points(batch)?;
        }
        Ok(points.len())
    }

    /// One `flows` point per flow (tags src/dst/sport/dport/proto; fields
    /// packets/bytes/duration_ns; timestamp = first packet).
    pub fn ingest_flows(&self, flows: &FlowTable) -> Result<usize> {
        self.write_all(&flow_points(flows))
    }

    /// One `traffic` point (packets/bytes) per timeline bucket.
    pub fn ingest_timeline(&self, timeline: &BTreeMap<u64, (u64, u64)>) -> Result<usize> {
        self.write_all(&timeline_points(timeline))
    }

    /// Flows and timeline of a parsed capture; returns the points written.
    pub fn ingest_capture(&self, stats: &ParseStats) -> Result<usize> {
        self.write_all(&capture_points(stats))
    }

    /// The ids of the columns of the series of `measurement`, or of every
    /// series without one.
    pub(crate) fn columns(&self, measurement: Option<&str>) -> Vec<u64> {
        let st = self.state.lock();
        let series = match measurement {
            Some(m) => st.index.lookup(m, &[]),
            None => st.cols.keys().copied().collect(),
        };
        series.iter().flat_map(|sid| st.cols[sid].values().copied()).collect()
    }

    pub fn measurements(&self) -> Vec<String> {
        self.state.lock().index.measurements()
    }

    /// The fields of `measurement` and their types (empty if unknown).
    pub fn fields(&self, measurement: &str) -> BTreeMap<String, FieldType> {
        let st = self.state.lock();
        let schema = st.schema.get(measurement);
        schema.map_or_else(BTreeMap::new, |known_fields| {
            known_fields
                .iter()
                .map(|(key, &field_type)| (key.clone(), field_type))
                .collect()
        })
    }

    /// Every point of the database as line protocol, one line per series
    /// and timestamp, which holds the fields that have a value then. Writing
    /// the text to an empty database gives one with the same data. The whole
    /// database is built in memory.
    pub fn dump(&self) -> Result<String> {
        self.state.lock().healthy()?;
        let mut points: BTreeMap<(String, i64), Point> = BTreeMap::new();
        for m in self.measurements() {
            for f in self.fields(&m).into_keys() {
                for row in self.query(&Query::new(&m, &f))? {
                    let key = (row.series.to_string(), row.ts);
                    let point = points.entry(key).or_insert_with(|| {
                        let mut p = Point::new(&m).at(row.ts);
                        p.tags = (*row.tags).clone();
                        p
                    });
                    point.fields.insert(f.clone(), row.value);
                }
            }
        }
        let mut text = String::new();
        for p in points.values() {
            lineproto::write_line(&mut text, p, p.timestamp);
            text.push('\n');
        }
        Ok(text)
    }

    pub fn tag_values(&self, measurement: &str, key: &str) -> BTreeSet<String> {
        self.state.lock().index.tag_values(measurement, key)
    }

    pub fn stats(&self) -> DbStats {
        let st = self.state.lock();
        DbStats {
            series: st.index.len(),
            columns: st.col_types.len(),
            buffered_points: st.buffered,
            wal_records: st.wal_records,
            flushes: st.flushes,
            compactions: self.compactions.load(Ordering::Relaxed),
            fast_writes: self.fast_writes.load(Ordering::Relaxed),
        }
    }

    /// Closes the store; buffered points stay in the WAL and are replayed.
    pub fn close(self) -> Result<()> {
        {
            let mut guard = self.state.lock();
            guard.healthy()?;
            guard.wal.sync()?;
        }
        Ok(self.kv.close()?)
    }
}
