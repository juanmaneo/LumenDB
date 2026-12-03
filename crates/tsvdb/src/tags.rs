//! Series index: measurement + tag set → series id, plus an inverted index
//! (measurement, tag key, tag value) → series ids for tag predicates
//! (InfluxDB's TSI, in memory and rebuilt from flashkv at open).

use crate::error::Result;
use crate::lineproto::{escape, KEY_SPECIALS, MEASUREMENT_SPECIALS};
use flashkv::codec::Decoder;
use flashkv::varint::{put_len_prefixed, put_uvarint64};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Series {
    pub id: u64,
    pub measurement: String,
    /// Shared with the rows of a query.
    pub tags: Arc<BTreeMap<String, String>>,
    /// The canonical key, e.g. `cpu,host=a,region=eu`.
    pub key: Arc<str>,
}

impl Series {
    pub fn new(id: u64, measurement: String, tags: BTreeMap<String, String>) -> Series {
        let key = series_key(&measurement, &tags).into();
        Series {
            id,
            measurement,
            tags: Arc::new(tags),
            key,
        }
    }

    /// Canonical series key, e.g. `cpu,host=a,region=eu`.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Persistent form (the id is stored by the caller, in the key).
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&self.id.to_le_bytes());
        put_len_prefixed(&mut out, self.measurement.as_bytes());
        put_uvarint64(&mut out, self.tags.len() as u64);
        for (k, v) in &*self.tags {
            put_len_prefixed(&mut out, k.as_bytes());
            put_len_prefixed(&mut out, v.as_bytes());
        }
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Series> {
        let mut d = Decoder::new(buf);
        let id = d.u64();
        let measurement = String::from_utf8_lossy(d.lp()).into_owned();
        let n = d.varint().min(d.remaining() as u64);
        let mut tags = BTreeMap::new();
        for _ in 0..n {
            let k = String::from_utf8_lossy(d.lp()).into_owned();
            let v = String::from_utf8_lossy(d.lp()).into_owned();
            tags.insert(k, v);
        }
        d.finish("series entry")?;
        Ok(Series::new(id, measurement, tags))
    }
}

/// Canonical (line-protocol escaped, tags sorted) series key.
pub fn series_key(measurement: &str, tags: &BTreeMap<String, String>) -> String {
    let mut s = escape(measurement, MEASUREMENT_SPECIALS);
    for (k, v) in tags {
        s.push(',');
        s.push_str(&escape(k, KEY_SPECIALS));
        s.push('=');
        s.push_str(&escape(v, KEY_SPECIALS));
    }
    s
}

type Posting = (String, String, String);

#[derive(Default, Debug)]
pub struct SeriesIndex {
    by_key: HashMap<String, u64>,
    series: HashMap<u64, Arc<Series>>,
    by_measurement: BTreeMap<String, BTreeMap<u64, Arc<Series>>>,
    postings: HashMap<Posting, BTreeMap<u64, Arc<Series>>>,
    next_id: u64,
}

impl SeriesIndex {
    pub fn new() -> Self {
        SeriesIndex::default()
    }

    pub fn len(&self) -> usize {
        self.series.len()
    }

    pub fn is_empty(&self) -> bool {
        self.series.is_empty()
    }

    pub fn get(&self, key: &str) -> Option<u64> {
        self.by_key.get(key).copied()
    }

    pub fn series(&self, id: u64) -> Option<&Arc<Series>> {
        self.series.get(&id)
    }

    pub(crate) fn next_id(&self) -> u64 {
        self.next_id
    }

    /// Id of the series, creating it if needed; `true` when it is new.
    pub fn insert(&mut self, measurement: &str, tags: &BTreeMap<String, String>) -> (u64, bool) {
        match self.get(&series_key(measurement, tags)) {
            Some(id) => (id, false),
            None => {
                let id = self.next_id;
                self.restore(Series::new(id, measurement.to_string(), tags.clone()));
                (id, true)
            }
        }
    }

    /// Adds a series with a known id (index rebuild at open).
    pub fn restore(&mut self, s: Series) {
        self.next_id = self.next_id.max(s.id.saturating_add(1));
        self.by_key.insert(s.key().to_string(), s.id);
        let id = s.id;
        let s = Arc::new(s);
        self.by_measurement
            .entry(s.measurement.clone())
            .or_default()
            .insert(id, Arc::clone(&s));
        for (k, v) in &*s.tags {
            self.postings
                .entry((s.measurement.clone(), k.clone(), v.clone()))
                .or_default()
                .insert(id, Arc::clone(&s));
        }
        self.series.insert(id, s);
    }

    /// Series of `measurement` matching every `tag = value` filter, by id.
    pub fn lookup(&self, measurement: &str, filters: &[(String, String)]) -> Vec<Arc<Series>> {
        let mut acc = self
            .by_measurement
            .get(measurement)
            .map_or_else(BTreeMap::new, Clone::clone);
        for (k, v) in filters {
            let key = (measurement.to_string(), k.clone(), v.clone());
            acc = self.postings.get(&key).map_or_else(BTreeMap::new, |p| {
                acc.into_iter().filter(|(id, _)| p.contains_key(id)).collect()
            });
        }
        acc.into_values().collect()
    }

    pub fn measurements(&self) -> Vec<String> {
        self.by_measurement.keys().cloned().collect()
    }

    /// Distinct values of tag `key` in `measurement` (SHOW TAG VALUES).
    pub fn tag_values(&self, measurement: &str, key: &str) -> BTreeSet<String> {
        self.lookup(measurement, &[])
            .into_iter()
            .filter_map(|series| series.tags.get(key).cloned())
            .collect()
    }
}
