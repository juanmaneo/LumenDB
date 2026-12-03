//! The write buffer: the acknowledged points that are not in a chunk yet, by
//! column. Each column keeps its values in a vector of its own type, so that
//! a flush can encode them borrowed and an append never has to match a value
//! against a column of another type. The type of a column is fixed by the
//! schema before its points get here, so a column lives in one map only.

use crate::batch::ColumnPoints;
use crate::chunk::{Column, ColumnRef};
use crate::hash::ColumnMap;
use std::collections::hash_map::Entry;
use std::collections::HashMap;

#[derive(Default)]
struct Points<V> {
    ts: Vec<i64>,
    values: Vec<V>,
}

impl<V> Points<V> {
    fn view<'a>(&'a self, wrap: fn(&'a [V]) -> ColumnRef<'a>) -> (&'a [i64], ColumnRef<'a>) {
        (&self.ts, wrap(&self.values))
    }
}

#[derive(Default)]
pub(crate) struct Buffer {
    floats: ColumnMap<Points<f64>>,
    ints: ColumnMap<Points<i64>>,
    uints: ColumnMap<Points<u64>>,
    bools: ColumnMap<Points<bool>>,
    strs: ColumnMap<Points<String>>,
}

impl Buffer {
    /// The number of columns that have points.
    pub fn len(&self) -> usize {
        self.floats.len() + self.ints.len() + self.uints.len() + self.bools.len() + self.strs.len()
    }

    /// The number of points of column `col`, if it has any.
    pub fn points_of(&self, col: u64) -> Option<usize> {
        self.lookup(col).map(|(ts, _)| ts.len())
    }

    /// Every column that has points, with its timestamps and values.
    pub fn columns(&self) -> Vec<(u64, &[i64], ColumnRef<'_>)> {
        iter(&self.floats, ColumnRef::Float)
            .chain(iter(&self.ints, ColumnRef::Int))
            .chain(iter(&self.uints, ColumnRef::UInt))
            .chain(iter(&self.bools, ColumnRef::Bool))
            .chain(iter(&self.strs, ColumnRef::Str))
            .collect()
    }

    /// A copy of the points of column `col`, if it has any.
    pub fn get(&self, col: u64) -> Option<ColumnPoints> {
        self.lookup(col).map(|(ts, values)| ColumnPoints {
            ts: ts.to_vec(),
            values: values.to_column(),
        })
    }

    /// Adds the points of `col`, which are newer than the ones held. A column
    /// that is new reserves `room` points so that it is not grown point by
    /// point.
    pub fn append(&mut self, col: u64, points: ColumnPoints, room: usize) {
        let ColumnPoints { ts, values } = points;
        match values {
            Column::Float(v) => append_to(&mut self.floats, col, Points { ts, values: v }, room),
            Column::Int(v) => append_to(&mut self.ints, col, Points { ts, values: v }, room),
            Column::UInt(v) => append_to(&mut self.uints, col, Points { ts, values: v }, room),
            Column::Bool(v) => append_to(&mut self.bools, col, Points { ts, values: v }, room),
            Column::Str(v) => append_to(&mut self.strs, col, Points { ts, values: v }, room),
        }
    }

    /// Cuts every column back to the length it had in `lengths`: a column
    /// that is not there keeps its points, a column recorded as absent is
    /// dropped.
    pub fn rollback(&mut self, lengths: &HashMap<u64, Option<usize>>) {
        retain_to(&mut self.floats, lengths);
        retain_to(&mut self.ints, lengths);
        retain_to(&mut self.uints, lengths);
        retain_to(&mut self.bools, lengths);
        retain_to(&mut self.strs, lengths);
    }

    pub fn clear(&mut self) {
        self.floats.clear();
        self.ints.clear();
        self.uints.clear();
        self.bools.clear();
        self.strs.clear();
    }

    fn lookup(&self, col: u64) -> Option<(&[i64], ColumnRef<'_>)> {
        self.floats
            .get(&col)
            .map(|p| p.view(ColumnRef::Float))
            .or_else(|| self.ints.get(&col).map(|p| p.view(ColumnRef::Int)))
            .or_else(|| self.uints.get(&col).map(|p| p.view(ColumnRef::UInt)))
            .or_else(|| self.bools.get(&col).map(|p| p.view(ColumnRef::Bool)))
            .or_else(|| self.strs.get(&col).map(|p| p.view(ColumnRef::Str)))
    }
}

fn iter<'a, V>(
    map: &'a ColumnMap<Points<V>>,
    wrap: fn(&'a [V]) -> ColumnRef<'a>,
) -> impl Iterator<Item = (u64, &'a [i64], ColumnRef<'a>)> {
    map.iter().map(move |(&col, points)| {
        let (ts, values) = points.view(wrap);
        (col, ts, values)
    })
}

fn append_to<V>(map: &mut ColumnMap<Points<V>>, col: u64, mut points: Points<V>, room: usize) {
    match map.entry(col) {
        Entry::Occupied(mut held) => {
            let slot = held.get_mut();
            slot.ts.extend(points.ts);
            slot.values.extend(points.values);
        }
        Entry::Vacant(free) => {
            points.ts.reserve(room.saturating_sub(points.ts.len()));
            points.values.reserve(room.saturating_sub(points.values.len()));
            free.insert(points);
        }
    }
}

fn retain_to<V>(map: &mut ColumnMap<Points<V>>, lengths: &HashMap<u64, Option<usize>>) {
    map.retain(|col, points| match lengths.get(col) {
        Some(Some(len)) => {
            points.ts.truncate(*len);
            points.values.truncate(*len);
            true
        }
        Some(None) => false,
        None => true,
    });
}
