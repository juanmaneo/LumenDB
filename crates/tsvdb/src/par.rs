//! Running the same work on many items, on scoped threads of std when that
//! pays: starting a thread costs tens of microseconds, and the work on an
//! item (a column of a query) may be a fraction of one.

use crate::error::{Error, Result};
use parking_lot::Mutex;
use std::any::Any;
use std::sync::OnceLock;
use std::thread;
use std::time::{Duration, Instant};

/// How long the items are worked on, one after the other, before it is
/// decided whether the rest is worth threads.
const PROBE: Duration = Duration::from_micros(150);

/// The time that the rest of the items must be estimated to take to be worth
/// a thread more.
const WORTH: Duration = Duration::from_micros(800);

/// The most threads to use when `limit` is the limit asked for (0: as many
/// as there are cores).
pub(crate) fn threads_for(limit: usize) -> usize {
    // (Asking is not free: it reads the limits of the cgroup.)
    static CORES: OnceLock<usize> = OnceLock::new();
    let cores = *CORES.get_or_init(|| thread::available_parallelism().map_or(1, usize::from));
    [limit, cores][usize::from(limit == 0)]
}

/// `f` of every item, in the order of the items. The first ones are done on
/// this thread, and measured; if the rest is going to take long enough, it is
/// shared between up to `threads` threads (this one is one of them), each
/// taking the next item when it is free. A panic on this thread unwinds as it
/// does anywhere; a panic on a worker is an error, since the worker is joined here.
pub(crate) fn map<T: Send, R: Send>(threads: usize, input: Vec<T>, f: impl Fn(T) -> R + Sync) -> Result<Vec<R>> {
    let mut items = input.into_iter().enumerate();
    let mut done = Vec::with_capacity(items.len());
    let start = Instant::now();
    while start.elapsed() < PROBE {
        let Some((i, item)) = items.next() else { break };
        done.push((i, f(item)));
    }
    // (Saturating: a count beyond u32::MAX only makes the estimate a little coarser.)
    let measured = u32::try_from(done.len().max(1)).unwrap_or(u32::MAX);
    let per_item = start.elapsed() / measured;
    let worker_count = workers(per_item, items.len(), threads);
    if worker_count < 2 {
        done.extend(items.map(|(i, item)| (i, f(item))));
    } else {
        let queue = Mutex::new(items);
        let work = || {
            let mut mine = Vec::new();
            loop {
                // (The lock is held to take an item, not to work on it.)
                let next = queue.lock().next();
                let Some((i, item)) = next else { break };
                mine.push((i, f(item)));
            }
            mine
        };
        let completed = thread::scope(|scope| -> Result<Vec<_>> {
            let mut handles = Vec::new();
            let mut spawn_error = None;
            for _ in 1..worker_count {
                match thread::Builder::new().spawn_scoped(scope, work) {
                    Ok(handle) => handles.push(handle),
                    Err(error) => {
                        spawn_error = Some(error);
                        break;
                    }
                }
            }
            let local = work();
            // Join every worker before returning an error: scope must never
            // implicitly re-panic for an unjoined, failed worker.
            let joined: Vec<_> = handles
                .into_iter()
                .map(|handle| handle.join().map_err(worker_panicked))
                .collect();
            let mut results = joined.into_iter().collect::<Result<Vec<_>>>()?;
            if let Some(error) = spawn_error {
                return Err(error.into());
            }
            results.push(local);
            Ok(results)
        })?;
        done.extend(completed.into_iter().flatten());
    }
    done.sort_unstable_by_key(|d| d.0);
    Ok(done.into_iter().map(|d| d.1).collect())
}

/// Not generic, so that its one region is covered by any query that panics on
/// a worker, whatever the item and result types of `map`.
fn worker_panicked(_payload: Box<dyn Any + Send>) -> Error {
    Error::WorkerPanic("parallel")
}

/// How many threads (this one included) should share `left` items that are
/// measured to take `per_item` each: one for every WORTH of work, at most
/// `threads`, and not more than there are items.
fn workers(per_item: Duration, left: usize, threads: usize) -> usize {
    // (Saturating, as in `map_inner`: an estimate for more items than u32::MAX is still huge.)
    let remaining = u32::try_from(left).unwrap_or(u32::MAX);
    let estimate = per_item.saturating_mul(remaining);
    let worthwhile = usize::try_from(estimate.as_micros() / WORTH.as_micros()).unwrap_or(usize::MAX);
    worthwhile.min(threads).min(left)
}
