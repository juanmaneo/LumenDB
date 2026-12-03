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

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;
    use std::sync::mpsc;

    /// The Linux error of a thread that the operating system refuses to start.
    const EAGAIN: i32 = 11;
    /// Marks the child process that runs a test with its thread limit lowered.
    const CHILD: &str = "LUMEN_PAR_CHILD";
    /// Bounds the wait for a worker, so that a worker which never starts fails the test rather than hanging it.
    const WORKER_START: Duration = Duration::from_secs(30);

    /// Not a literal, so that the panic below happens at run time.
    fn deliberate_failure() -> std::result::Result<(), &'static str> {
        Err("the worker panics on purpose")
    }

    /// Work that outlasts `WORTH`, so that the rest of the items are worth a second thread.
    /// A sleep lasts at least its duration, so the decision does not depend on the machine.
    fn first_item_is_slow(item: u8) {
        if item == 0 {
            thread::sleep(WORTH);
        }
    }

    /// What the work of a test does, so that every test goes through the one
    /// closure below: `map` is generic over its closure, and a path that only
    /// one closure takes is missed by the others.
    #[derive(Clone, Copy)]
    enum Policy {
        /// Every item is quick, so no thread is worth starting.
        Quick,
        /// The first item is slow, the rest is shared with a worker.
        Shared,
        /// As `Shared`, and the worker panics on its item.
        WorkerPanics,
    }

    fn run(threads: usize, policy: Policy) -> Result<Vec<u8>> {
        let main = thread::current().id();
        let (signal, worker_started) = mpsc::channel::<()>();
        let worker_started = Mutex::new(worker_started);
        let caller_waited = OnceLock::new();
        map(threads, vec![0_u8, 1, 2], |item| {
            if !matches!(policy, Policy::Quick) {
                first_item_is_slow(item);
            }
            if matches!(policy, Policy::WorkerPanics) && item != 0 {
                if thread::current().id() == main {
                    // The caller takes an item only once a worker has started on one, so the worker is the one that panics.
                    caller_waited.get_or_init(|| {
                        worker_started
                            .lock()
                            .recv_timeout(WORKER_START)
                            .expect("a worker starts on an item")
                    });
                } else {
                    signal.send(()).expect("the caller is waiting for the worker");
                    deliberate_failure().expect("a deliberate worker panic");
                }
            }
            item
        })
    }

    #[test]
    fn quick_items_are_done_on_the_calling_thread() {
        let result = run(2, Policy::Quick);
        assert!(matches!(&result, Ok(items) if items == &[0, 1, 2]), "{result:?}");
    }

    #[test]
    fn the_rest_is_done_here_when_no_thread_is_allowed() {
        let result = run(1, Policy::Shared);
        assert!(matches!(&result, Ok(items) if items == &[0, 1, 2]), "{result:?}");
    }

    #[test]
    fn the_rest_is_shared_with_a_worker_in_order() {
        let result = run(2, Policy::Shared);
        assert!(matches!(&result, Ok(items) if items == &[0, 1, 2]), "{result:?}");
    }

    #[test]
    fn a_panic_on_a_worker_is_an_error() {
        let result = run(2, Policy::WorkerPanics);
        assert!(
            matches!(result, Err(Error::WorkerPanic("parallel"))),
            "a panic on a worker must be reported as an error: {result:?}"
        );
    }

    #[test]
    fn a_worker_the_system_refuses_to_start_is_an_error() {
        if std::env::var_os(CHILD).is_none() {
            return in_child("par::tests::a_worker_the_system_refuses_to_start_is_an_error");
        }
        // Lowered in this child only, so the next thread it starts is refused with EAGAIN.
        prlimit("--nproc=1");
        let result = run(2, Policy::Shared);
        assert!(
            matches!(&result, Err(Error::Kv(flashkv::Error::Io(io))) if io.raw_os_error() == Some(EAGAIN)),
            "a worker that cannot start must be reported: {result:?}"
        );
    }

    /// Runs the test `name` of this binary in a child process, and checks that it passed.
    fn in_child(name: &str) {
        let exe = std::env::current_exe().expect("the test binary has a path");
        let output = Command::new(exe)
            .args(["--exact", name, "--nocapture", "--test-threads=1"])
            .env(CHILD, "1")
            .output()
            .expect("the test binary runs");
        assert!(
            output.status.success(),
            "{name} failed in its child process:\n{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn prlimit(limit: &str) {
        let status = Command::new("prlimit")
            .arg(format!("--pid={}", std::process::id()))
            .arg(limit)
            .status()
            .expect("prlimit (util-linux) runs");
        assert!(status.success(), "prlimit must lower the limit {limit}");
    }
}
