//! A database written the fast way and a reference written with the line
//! protocol parser and `write_points`, for tests that compare the two. Each
//! test binary includes this file on its own, so every helper here is used by
//! all of them.

use crate::scratch::{opts, Scratch};
use lumen_tsvdb::{lineproto, Db};

/// The database that takes the fast path, and the reference, with the
/// directories they live in.
pub struct Pair {
    pub fast: Db,
    slow: Db,
    _dirs: (Scratch, Scratch),
}

impl Pair {
    pub fn open(name: &str) -> Pair {
        let dirs = (
            Scratch::new(&format!("{name}-fast")),
            Scratch::new(&format!("{name}-slow")),
        );
        let fast = Db::open(dirs.0.path(), opts()).expect("open the fast database");
        let slow = Db::open(dirs.1.path(), opts()).expect("open the reference database");
        Pair {
            fast,
            slow,
            _dirs: dirs,
        }
    }

    /// Writes `text` both ways: both must succeed, or both must fail with the
    /// same message, and the stored data must be the same afterwards.
    pub fn write(&self, text: &str) {
        let got = self.fast.write_lines(text).map(|_| ()).map_err(|e| e.to_string());
        let want = lineproto::parse(text)
            .and_then(|points| self.slow.write_points(&points))
            .map_err(|e| e.to_string());
        assert_eq!(got, want, "{text:?}");
    }

    pub fn assert_same(&self, what: &str) {
        let fast = self.fast.dump().expect("dump the fast database");
        let slow = self.slow.dump().expect("dump the reference database");
        assert_eq!(fast, slow, "{what}");
    }
}
