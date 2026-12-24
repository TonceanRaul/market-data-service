//! Safe wrapper of the C++ order book. Independent of the engine thread.

use std::ptr::NonNull;

use crate::ffi;

pub use ffi::{BookTop, Level, BOOK_TOP};

/// Why a book cannot be used any more. It stays unusable until the next [`Book::load`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BookError {
    NotLoaded,
    /// At least one change is missing.
    Gap,
    Malformed,
    /// The best bid is not below the best ask.
    Crossed,
    /// The price moved beyond the levels in the snapshot.
    OutOfRange,
}

impl BookError {
    pub const ALL: [Self; 5] = [
        Self::NotLoaded,
        Self::Gap,
        Self::Malformed,
        Self::Crossed,
        Self::OutOfRange,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::NotLoaded => "not_loaded",
            Self::Gap => "gap",
            Self::Malformed => "malformed",
            Self::Crossed => "crossed",
            Self::OutOfRange => "out_of_range",
        }
    }
}
impl std::fmt::Display for BookError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "order book: {}", self.name())
    }
}
impl std::error::Error for BookError {}

/// One instrument's order book, fed with Binance's own JSON messages.
pub struct Book(NonNull<ffi::MdBook>);
// SAFETY: the C++ object has no thread affinity, and every change needs &mut self.
unsafe impl Send for Book {}

impl Book {
    pub fn new() -> Self {
        // SAFETY: no arguments; null means out of memory.
        Self(NonNull::new(unsafe { ffi::md_book_new() }).expect("out of memory"))
    }

    /// Replaces the book with a snapshot that was requested with this `limit` of levels per side.
    pub fn load(&mut self, json: &str, limit: usize) -> Result<(), BookError> {
        // SAFETY: a valid book, and pointer and length describe `json`.
        check(unsafe { ffi::md_book_load(self.0.as_ptr(), json.as_ptr(), json.len(), limit) }).map(|_| ())
    }

    /// Applies one update. `false`: the snapshot already contained it.
    pub fn apply(&mut self, json: &str) -> Result<bool, BookError> {
        // SAFETY: as in load.
        check(unsafe { ffi::md_book_apply(self.0.as_ptr(), json.as_ptr(), json.len()) })
    }

    /// The best levels, or `None` while the book is not valid.
    pub fn top(&self) -> Option<BookTop> {
        let mut top = BookTop::default();
        // SAFETY: a valid book and a valid out-pointer.
        (unsafe { ffi::md_book_get(self.0.as_ptr(), &mut top) } == ffi::BOOK_OK).then_some(top)
    }
}

impl Default for Book {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for Book {
    fn drop(&mut self) {
        // SAFETY: created by md_book_new, and freed only here.
        unsafe { ffi::md_book_free(self.0.as_ptr()) }
    }
}

fn check(code: std::ffi::c_int) -> Result<bool, BookError> {
    match code {
        ffi::BOOK_OK => Ok(true),
        ffi::BOOK_OLD => Ok(false),
        ffi::BOOK_NOT_LOADED => Err(BookError::NotLoaded),
        ffi::BOOK_GAP => Err(BookError::Gap),
        ffi::BOOK_CROSSED => Err(BookError::Crossed),
        ffi::BOOK_OUT_OF_RANGE => Err(BookError::OutOfRange),
        _ => Err(BookError::Malformed),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_book_through_the_ffi() {
        let mut b = Book::new();
        assert_eq!(b.top(), None);
        assert_eq!(b.apply("{}"), Err(BookError::NotLoaded));
        let snapshot =
            r#"{"result":{"lastUpdateId":7,"bids":[["1.5","2"],["1.4","1"]],"asks":[["1.6","3"]]}}"#;
        b.load(snapshot, 100).unwrap();
        let update = |first, last, bids| {
            format!(r#"{{"e":"depthUpdate","E":5,"s":"X","U":{first},"u":{last},"b":{bids},"a":[]}}"#)
        };
        assert_eq!(b.apply(&update(6, 7, "[]")), Ok(false));
        assert_eq!(b.apply(&update(8, 9, r#"[["1.55","4"]]"#)), Ok(true));
        let top = b.top().unwrap();
        // Every field lands where it should: this catches a layout mismatch with engine.h.
        let level = |px, qty| Level { px, qty };
        assert_eq!((top.update_id, top.exchange_ts_ns), (9, 5_000_000));
        assert_eq!(
            top.bids(),
            [
                level(155_000_000, 400_000_000),
                level(150_000_000, 200_000_000),
                level(140_000_000, 100_000_000)
            ]
        );
        assert_eq!(top.asks(), [level(160_000_000, 300_000_000)]);
        assert_eq!(b.apply(&update(11, 12, "[]")), Err(BookError::Gap));
        assert_eq!(b.top(), None);
    }
}
