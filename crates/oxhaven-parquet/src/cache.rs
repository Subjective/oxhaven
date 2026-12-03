//! The decoded column chunks that tables read from Parquet keep, within a budget of bytes
//! for the whole process.
//!
//! A location remembers each column chunk it decoded through a weak reference only; what
//! keeps a decoded chunk alive between two reads is its entry here. When the entries hold
//! more than [`BUDGET`] bytes, the least recently used go first, so a table that reads more
//! than the budget decodes again what it reads again, and a table that is dropped takes its
//! entries with it ([`forget`]). The order of eviction is the order of use, which does not
//! depend on timing: a read that decodes several chunks at once records them in the order
//! of their rows.
//!
//! No Java counterpart in structure: Java keeps the pages it decoded behind soft references
//! (`io.deephaven.parquet.table.pagestore.PageCache`, an
//! `io.deephaven.util.datastructures.intrusive.IntrusiveSoftLRU` of at most
//! `ParquetColumnLocation.maxPageCacheSize` pages for each column), which the JVM clears
//! when its heap runs short. There is no heap to run short here, so the bound is in bytes
//! (`docs/STORAGE.md`, decision 1).

use arrow::array::{Array, ArrayRef};
use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};

/// How many bytes of decoded values all the Parquet tables of the process keep between
/// reads: 512 MiB.
pub(crate) const BUDGET: usize = 512 << 20;

/// A column chunk: the location that decoded it, and the cell of that location.
pub(crate) type Key = (u64, usize);

/// Decoded arrays by key, and the order in which they were last used.
pub(crate) struct Lru {
    budget: usize,
    held: usize,
    clock: u64,
    entries: BTreeMap<Key, Entry>,
    /// The key of each entry by the time it was last used.
    used: BTreeMap<u64, Key>,
}

struct Entry {
    used: u64,
    bytes: usize,
    values: ArrayRef,
}

impl Lru {
    pub(crate) const fn new(budget: usize) -> Self {
        Self {
            budget,
            held: 0,
            clock: 0,
            entries: BTreeMap::new(),
            used: BTreeMap::new(),
        }
    }

    /// Keeps `values` as the decoded chunk `key`, or marks it used now if it is kept
    /// already, and evicts the least recently used entries while they hold more than the
    /// budget: perhaps this one too, if it alone is larger. Answers the arrays evicted, to
    /// be dropped once the lock is released.
    pub(crate) fn keep(&mut self, key: Key, values: &ArrayRef) -> Vec<ArrayRef> {
        self.clock += 1;
        let now = self.clock;
        match self.entries.get_mut(&key) {
            Some(entry) => {
                self.used.remove(&entry.used);
                entry.used = now;
            }
            None => {
                let bytes = values.get_array_memory_size();
                self.held += bytes;
                let values = values.clone();
                self.entries.insert(
                    key,
                    Entry {
                        used: now,
                        bytes,
                        values,
                    },
                );
            }
        }
        self.used.insert(now, key);
        let mut evicted = Vec::new();
        while self.held > self.budget {
            let Some((_, oldest)) = self.used.pop_first() else {
                break;
            };
            let entry = self
                .entries
                .remove(&oldest)
                .expect("every use is of an entry");
            self.held -= entry.bytes;
            evicted.push(entry.values);
        }
        evicted
    }

    /// Removes every entry of the location `location`, and answers their arrays.
    pub(crate) fn forget(&mut self, location: u64) -> Vec<ArrayRef> {
        let keys: Vec<Key> = self
            .entries
            .range((location, 0)..=(location, usize::MAX))
            .map(|(key, _)| *key)
            .collect();
        let mut forgotten = Vec::with_capacity(keys.len());
        for key in keys {
            let entry = self.entries.remove(&key).expect("the key was just listed");
            self.used.remove(&entry.used);
            self.held -= entry.bytes;
            forgotten.push(entry.values);
        }
        forgotten
    }

    /// The bytes the entries of `location` hold.
    #[cfg(test)]
    pub(crate) fn held_by(&self, location: u64) -> usize {
        let entries = self.entries.range((location, 0)..=(location, usize::MAX));
        entries.map(|(_, entry)| entry.bytes).sum()
    }

    /// The keys of the entries, least recently used first.
    #[cfg(test)]
    pub(crate) fn order(&self) -> Vec<Key> {
        self.used.values().copied().collect()
    }
}

static DECODED: Mutex<Lru> = Mutex::new(Lru::new(BUDGET));

/// [`Lru::keep`] on the entries of the process.
pub(crate) fn keep(key: Key, values: &ArrayRef) {
    let evicted = DECODED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .keep(key, values);
    drop(evicted);
}

/// [`Lru::forget`] on the entries of the process.
pub(crate) fn forget(location: u64) {
    let forgotten = DECODED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .forget(location);
    drop(forgotten);
}

/// [`Lru::held_by`] on the entries of the process.
#[cfg(test)]
pub(crate) fn held_by(location: u64) -> usize {
    DECODED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .held_by(location)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use std::sync::Arc;

    fn values(rows: usize) -> ArrayRef {
        Arc::new(Int64Array::from_iter_values(0..rows as i64))
    }

    #[test]
    fn the_least_recently_used_go_first_when_over_the_budget() {
        let one = values(100).get_array_memory_size();
        let mut lru = Lru::new(3 * one);
        lru.keep((1, 0), &values(100));
        lru.keep((1, 1), &values(100));
        lru.keep((2, 0), &values(100));
        assert_eq!(lru.order(), [(1, 0), (1, 1), (2, 0)]);
        // a use moves an entry to the end without adding its bytes again
        assert!(lru.keep((1, 0), &values(100)).is_empty());
        assert_eq!(lru.order(), [(1, 1), (2, 0), (1, 0)]);
        // a fourth evicts the one used longest ago
        let evicted = lru.keep((3, 0), &values(100));
        assert_eq!(evicted.len(), 1);
        assert_eq!(lru.order(), [(2, 0), (1, 0), (3, 0)]);
        assert_eq!(lru.held_by(1) + lru.held_by(2) + lru.held_by(3), 3 * one);
        // one larger than the budget is not kept, and evicts everything before it
        let evicted = lru.keep((4, 0), &values(1000));
        assert_eq!(evicted.len(), 4);
        assert!(lru.order().is_empty());
        assert_eq!(lru.held, 0);
    }

    #[test]
    fn a_location_that_is_dropped_takes_its_entries() {
        let mut lru = Lru::new(usize::MAX);
        lru.keep((1, 0), &values(10));
        lru.keep((2, 0), &values(10));
        lru.keep((1, 5), &values(10));
        assert_eq!(lru.forget(1).len(), 2);
        assert_eq!(lru.order(), [(2, 0)]);
        assert_eq!(lru.held_by(1), 0);
        assert_eq!(lru.held, values(10).get_array_memory_size());
    }
}
