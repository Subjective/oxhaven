//! The places of a writable column's values while every key from 0 up to its length has one,
//! as an append-only or a blink table's columns have: a list of pieces of the written arrays,
//! not one slot per key.
//!
//! A write of a range of keys that starts at or before the length replaces the pieces it
//! covers and adds one; cutting off the keys at the end shortens the list. Previous values
//! are the list as the cycle began, kept whole: for rows appended in the cycle nothing is
//! recorded, and a key at or past the old length reads as having had no value.

use crate::writable::{Run, Slot, NULL_SLOT};
use oxhaven_contracts::rowset::{RowKey, RowSet};

/// Keys `key..key + len` hold the values `index..index + len` of the written array `batch`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct Piece {
    pub(crate) key: u64,
    pub(crate) batch: u32,
    pub(crate) index: u32,
    pub(crate) len: u32,
}

impl Piece {
    fn end(&self) -> u64 {
        self.key + u64::from(self.len)
    }

    /// The part of this piece from key `from` on; `from` is within it.
    fn rest_from(&self, from: u64) -> Piece {
        let skipped = (from - self.key) as u32;
        Piece {
            key: from,
            batch: self.batch,
            index: self.index + skipped,
            len: self.len - skipped,
        }
    }
}

/// The values of keys `0..len`, every one of them set, as pieces in key order that cover
/// the keys without gaps.
#[derive(Clone, Default, PartialEq, Eq, Debug)]
pub(crate) struct Pieces {
    list: Vec<Piece>,
    len: u64,
}

impl Pieces {
    /// One piece of `len` values of `batch` from index 0, or nothing for none.
    pub(crate) fn whole(batch: u32, len: u32) -> Self {
        let mut pieces = Self::default();
        pieces.put(0, batch, len);
        pieces
    }

    /// The number of keys, all of which have a value.
    pub(crate) fn len(&self) -> u64 {
        self.len
    }

    pub(crate) fn pieces(&self) -> &[Piece] {
        &self.list
    }

    /// Renumbers the batches the pieces name: batch `b` becomes `renumbered[b]`.
    pub(crate) fn renumber(&mut self, renumbered: &[u32]) {
        for piece in &mut self.list {
            piece.batch = renumbered[piece.batch as usize];
        }
    }

    /// The index of the piece that holds `key`, which is below the length, searching from
    /// the piece at `from` on.
    fn find_from(&self, from: usize, key: u64) -> usize {
        let mut at = from;
        while self.list[at].end() <= key {
            at += 1;
        }
        at
    }

    /// The slot of `key`; [`NULL_SLOT`] for a key without a value.
    pub(crate) fn slot(&self, key: RowKey) -> Slot {
        let Some(key) = u64::try_from(key).ok().filter(|key| *key < self.len) else {
            return NULL_SLOT;
        };
        let at = self.list.partition_point(|piece| piece.key <= key) - 1;
        let piece = self.list[at];
        (piece.batch, piece.index + (key - piece.key) as u32)
    }

    /// The slot of each key of `rows`, in key order.
    pub(crate) fn slots_of(&self, rows: &RowSet) -> Vec<Slot> {
        let mut slots = Vec::with_capacity(rows.size() as usize);
        let mut at = 0;
        for range in rows.ranges() {
            let (mut first, last) = (range.first() as u64, range.last() as u64);
            while first <= last {
                if first >= self.len {
                    slots.resize(slots.len() + (last - first + 1) as usize, NULL_SLOT);
                    break;
                }
                at = self.find_from(at, first);
                let piece = self.list[at];
                let end = (piece.end() - 1).min(last);
                let index = piece.index + (first - piece.key) as u32;
                slots.extend((0..=(end - first) as u32).map(|i| (piece.batch, index + i)));
                first = end + 1;
            }
        }
        slots
    }

    /// The runs `rows` are made of, when every key has a value and there are at most one
    /// for every 32 rows, as [`crate::writable`]'s `runs_of` decides; `None` otherwise, and
    /// for no rows.
    pub(crate) fn runs(&self, rows: &RowSet) -> Option<Vec<Run>> {
        let last = rows.last_row_key()?;
        if last as u64 >= self.len {
            return None;
        }
        let most = (rows.size() as usize / 32).max(1);
        let mut runs: Vec<Run> = Vec::new();
        let mut at = 0;
        for range in rows.ranges() {
            let (mut first, last) = (range.first() as u64, range.last() as u64);
            while first <= last {
                at = self.find_from(at, first);
                let piece = self.list[at];
                let end = (piece.end() - 1).min(last);
                let index = piece.index + (first - piece.key) as u32;
                let length = (end - first + 1) as usize;
                let continued = |&(batch, start, length): &Run| {
                    batch == piece.batch && u64::from(start) + length as u64 == u64::from(index)
                };
                if let Some(run) = runs.last_mut().filter(|run| continued(run)) {
                    run.2 += length;
                } else if runs.len() == most {
                    return None;
                } else {
                    runs.push((piece.batch, index, length));
                }
                first = end + 1;
            }
        }
        Some(runs)
    }

    /// Gives keys `first..first + len` the values `0..len` of `batch`. `first` is at most
    /// the length, so that no key is left without a value.
    pub(crate) fn put(&mut self, first: u64, batch: u32, len: u32) {
        debug_assert!(first <= self.len, "a gap before key {first}");
        if len == 0 {
            return;
        }
        let end = first + u64::from(len);
        let after = self.list.partition_point(|piece| piece.key < first);
        let rest = self.list.split_off(after);
        let mut tail = Vec::new();
        if let Some(before) = self.list.last_mut() {
            // The piece that holds `first`, which keeps its keys before it.
            if before.end() > first {
                if before.end() > end {
                    tail.push(before.rest_from(end));
                }
                before.len = (first - before.key) as u32;
            }
        }
        for piece in rest {
            if piece.key >= end {
                tail.push(piece);
            } else if piece.end() > end {
                tail.push(piece.rest_from(end));
            }
        }
        self.list.push(Piece {
            key: first,
            batch,
            index: 0,
            len,
        });
        self.list.extend(tail);
        self.len = self.len.max(end);
    }

    /// Takes the values of the keys from `from` on away.
    pub(crate) fn truncate(&mut self, from: u64) {
        if from >= self.len {
            return;
        }
        let kept = self.list.partition_point(|piece| piece.key < from);
        self.list.truncate(kept);
        if let Some(last) = self.list.last_mut() {
            last.len = (from - last.key) as u32;
        }
        self.len = from;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The slot of every key below `keys`.
    fn slots(pieces: &Pieces, keys: u64) -> Vec<Slot> {
        (0..keys as RowKey).map(|key| pieces.slot(key)).collect()
    }

    #[test]
    fn writes_replace_the_pieces_they_cover_and_cuts_shorten_them() {
        let mut pieces = Pieces::whole(1, 4);
        pieces.put(4, 2, 3);
        assert_eq!(pieces.len(), 7);
        // Over the end of the first and the start of the second.
        pieces.put(3, 3, 2);
        let expected = vec![(1, 0), (1, 1), (1, 2), (3, 0), (3, 1), (2, 1), (2, 2)];
        assert_eq!(slots(&pieces, 7), expected);
        assert_eq!(pieces.pieces().len(), 3);
        // Inside one piece: it is cut in two around the new one.
        pieces.put(1, 4, 1);
        let expected = vec![(1, 0), (4, 0), (1, 2), (3, 0), (3, 1), (2, 1), (2, 2)];
        assert_eq!(slots(&pieces, 8), [expected, vec![NULL_SLOT]].concat());
        // Over everything and beyond.
        pieces.put(0, 5, 9);
        assert_eq!(pieces.pieces(), Pieces::whole(5, 9).pieces());
        pieces.truncate(4);
        assert_eq!(
            slots(&pieces, 5),
            vec![(5, 0), (5, 1), (5, 2), (5, 3), NULL_SLOT]
        );
        pieces.put(4, 6, 2);
        pieces.truncate(5);
        assert_eq!(pieces.pieces().len(), 2);
        assert_eq!(pieces.slot(4), (6, 0));
        assert_eq!(pieces.slot(-1), NULL_SLOT);
        pieces.truncate(0);
        assert_eq!(pieces, Pieces::default());
    }

    #[test]
    fn reads_of_rows_follow_the_pieces() {
        let mut pieces = Pieces::whole(1, 100);
        pieces.put(100, 2, 100);
        pieces.put(50, 3, 10);
        let mut rows = RowSet::from_range(40, 249);
        rows.remove(&RowSet::from_range(70, 79));
        let expected: Vec<Slot> = rows.iter().map(|key| pieces.slot(key)).collect();
        assert_eq!(pieces.slots_of(&rows), expected);
        assert_eq!(expected[expected.len() - 1], NULL_SLOT);
        // Beyond the length there are no runs; within it, one per piece touched.
        assert_eq!(pieces.runs(&rows), None);
        let rows = RowSet::from_range(40, 199);
        let runs = vec![(1, 40, 10), (3, 0, 10), (1, 60, 40), (2, 0, 100)];
        assert_eq!(pieces.runs(&rows), Some(runs));
        // Two keys apart in one piece are two runs, more than 3 rows allow.
        assert_eq!(pieces.runs(&RowSet::from_keys([1, 3, 4])), None);
        assert_eq!(
            pieces.runs(&RowSet::from_keys([3, 4])),
            Some(vec![(1, 3, 2)])
        );
        assert_eq!(pieces.runs(&RowSet::empty()), None);
    }
}
