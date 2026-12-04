//! First and last.

use super::operator::{AggOperator, Effect, GroupReader, Marks, Rows};
use super::slot_source::ResultColumn;
use super::values::{build, failure, Run, Runs, Scalar, Values};
use arrow::array::{Array, ArrayRef};
use oxhaven_contracts::rowset::{RowKey, RowSet, NULL_ROW_KEY};
use oxhaven_contracts::schema::ColumnType;
use oxhaven_contracts::table::{ColumnSource, TableFailure};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// How the first or last row of a group is found, which depends on what the parent can do.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FirstLastMode {
    /// Rows are only added: the row with the least or greatest row key so far.
    ///
    /// Behavior: io.deephaven.engine.table.impl.by.StaticFirstOrLastChunkedOperator and
    /// io.deephaven.engine.table.impl.by.AddOnlyFirstOrLastChunkedOperator
    ByRowKey,
    /// A blink parent, whose rows last one cycle and whose row keys repeat: the first row
    /// the group was ever given, or the last row of the latest rows it was given.
    ///
    /// Behavior: io.deephaven.engine.table.impl.by.BlinkFirstChunkedOperator and
    /// io.deephaven.engine.table.impl.by.BlinkLastChunkedOperator
    Arrival,
    /// Rows come, go, change and move: the first or last row of the group's rows, read
    /// again whenever the group changes.
    ///
    /// Behavior: io.deephaven.engine.table.impl.by.FirstOrLastChunkedOperator
    Tracked,
}

/// The value of a column in the first or last row of each group, by row key. Nulls are
/// values like any other.
pub struct FirstLast {
    column_type: ColumnType,
    first: bool,
    mode: FirstLastMode,
    /// The row the value was taken from, or `NULL_ROW_KEY`. When `Tracked`, as of the last
    /// recompute: a shift may have moved the row since.
    row_key: Vec<RowKey>,
    value: Vec<Scalar>,
}

impl FirstLast {
    pub fn new(column_type: ColumnType, first: bool, mode: FirstLastMode) -> FirstLast {
        FirstLast {
            column_type,
            first,
            mode,
            row_key: Vec::new(),
            value: Vec::new(),
        }
    }

    /// What the first or last row (`row_key`, whose value `value` gives) of rows that
    /// joined `slot` does to the group.
    #[inline]
    fn offer(&mut self, slot: usize, row_key: RowKey, value: impl FnOnce() -> Scalar) -> Effect {
        let current = self.row_key[slot];
        let takes = match self.mode {
            // Behavior: FirstOrLastChunkedOperator#updateRedirections, which reports the
            // group modified when the row it shows is another one, whatever its value.
            FirstLastMode::Tracked => {
                let beyond = current == NULL_ROW_KEY
                    || if self.first {
                        row_key < current
                    } else {
                        row_key > current
                    };
                return Effect {
                    modified: beyond,
                    recompute: true,
                };
            }
            FirstLastMode::ByRowKey if self.first => current == NULL_ROW_KEY || row_key < current,
            FirstLastMode::ByRowKey => current == NULL_ROW_KEY || row_key > current,
            FirstLastMode::Arrival => !self.first || current == NULL_ROW_KEY,
        };
        if takes {
            self.row_key[slot] = row_key;
            self.value[slot] = value();
        }
        Effect::modified_if(takes)
    }

    /// Whether the rows of `run`, which leave group `slot`, include the row it shows.
    ///
    /// Behavior: FirstOrLastChunkedOperator#updateRedirections
    fn leaves(&self, slot: usize, run: &Run<'_>) -> Effect {
        if self.mode != FirstLastMode::Tracked {
            return Effect::UNCHANGED;
        }
        let current = self.row_key[slot];
        Effect {
            modified: run.row_keys().any(|row_key| row_key == current),
            recompute: true,
        }
    }
}

impl AggOperator for FirstLast {
    fn result_type(&self) -> ColumnType {
        self.column_type.clone()
    }

    /// Behavior: FirstOrLastChunkedOperator#resultColumns, each an
    /// io.deephaven.engine.table.impl.sources.RedirectedColumnSource
    fn holds_results(&self) -> bool {
        false
    }

    fn needs_group_rows(&self) -> bool {
        self.mode == FirstLastMode::Tracked
    }

    fn ensure_slots(&mut self, slots: usize) {
        if self.row_key.len() < slots {
            crate::ops::resize_gently(&mut self.row_key, slots, NULL_ROW_KEY);
            crate::ops::resize_gently(&mut self.value, slots, Scalar::Null);
        }
    }

    fn add(&mut self, slot: usize, run: &Run<'_>) -> Effect {
        // A run is in row key order, so its first and last rows are its candidates.
        let Some((row_key, value)) = run.end(self.first) else {
            return Effect::UNCHANGED;
        };
        self.offer(slot, row_key, || value)
    }

    fn add_runs(&mut self, runs: &Runs<'_>, effects: &mut Vec<Effect>) {
        let ends = runs.ends(self.first);
        effects.extend(ends.map(|(slot, p)| self.offer(slot, runs.row_key(p), || runs.scalar(p))));
    }

    fn remove_runs(&mut self, runs: &Runs<'_>, effects: &mut Vec<Effect>) {
        if self.mode == FirstLastMode::Tracked {
            effects.extend(runs.iter().map(|(slot, run)| self.leaves(slot, &run)));
        } else {
            effects.resize(effects.len() + runs.len(), Effect::UNCHANGED);
        }
    }

    fn remove(&mut self, slot: usize, run: &Run<'_>) -> Effect {
        self.leaves(slot, run)
    }

    /// Behavior: FirstOrLastChunkedOperator#modifyRowKeys, which Java calls for the
    /// modified rows of a group whatever column changed (the operator has no input
    /// columns, see AggregationProcessor#addFirstOrLastOperators): the result is modified
    /// when the group's first or last row is among them.
    fn modify(&mut self, slot: usize, _old: &Run<'_>, new: &Run<'_>) -> Effect {
        let current = self.row_key[slot];
        Effect {
            modified: new.row_keys().any(|row_key| row_key == current),
            recompute: true,
        }
    }

    /// Behavior: FirstOrLastChunkedOperator#shiftChunk, which moves the row the group
    /// shows without reporting the group modified.
    fn shifted(&mut self, slot: usize, before: &RowSet, after: &RowSet) {
        let current = self.row_key[slot];
        if let Some((_, moved)) = before
            .iter()
            .zip(after.iter())
            .find(|&(row_key, _)| row_key == current)
        {
            self.row_key[slot] = moved;
        }
    }

    fn recompute(
        &mut self,
        slots: &[usize],
        groups: &GroupReader<'_>,
    ) -> Result<Vec<bool>, TableFailure> {
        let row_keys: Vec<RowKey> = slots
            .iter()
            .map(|&slot| {
                let row_key = if self.first {
                    groups.first_row_key(slot)
                } else {
                    groups.last_row_key(slot)
                };
                row_key.unwrap_or(NULL_ROW_KEY)
            })
            .collect();
        let values = groups.input().chunk_by_keys(&row_keys, false)?;
        let values = Values::decode(&self.column_type, &values)?;
        Ok(slots
            .iter()
            .enumerate()
            .map(|(position, &slot)| {
                let value = values.scalar(position);
                let changed = !value.same(&self.value[slot]);
                self.row_key[slot] = row_keys[position];
                self.value[slot] = value;
                changed
            })
            .collect())
    }

    fn results(&self, slots: &[usize]) -> ArrayRef {
        build(
            &self.column_type,
            slots.iter().map(|&slot| &self.value[slot]),
        )
    }
}

/// [`FirstLast`] for a column of vectors or arrays: the whole cell of the group's first or
/// last row, a null cell as a null. The cell is read from the column by the row's key,
/// where [`FirstLast`] keeps the values it is given, which have no form for a list.
///
/// A row that takes the place of the first or last is reported as [`FirstLast`] reports
/// it: always when rows are only added, and by comparing the cells when they can also go.
///
/// Behavior: the operators [`FirstLastMode`] names, which keep a row key per group and
/// show the input column through it, whatever its type
pub struct FirstLastCell {
    input: Arc<dyn ColumnSource>,
    column_type: ColumnType,
    first: bool,
    mode: FirstLastMode,
    /// The row each group shows. The cells of one aggregation that show the same rows
    /// ([`FirstLastCell::sharing`]) keep them once.
    shown: Arc<Mutex<ShownRows>>,
    /// Whether this cell is the one that decides the shown rows; the others repeat what
    /// it found.
    leads: bool,
    /// The cell of each group, by slot; a group that has had no rows shows a null. Once
    /// the framework hands over the result column ([`AggOperator::writes_results_to`]),
    /// that column, so that the cells are held once.
    cells: ResultColumn,
}

impl FirstLastCell {
    pub fn new(
        input: Arc<dyn ColumnSource>,
        column_type: ColumnType,
        first: bool,
        mode: FirstLastMode,
    ) -> FirstLastCell {
        FirstLastCell {
            input,
            cells: ResultColumn::new(column_type.clone(), None),
            column_type,
            first,
            mode,
            shown: Arc::default(),
            leads: true,
        }
    }

    /// The cell as one of several cells of one aggregation that all show the first rows
    /// of the groups, or all the last, when rows are only added
    /// ([`FirstLastMode::ByRowKey`]) or the parent is a blink table
    /// ([`FirstLastMode::Arrival`]): they are given the same rows, so the row each group
    /// shows is kept once, in `shown`, by the one cell that `leads`, and the others
    /// repeat what it found. The cell that leads must come before the others among the
    /// operators of the aggregation, which give every chunk to each operator in order.
    ///
    /// Behavior: io.deephaven.engine.table.impl.by.AggregationProcessor#addFirstOrLastOperators,
    /// which makes one operator and one row redirection for all the columns
    pub fn sharing(mut self, shown: Arc<Mutex<ShownRows>>, leads: bool) -> FirstLastCell {
        assert_ne!(self.mode, FirstLastMode::Tracked);
        self.shown = shown;
        self.leads = leads;
        self
    }

    fn shown(&self) -> MutexGuard<'_, ShownRows> {
        self.shown.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The row each group of an aggregation shows as its first or its last, by slot, and what
/// the cell that leads found in its last call, for the cells that share the rows with it.
#[derive(Default)]
pub struct ShownRows {
    row_key: Vec<RowKey>,
    /// The effects of the last [`AggOperator::add_runs`].
    effects: Vec<Effect>,
    /// The slots that the last [`AggOperator::add_rows`] newly marked.
    marked: Vec<usize>,
}

impl ShownRows {
    /// What the first or last row `row_key` of rows that joined `slot` does to the
    /// group.
    #[inline]
    fn offer(&mut self, mode: FirstLastMode, first: bool, slot: usize, row_key: RowKey) -> Effect {
        let current = self.row_key[slot];
        let takes = match mode {
            // Behavior: FirstOrLastChunkedOperator#updateRedirections, which reports the
            // group modified when the row it shows is another one, whatever its value.
            FirstLastMode::Tracked => {
                let beyond = current == NULL_ROW_KEY
                    || if first {
                        row_key < current
                    } else {
                        row_key > current
                    };
                return Effect {
                    modified: beyond,
                    recompute: true,
                };
            }
            FirstLastMode::ByRowKey if first => current == NULL_ROW_KEY || row_key < current,
            FirstLastMode::ByRowKey => current == NULL_ROW_KEY || row_key > current,
            FirstLastMode::Arrival => !first || current == NULL_ROW_KEY,
        };
        if !takes {
            return Effect::UNCHANGED;
        }
        self.row_key[slot] = row_key;
        // The cell is read once the chunk's rows are all seen.
        Effect::RECOMPUTE
    }
}

impl FirstLastCell {
    /// Whether the rows of `run`, which leave group `slot`, include the row it shows.
    ///
    /// Behavior: FirstOrLastChunkedOperator#updateRedirections
    fn leaves(&self, slot: usize, run: &Run<'_>) -> Effect {
        if self.mode != FirstLastMode::Tracked {
            return Effect::UNCHANGED;
        }
        let current = self.shown().row_key[slot];
        Effect {
            modified: run.row_keys().any(|row_key| row_key == current),
            recompute: true,
        }
    }
}

impl AggOperator for FirstLastCell {
    fn result_type(&self) -> ColumnType {
        self.column_type.clone()
    }

    /// Behavior: FirstOrLastChunkedOperator#resultColumns, each an
    /// io.deephaven.engine.table.impl.sources.RedirectedColumnSource
    fn holds_results(&self) -> bool {
        false
    }

    fn needs_group_rows(&self) -> bool {
        self.mode == FirstLastMode::Tracked
    }

    fn ensure_slots(&mut self, slots: usize) {
        let mut shown = self.shown();
        if shown.row_key.len() < slots {
            crate::ops::resize_gently(&mut shown.row_key, slots, NULL_ROW_KEY);
        }
    }

    fn add(&mut self, slot: usize, run: &Run<'_>) -> Effect {
        assert!(
            self.leads,
            "a cell that shares its rows takes the groups of a chunk at once"
        );
        let mut row_keys = run.row_keys();
        let candidate = if self.first {
            row_keys.next()
        } else {
            row_keys.last()
        };
        let Some(row_key) = candidate else {
            return Effect::UNCHANGED;
        };
        self.shown().offer(self.mode, self.first, slot, row_key)
    }

    fn add_runs(&mut self, runs: &Runs<'_>, effects: &mut Vec<Effect>) {
        let shared = Arc::strong_count(&self.shown) > 1;
        let mut shown = self.shown();
        if !self.leads {
            // The cell that leads was given these groups just before.
            effects.extend_from_slice(&shown.effects);
            return;
        }
        let start = effects.len();
        let ends = runs.ends(self.first);
        effects.extend(
            ends.map(|(slot, p)| shown.offer(self.mode, self.first, slot, runs.row_key(p))),
        );
        if shared {
            shown.effects.clear();
            shown.effects.extend_from_slice(&effects[start..]);
        }
    }

    /// When rows are only added, the row a group shows is its least or greatest row key
    /// so far, whichever rows came with it in a chunk; so the rows are offered one at a
    /// time. A group's rows take its place exactly when its first or last row of them
    /// does, so the effects together are those of [`AggOperator::add_runs`].
    fn adds_rows(&self) -> bool {
        self.mode == FirstLastMode::ByRowKey
    }

    fn add_rows(&mut self, rows: &Rows<'_>, marks: &mut Marks) {
        debug_assert_eq!(self.mode, FirstLastMode::ByRowKey);
        let shared = Arc::strong_count(&self.shown) > 1;
        let mut shown = self.shown();
        if !self.leads {
            // The cell that leads was given these rows just before, and its marks were
            // these marks until then: the slots it newly marked are those to mark here.
            for &slot in &shown.marked {
                marks.note(slot, Effect::RECOMPUTE);
            }
            return;
        }
        let ShownRows {
            row_key: shown_rows,
            marked,
            ..
        } = &mut *shown;
        marked.clear();
        for (&slot, &row_key) in rows.slots.iter().zip(rows.row_keys) {
            let current = shown_rows[slot];
            let takes = current == NULL_ROW_KEY
                || if self.first {
                    row_key < current
                } else {
                    row_key > current
                };
            if takes {
                shown_rows[slot] = row_key;
                if marks.note(slot, Effect::RECOMPUTE) && shared {
                    marked.push(slot);
                }
            }
        }
    }

    fn remove_runs(&mut self, runs: &Runs<'_>, effects: &mut Vec<Effect>) {
        if self.mode == FirstLastMode::Tracked {
            effects.extend(runs.iter().map(|(slot, run)| self.leaves(slot, &run)));
        } else {
            effects.resize(effects.len() + runs.len(), Effect::UNCHANGED);
        }
    }

    fn remove(&mut self, slot: usize, run: &Run<'_>) -> Effect {
        self.leaves(slot, run)
    }

    /// Behavior: FirstOrLastChunkedOperator#modifyRowKeys, which Java calls for the
    /// modified rows of a group whatever column changed (the operator has no input
    /// columns, see AggregationProcessor#addFirstOrLastOperators): the result is modified
    /// when the group's first or last row is among them.
    fn modify(&mut self, slot: usize, _old: &Run<'_>, new: &Run<'_>) -> Effect {
        let current = self.shown().row_key[slot];
        Effect {
            modified: new.row_keys().any(|row_key| row_key == current),
            recompute: true,
        }
    }

    /// Behavior: FirstOrLastChunkedOperator#shiftChunk, which moves the row the group
    /// shows without reporting the group modified.
    fn shifted(&mut self, slot: usize, before: &RowSet, after: &RowSet) {
        let mut shown = self.shown();
        let current = shown.row_key[slot];
        if let Some((_, moved)) = before
            .iter()
            .zip(after.iter())
            .find(|&(row_key, _)| row_key == current)
        {
            shown.row_key[slot] = moved;
        }
    }

    fn recompute(
        &mut self,
        slots: &[usize],
        groups: &GroupReader<'_>,
    ) -> Result<Vec<bool>, TableFailure> {
        let tracked = self.mode == FirstLastMode::Tracked;
        let row_keys: Vec<RowKey> = {
            let mut shown = self.shown();
            if tracked {
                for &slot in slots {
                    let row_key = if self.first {
                        groups.first_row_key(slot)
                    } else {
                        groups.last_row_key(slot)
                    };
                    shown.row_key[slot] = row_key.unwrap_or(NULL_ROW_KEY);
                }
            }
            slots.iter().map(|&slot| shown.row_key[slot]).collect()
        };
        let cells = self.input.chunk_by_keys(&row_keys, false)?;
        if cells.len() != slots.len() {
            return Err(failure("first or last: the column gave too few cells"));
        }
        let slot_keys: Vec<RowKey> = slots.iter().map(|&slot| slot as RowKey).collect();
        let changed = if tracked {
            // A group that has had no rows reads as null here, so it changed when its
            // cell is not a null.
            let old = self.cells.as_source().chunk_by_keys(&slot_keys, false)?;
            (0..slots.len())
                .map(|position| {
                    old.slice(position, 1).as_ref() != cells.slice(position, 1).as_ref()
                })
                .collect()
        } else {
            // A row took the place of another: reported as it is for a scalar.
            vec![true; slots.len()]
        };
        self.cells.fill_by_keys(&slot_keys, &cells)?;
        Ok(changed)
    }

    fn results(&self, slots: &[usize]) -> ArrayRef {
        let slot_keys: Vec<RowKey> = slots.iter().map(|&slot| slot as RowKey).collect();
        self.cells
            .as_source()
            .chunk_by_keys(&slot_keys, false)
            .expect("cells of the column's type")
    }

    /// The cells are written to the result column as [`AggOperator::recompute`] reads
    /// them, which is every change of a result: recompute is asked for each group whose
    /// row changes.
    fn writes_results_to(&mut self, column: &ResultColumn) -> bool {
        self.cells = column.clone();
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use oxhaven_column::FlatSource;
    use std::ops::Range;

    type Chunk = (Vec<RowKey>, Vec<usize>, Vec<(usize, Range<usize>)>);

    /// Two chunks of rows of three groups. In each chunk group 0 has three rows, group 1
    /// one and group 2 two; the second chunk's rows of group 0 come before the first's,
    /// those of group 2 after, so a first and a last operator each take some groups and
    /// keep others.
    fn chunks() -> Vec<Chunk> {
        let runs = vec![(0, 0..3), (1, 3..4), (2, 4..6)];
        vec![
            (
                vec![10, 12, 14, 16, 18, 20],
                vec![0, 2, 5, 1, 3, 4],
                runs.clone(),
            ),
            (vec![2, 4, 6, 30, 32, 34], vec![0, 1, 2, 3, 4, 5], runs),
        ]
    }

    const MODES: [FirstLastMode; 3] = [
        FirstLastMode::ByRowKey,
        FirstLastMode::Arrival,
        FirstLastMode::Tracked,
    ];

    /// Gives the chunks to `batched` a chunk at a time and to `single` a group at a time,
    /// added or removed, and returns the effects of each.
    fn feed(
        batched: &mut dyn AggOperator,
        single: &mut dyn AggOperator,
        values: Option<&Values>,
        add: bool,
    ) -> (Vec<Effect>, Vec<Effect>) {
        let (mut by_chunk, mut by_group) = (Vec::new(), Vec::new());
        for (row_keys, order, runs) in chunks() {
            let all = Runs::new(values, None, &row_keys, &order, &runs);
            if add {
                batched.add_runs(&all, &mut by_chunk);
            } else {
                batched.remove_runs(&all, &mut by_chunk);
            }
            for (slot, range) in &runs {
                let run = Run::new(values, &row_keys, &order[range.clone()]);
                by_group.push(if add {
                    single.add(*slot, &run)
                } else {
                    single.remove(*slot, &run)
                });
            }
        }
        (by_chunk, by_group)
    }

    #[test]
    fn a_chunk_of_groups_at_once_is_a_group_at_a_time() {
        let values: ArrayRef = Arc::new(Int64Array::from_iter_values(100..106));
        let decoded = Values::decode(&ColumnType::Long, &values).expect("longs");
        let source: Arc<dyn ColumnSource> =
            Arc::new(FlatSource::new(ColumnType::Long, values.clone()).expect("a column"));
        for mode in MODES {
            for first in [true, false] {
                let new = || FirstLast::new(ColumnType::Long, first, mode);
                let (mut batched, mut single) = (new(), new());
                batched.ensure_slots(3);
                single.ensure_slots(3);
                for add in [true, false] {
                    let (a, b) = feed(&mut batched, &mut single, Some(&decoded), add);
                    assert_eq!(a, b, "{mode:?}, first {first}, add {add}");
                    assert_eq!(batched.row_key, single.row_key);
                    let slots = [0, 1, 2];
                    assert_eq!(&batched.results(&slots), &single.results(&slots));
                }

                let new = || FirstLastCell::new(source.clone(), ColumnType::Long, first, mode);
                let (mut batched, mut single) = (new(), new());
                batched.ensure_slots(3);
                single.ensure_slots(3);
                for add in [true, false] {
                    let (a, b) = feed(&mut batched, &mut single, None, add);
                    assert_eq!(a, b, "cells, {mode:?}, first {first}, add {add}");
                    assert_eq!(batched.shown().row_key, single.shown().row_key);
                }
            }
        }
    }

    /// Rows offered one at a time in row order leave the groups and the marks as the
    /// groups of each chunk do.
    #[test]
    fn rows_one_at_a_time_are_their_groups_at_once() {
        use super::super::operator::{MODIFIED, RECOMPUTE};
        let values: ArrayRef = Arc::new(Int64Array::from_iter_values(100..106));
        let source: Arc<dyn ColumnSource> =
            Arc::new(FlatSource::new(ColumnType::Long, values).expect("a column"));
        for first in [true, false] {
            let new = || {
                FirstLastCell::new(
                    source.clone(),
                    ColumnType::Long,
                    first,
                    FirstLastMode::ByRowKey,
                )
            };
            let (mut grouped, mut by_row) = (new(), new());
            assert!(by_row.adds_rows());
            grouped.ensure_slots(3);
            by_row.ensure_slots(3);
            for (row_keys, order, runs) in chunks() {
                let mut slots = vec![0; row_keys.len()];
                for (slot, range) in &runs {
                    for &position in &order[range.clone()] {
                        slots[position] = *slot;
                    }
                }
                let (mut effects, mut expected, mut found) =
                    (Vec::new(), Marks::default(), Marks::default());
                grouped.add_runs(
                    &Runs::new(None, None, &row_keys, &order, &runs),
                    &mut effects,
                );
                for ((slot, _), effect) in runs.iter().zip(effects) {
                    expected.note(*slot, effect);
                }
                let mut distinct = slots.clone();
                distinct.sort_unstable();
                distinct.dedup();
                let groups: Vec<u32> = slots
                    .iter()
                    .map(|slot| distinct.binary_search(slot).expect("a slot") as u32)
                    .collect();
                let rows = Rows {
                    slots: &slots,
                    distinct: &distinct,
                    groups: &groups,
                    row_keys: &row_keys,
                    values: None,
                };
                by_row.add_rows(&rows, &mut found);
                assert_eq!(
                    by_row.shown().row_key,
                    grouped.shown().row_key,
                    "first {first}"
                );
                for bit in [MODIFIED, RECOMPUTE] {
                    assert_eq!(found.marked(bit), expected.marked(bit), "first {first}");
                }
            }
        }
        // FirstLastMode::Tracked and Arrival take groups only.
        for mode in [FirstLastMode::Tracked, FirstLastMode::Arrival] {
            assert!(!FirstLastCell::new(source.clone(), ColumnType::Long, true, mode).adds_rows());
        }
    }

    /// Cells that share the rows their groups show say of every chunk what a cell on
    /// its own says, by rows and by groups, and read the same rows.
    #[test]
    fn cells_that_share_their_rows_are_cells_on_their_own() {
        use super::super::operator::{MODIFIED, RECOMPUTE};
        let column = |from: i64| -> Arc<dyn ColumnSource> {
            let values: ArrayRef = Arc::new(Int64Array::from_iter_values(from..from + 40));
            Arc::new(FlatSource::new(ColumnType::Long, values).expect("a column"))
        };
        let sources = [column(100), column(200), column(300)];
        for (first, by_rows) in [(true, true), (true, false), (false, true), (false, false)] {
            let alone = |source: &Arc<dyn ColumnSource>| {
                FirstLastCell::new(
                    source.clone(),
                    ColumnType::Long,
                    first,
                    FirstLastMode::ByRowKey,
                )
            };
            let shown: Arc<Mutex<ShownRows>> = Arc::default();
            let mut sharing: Vec<FirstLastCell> = sources
                .iter()
                .enumerate()
                .map(|(index, source)| alone(source).sharing(shown.clone(), index == 0))
                .collect();
            let mut apart: Vec<FirstLastCell> = sources.iter().map(alone).collect();
            let marks = || -> Vec<Marks> { (0..3).map(|_| Marks::default()).collect() };
            let (mut shared_marks, mut apart_marks) = (marks(), marks());
            for cell in sharing.iter_mut().chain(&mut apart) {
                cell.ensure_slots(3);
            }
            for (row_keys, order, runs) in chunks() {
                let mut slots = vec![0; row_keys.len()];
                for (slot, range) in &runs {
                    for &position in &order[range.clone()] {
                        slots[position] = *slot;
                    }
                }
                let mut distinct = slots.clone();
                distinct.sort_unstable();
                distinct.dedup();
                let groups: Vec<u32> = slots
                    .iter()
                    .map(|slot| distinct.binary_search(slot).expect("a slot") as u32)
                    .collect();
                let rows = Rows {
                    slots: &slots,
                    distinct: &distinct,
                    groups: &groups,
                    row_keys: &row_keys,
                    values: None,
                };
                let grouped = Runs::new(None, None, &row_keys, &order, &runs);
                for (cells, all_marks) in [
                    (&mut sharing, &mut shared_marks),
                    (&mut apart, &mut apart_marks),
                ] {
                    for (cell, marks) in cells.iter_mut().zip(all_marks.iter_mut()) {
                        if by_rows {
                            cell.add_rows(&rows, marks);
                        } else {
                            let mut effects = Vec::new();
                            cell.add_runs(&grouped, &mut effects);
                            assert_eq!(effects.len(), runs.len());
                            for ((slot, _), effect) in runs.iter().zip(effects) {
                                marks.note(*slot, effect);
                            }
                        }
                    }
                }
                for (shared, alone) in shared_marks.iter().zip(&apart_marks) {
                    for bit in [MODIFIED, RECOMPUTE] {
                        assert_eq!(shared.marked(bit), alone.marked(bit), "first {first}");
                    }
                }
                assert!(!apart_marks[0].marked(RECOMPUTE).is_empty());
            }
            let reader = GroupReader::new(&[], None, &[]);
            for (shared, alone) in sharing.iter_mut().zip(&mut apart) {
                assert_eq!(shared.shown().row_key, alone.shown().row_key);
                shared.recompute(&[0, 1, 2], &reader).expect("the cells");
                alone.recompute(&[0, 1, 2], &reader).expect("the cells");
                assert_eq!(
                    shared.results(&[0, 1, 2]).as_ref(),
                    alone.results(&[0, 1, 2]).as_ref()
                );
            }
        }
    }
}
