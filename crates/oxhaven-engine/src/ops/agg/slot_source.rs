//! The result columns of an aggregation: one value per group, at row key = slot.

use super::values::failure;
use crate::table::{shared_reads_through, tracked_source};
use arrow::array::{new_empty_array, new_null_array, Array, ArrayRef, UInt32Array};
use oxhaven_column::{Clock, WritableSource};
use oxhaven_contracts::graph::{ClockPhase, ClockValue, UpdateGraph};
use oxhaven_contracts::rowset::{RowKey, RowSet};
use oxhaven_contracts::schema::ColumnType;
use oxhaven_contracts::table::{ColumnSource, TableFailure};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError, RwLock, Weak};

/// A value's place in storage: the batch it was written in and its index there.
type Place = (u32, u32);

/// Where an unwritten row key reads from: the single null of batch 0.
const NULL_PLACE: Place = (0, 0);

/// The row keys whose places a previous-value record copies at once.
const PREV_BLOCK: usize = 1024;

/// A writable column whose row keys are the dense slots `0..n` of an aggregation, with
/// previous values for the current cycle.
///
/// It behaves as [`oxhaven_column::WritableSource`] does for the writes an aggregation
/// makes (values written by row key; a key never written reads as null; while the graph
/// is updating, a write keeps the value the key held when the cycle began, and previous
/// reads answer with it until the clock moves on), but finds a key's value by indexing a
/// vector instead of searching a tree. Values are kept as the Arrow arrays they were
/// written from, so nothing here depends on the column type.
///
/// Behavior: io.deephaven.engine.table.impl.sources.ArrayBackedColumnSource, the array
/// sources Java's aggregation operators keep their results in, with
/// io.deephaven.engine.table.impl.sources.IntegerArraySource#startTrackingPrevValues for
/// previous values
pub struct SlotSource {
    column_type: ColumnType,
    clock: Option<Arc<dyn Clock>>,
    state: RwLock<State>,
}

struct State {
    /// Written arrays. Batch 0 is a single null. A batch no place uses any more is freed
    /// and its number given to a later batch.
    batches: Vec<ArrayRef>,
    /// The number of places (`dense` included) in each batch; unused for batch 0.
    live: Vec<u32>,
    /// The numbers of freed batches, which hold an empty array.
    free: Vec<u32>,
    /// Total length of `batches`, excluding batch 0.
    stored: u64,
    /// The place of each row key's value; keys past the end read as null.
    places: Vec<Place>,
    /// While `places` is empty: the number of leading row keys whose values are batch 1
    /// in key order, as a column written once from key 0 on is. The first other write
    /// makes them places.
    dense: usize,
    /// The updating step whose writes `prev` and `prev_len` describe, if any.
    prev_step: Option<u64>,
    /// The length of `places` before the first write of `prev_step`: a key at or past it
    /// held nothing before the step, so needs no record.
    prev_len: usize,
    /// What the keys below `prev_len` held before `prev_step`, by blocks of
    /// [`PREV_BLOCK`] keys: a block is copied from `places` before the step's first write
    /// to one of its keys, so a block that was not copied still holds what it held.
    prev: Vec<Option<Box<[Place]>>>,
    /// The number of blocks `prev` holds.
    prev_blocks: usize,
}

impl SlotSource {
    /// An empty column. With `clock`, writes made while it is updating keep previous values.
    pub fn new(column_type: ColumnType, clock: Option<Arc<dyn Clock>>) -> SlotSource {
        let null = new_null_array(&column_type.arrow_type(), 1);
        SlotSource {
            column_type,
            clock,
            state: RwLock::new(State {
                batches: vec![null],
                live: vec![0],
                free: Vec::new(),
                stored: 0,
                places: Vec::new(),
                dense: 0,
                prev_step: None,
                prev_len: 0,
                prev: Vec::new(),
                prev_blocks: 0,
            }),
        }
    }

    fn updating_step(&self) -> Option<u64> {
        match self.clock.as_ref()?.now() {
            ClockValue {
                step,
                phase: ClockPhase::Updating,
            } => Some(step),
            _ => None,
        }
    }

    /// Writes `values` at the row keys `first`, `first + 1`, and so on. A column that
    /// was never written and is written from key 0 on, outside a cycle, keeps the values
    /// as they are, without a place per key.
    pub fn fill_from(&self, first: usize, values: &ArrayRef) -> Result<(), TableFailure> {
        if first == 0 && self.updating_step().is_none() && !values.is_empty() {
            let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
            let unwritten = state.batches.len() == 1 && state.places.is_empty();
            if unwritten
                && state.prev_step.is_none()
                && values.data_type() == &self.column_type.arrow_type()
                && u32::try_from(values.len()).is_ok()
            {
                state.batches.push(values.clone());
                state.live.push(values.len() as u32);
                state.stored = values.len() as u64;
                state.dense = values.len();
                return Ok(());
            }
        }
        let keys: Vec<RowKey> = (first..first + values.len())
            .map(|key| key as RowKey)
            .collect();
        self.fill_by_keys(&keys, values)
    }

    /// Writes `values` at `keys`, in the order given; when a key repeats, its last value
    /// wins.
    pub fn fill_by_keys(&self, keys: &[RowKey], values: &ArrayRef) -> Result<(), TableFailure> {
        let expected = self.column_type.arrow_type();
        if values.data_type() != &expected {
            return Err(failure(format!(
                "column of type {:?} needs Arrow type {expected}, got {}",
                self.column_type,
                values.data_type()
            )));
        }
        if values.len() != keys.len() {
            return Err(failure(format!(
                "{} values for {} row keys",
                values.len(),
                keys.len()
            )));
        }
        if let Some(bad) = keys
            .iter()
            .find(|&&k| !(0..i64::from(u32::MAX)).contains(&k))
        {
            return Err(failure(format!("cannot write at row key {bad}")));
        }
        if keys.is_empty() {
            return Ok(());
        }
        let step = self.updating_step();
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        if state.dense > 0 {
            state.places = (0..state.dense as u32).map(|index| (1, index)).collect();
            state.dense = 0;
        }
        if step != state.prev_step {
            state.prev.clear();
            state.prev_blocks = 0;
            state.prev_step = step;
            state.prev_len = state.places.len();
            state.free_unused();
        }
        state.compact_if_wasteful();
        let batch = state.add_batch(values)?;
        let end = keys.iter().max().map_or(0, |&k| k as usize + 1);
        if state.places.len() < end {
            crate::ops::resize_gently(&mut state.places, end, NULL_PLACE);
        }
        let State {
            places,
            live,
            prev,
            prev_blocks,
            prev_len,
            ..
        } = &mut *state;
        let prev_len = *prev_len;
        if step.is_some() && prev.len() < prev_len.div_ceil(PREV_BLOCK) {
            prev.resize(prev_len.div_ceil(PREV_BLOCK), None);
        }
        // Counted before the writes, so a key written twice in one call takes back the first.
        live[batch as usize] += keys.len() as u32;
        for (index, &key) in keys.iter().enumerate() {
            let key = key as usize;
            if step.is_some() && key < prev_len {
                let block = key / PREV_BLOCK;
                if prev[block].is_none() {
                    let start = block * PREV_BLOCK;
                    let end = (start + PREV_BLOCK).min(prev_len);
                    prev[block] = Some(places[start..end].into());
                    *prev_blocks += 1;
                }
            }
            let old = std::mem::replace(&mut places[key], (batch, index as u32));
            live[old.0 as usize] -= u32::from(old.0 != 0);
        }
        if state.prev_blocks == 0 {
            state.free_unused();
        }
        Ok(())
    }

    /// Rewrites the values as one array in key order, without a place per key, as a column
    /// written once from key 0 on is kept: for a result first made by writes of scattered
    /// groups, which a static parent's result keeps for good. Skipped while previous values
    /// are recorded, because those still point into the old arrays.
    pub fn make_dense(&self) {
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        if state.places.is_empty() || state.prev_blocks > 0 {
            return;
        }
        let Ok(values) = gather(&state.batches, &state.places) else {
            return;
        };
        let len = values.len();
        let Ok(count) = u32::try_from(len) else {
            return;
        };
        state.batches.truncate(1);
        state.live.truncate(1);
        state.free.clear();
        state.batches.push(values);
        state.live.push(count);
        state.stored = len as u64;
        state.places = Vec::new();
        state.dense = len;
    }

    fn gather(
        &self,
        keys: impl Iterator<Item = RowKey>,
        use_prev: bool,
    ) -> Result<ArrayRef, TableFailure> {
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        let overlay =
            use_prev && state.prev_step.is_some() && self.updating_step() == state.prev_step;
        let places: Vec<Place> = keys
            .map(|key| {
                if overlay {
                    if usize::try_from(key).is_ok_and(|key| key >= state.prev_len) {
                        return NULL_PLACE;
                    }
                    if let Ok(key) = usize::try_from(key) {
                        let block = state.prev.get(key / PREV_BLOCK).and_then(Option::as_ref);
                        if let Some(block) = block {
                            return block[key % PREV_BLOCK];
                        }
                    }
                }
                let Ok(key) = usize::try_from(key) else {
                    return NULL_PLACE;
                };
                if key < state.dense {
                    return (1, key as u32);
                }
                state.places.get(key).copied().unwrap_or(NULL_PLACE)
            })
            .collect();
        gather(&state.batches, &places)
    }
}

/// The result columns that record previous values, for [`release_previous_values`].
static RECORDING: Mutex<Vec<Weak<SlotSource>>> = Mutex::new(Vec::new());

/// Frees the previous values that result columns of aggregations recorded in a cycle that has
/// ended, with the values only they still used. A column keeps them until its next write,
/// which for a group that ticks rarely can be long after the cycle; a cycle that wrote every
/// group would hold a second copy of the column until then. Safe at any time: a column that
/// is recording for the cycle in progress keeps its record.
///
/// No Java counterpart: Java's array sources give their previous-value blocks back at the
/// end of each cycle, through the `UpdateCommitter` that
/// io.deephaven.engine.table.impl.sources.ArraySourceHelper keeps; the server calls this
/// about once a second instead.
pub fn release_previous_values() {
    let sources: Vec<Arc<SlotSource>> = {
        let mut recording = RECORDING.lock().unwrap_or_else(PoisonError::into_inner);
        recording.retain(|source| source.strong_count() > 0);
        recording.iter().filter_map(Weak::upgrade).collect()
    };
    for source in sources {
        source.release_previous();
    }
}

impl SlotSource {
    /// Frees the record of previous values unless it is for the cycle in progress, and the
    /// batches no place uses.
    fn release_previous(&self) {
        let step = self.updating_step();
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        if state.prev_blocks == 0 || state.prev_step == step {
            return;
        }
        state.prev = Vec::new();
        state.prev_blocks = 0;
        state.free_unused();
    }
}

impl State {
    /// Stores `values` as a batch with no places yet, under the number of a freed batch if
    /// there is one.
    fn add_batch(&mut self, values: &ArrayRef) -> Result<u32, TableFailure> {
        self.stored += values.len() as u64;
        if let Some(batch) = self.free.pop() {
            self.batches[batch as usize] = values.clone();
            return Ok(batch);
        }
        let Ok(batch) = u32::try_from(self.batches.len()) else {
            return Err(failure("aggregation result column is full"));
        };
        self.batches.push(values.clone());
        self.live.push(0);
        Ok(batch)
    }

    /// Frees the batches that no place uses. Only while no previous value is recorded,
    /// because a record may still point into such a batch.
    fn free_unused(&mut self) {
        debug_assert_eq!(self.prev_blocks, 0);
        for batch in 1..self.batches.len() {
            if self.live[batch] == 0 && !self.batches[batch].is_empty() {
                self.stored -= self.batches[batch].len() as u64;
                self.batches[batch] = new_empty_array(self.batches[batch].data_type());
                self.free.push(batch as u32);
            }
        }
    }

    /// Rewrites storage as one array when most stored values are dead or are spread over
    /// many small arrays. Skipped while previous values are recorded, because those still
    /// point into the old arrays.
    fn compact_if_wasteful(&mut self) {
        if self.prev_blocks > 0 {
            return;
        }
        let live = self.places.len() as u64;
        let batches = self.batches.len() as u64 - 1;
        let mostly_dead = self.stored > 2 * live + 1024;
        let fragmented = batches > 64 && batches * 64 > live;
        if !(mostly_dead || fragmented) {
            return;
        }
        let Ok(compacted) = gather(&self.batches, &self.places) else {
            return;
        };
        // Unwritten keys become nulls of the new batch, which reads the same.
        self.batches.truncate(1);
        self.live.truncate(1);
        self.free.clear();
        self.stored = live;
        self.places = (0..live as u32).map(|index| (1, index)).collect();
        self.batches.push(compacted);
        self.live.push(live as u32);
    }
}

/// The values at `places`, in order.
fn gather(batches: &[ArrayRef], places: &[Place]) -> Result<ArrayRef, TableFailure> {
    let to_failure = |error: arrow::error::ArrowError| failure(error.to_string());
    // The common case of a result written in one piece: one `take` from that batch.
    if let Some(&(batch, _)) = places.first() {
        if batch != 0 && places.iter().all(|&(b, _)| b == batch) {
            // Consecutive values of the batch are a slice of it, which copies nothing: a
            // column of vectors read whole is then not copied element by element.
            let first = places[0].1;
            let consecutive = places
                .iter()
                .enumerate()
                .all(|(offset, &(_, index))| index as usize == first as usize + offset);
            if consecutive {
                return Ok(batches[batch as usize].slice(first as usize, places.len()));
            }
            let indices: UInt32Array = places.iter().map(|&(_, index)| index).collect();
            return arrow::compute::take(&batches[batch as usize], &indices, None)
                .map_err(to_failure);
        }
    }
    let mut dense: HashMap<u32, usize> = HashMap::new();
    let mut used: Vec<&dyn Array> = Vec::new();
    let indices: Vec<(usize, usize)> = places
        .iter()
        .map(|&(batch, index)| {
            let position = *dense.entry(batch).or_insert_with(|| {
                used.push(batches[batch as usize].as_ref());
                used.len() - 1
            });
            (position, index as usize)
        })
        .collect();
    if used.is_empty() {
        used.push(batches[0].as_ref());
    }
    arrow::compute::interleave(&used, &indices).map_err(to_failure)
}

impl ColumnSource for SlotSource {
    fn column_type(&self) -> &ColumnType {
        &self.column_type
    }

    fn chunk(&self, rows: &RowSet) -> Result<ArrayRef, TableFailure> {
        self.gather(rows.iter(), false)
    }

    fn prev_chunk(&self, rows: &RowSet) -> Result<ArrayRef, TableFailure> {
        self.gather(rows.iter(), true)
    }

    fn chunk_by_keys(&self, keys: &[RowKey], use_prev: bool) -> Result<ArrayRef, TableFailure> {
        self.gather(keys.iter().copied(), use_prev)
    }
}

/// A result column of an aggregation: a [`SlotSource`], or for a column of tables a
/// [`WritableSource`], which keeps alive the tables its cells name.
#[derive(Clone)]
pub enum ResultColumn {
    Slots(Arc<SlotSource>),
    Tables(Arc<WritableSource>),
}

impl ResultColumn {
    /// An empty column; with `graph`, it keeps previous values.
    pub fn new(column_type: ColumnType, graph: Option<&Arc<dyn UpdateGraph>>) -> ResultColumn {
        if matches!(column_type, ColumnType::Table(_)) {
            return ResultColumn::Tables(match graph {
                Some(graph) => tracked_source(graph, column_type),
                None => Arc::new(WritableSource::new(column_type)),
            });
        }
        let clock = graph.map(|graph| Arc::new(graph.clone()) as Arc<dyn Clock>);
        let recording = clock.is_some();
        let source = Arc::new(SlotSource::new(column_type, clock));
        if recording {
            let mut recording = RECORDING.lock().unwrap_or_else(PoisonError::into_inner);
            // Columns of dropped aggregations go when nothing releases for a while.
            if recording.len().is_power_of_two() {
                recording.retain(|source| source.strong_count() > 0);
            }
            recording.push(Arc::downgrade(&source));
        }
        ResultColumn::Slots(source)
    }

    pub fn column_type(&self) -> &ColumnType {
        match self {
            ResultColumn::Slots(source) => source.column_type(),
            ResultColumn::Tables(source) => source.column_type(),
        }
    }

    pub fn fill_by_keys(&self, keys: &[RowKey], values: &ArrayRef) -> Result<(), TableFailure> {
        match self {
            ResultColumn::Slots(source) => source.fill_by_keys(keys, values),
            ResultColumn::Tables(source) => source.fill_by_keys(keys, values),
        }
    }

    /// Writes `values` at the row keys `first`, `first + 1`, and so on.
    pub fn fill_from(&self, first: usize, values: &ArrayRef) -> Result<(), TableFailure> {
        match self {
            ResultColumn::Slots(source) => source.fill_from(first, values),
            ResultColumn::Tables(source) => {
                let keys: Vec<RowKey> = (first..first + values.len())
                    .map(|key| key as RowKey)
                    .collect();
                source.fill_by_keys(&keys, values)
            }
        }
    }

    /// [`SlotSource::make_dense`]; a column of tables is left as it is.
    pub fn make_dense(&self) {
        if let ResultColumn::Slots(source) = self {
            source.make_dense();
        }
    }

    /// The column, to read.
    pub fn as_source(&self) -> &dyn ColumnSource {
        match self {
            ResultColumn::Slots(source) => &**source,
            ResultColumn::Tables(source) => &**source,
        }
    }

    /// The column, as a result shows a column that holds its values.
    pub fn source(&self) -> Arc<dyn ColumnSource> {
        match self {
            ResultColumn::Slots(source) => source.clone(),
            ResultColumn::Tables(source) => source.clone(),
        }
    }

    /// The column, as a result shows a column that Java reads from somewhere else.
    pub fn shared(&self) -> Arc<dyn ColumnSource> {
        match self {
            ResultColumn::Slots(source) => shared_reads_through(source),
            ResultColumn::Tables(source) => shared_reads_through(source),
        }
    }
}

#[cfg(test)]
#[path = "slot_source_tests.rs"]
mod tests;
