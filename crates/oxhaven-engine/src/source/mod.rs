//! Tables whose data is stored outside the engine and read when it is asked for.
//!
//! A [`TableLocation`] is a fixed number of rows somewhere else, a Parquet file for example,
//! that can read a range of one column as an Arrow array. [`stored_table`] makes a static
//! table from a definition and a list of locations, and [`following_table`] a table that
//! grows by the locations a [`LocationProvider`] finds later. The engine knows nothing of
//! the format: a format is a crate that implements the traits (`docs/STORAGE.md`).
//!
//! Each location that has rows is a *region* of the table, numbered in the order given, and
//! the row key of row `r` of region `n` is `n << 43 | r`, as in Java. So a row key says
//! where its row is stored, and reading a column at some row keys is reading ranges of
//! locations.

#[cfg(test)]
mod tests;

use crate::table::{reads_through, QueryTable, RootSource, TableSpec};
use arrow::array::{new_empty_array, Array, ArrayRef, UInt64Array};
use arrow::compute::{concat, take};
use oxhaven_contracts::graph::{UpdateGraph, UpdateSource};
use oxhaven_contracts::rowset::{RowKey, RowRange, RowSet, NULL_ROW_KEY};
use oxhaven_contracts::schema::{ColumnType, TableDefinition};
use oxhaven_contracts::table::{ColumnSource, Table, TableAttributes, TableFailure};
use oxhaven_contracts::update::TableUpdate;
use std::ops::Range;
use std::sync::{Arc, PoisonError, RwLock, Weak};

/// The bits of a row key that say which row of its region it is.
///
/// Behavior: io.deephaven.engine.table.impl.sources.regioned.RegionedColumnSource#SUB_REGION_ROW_INDEX_ADDRESS_BITS
const ROW_BITS: u32 = 43;

/// The most rows a location can have.
///
/// Behavior: io.deephaven.engine.table.impl.sources.regioned.RegionedColumnSource#REGION_CAPACITY_IN_ELEMENTS
pub const MAX_LOCATION_ROWS: u64 = 1 << ROW_BITS;

/// The most locations with rows a table can have.
///
/// Behavior: io.deephaven.engine.table.impl.sources.regioned.RegionedColumnSource#MAXIMUM_REGION_COUNT
pub const MAX_REGIONS: usize = 1 << 20;

/// Rows stored outside the engine: one file, for example. Its size and its values never
/// change.
///
/// No single Java counterpart: it is what io.deephaven.engine.table.impl.locations.TableLocation,
/// `ColumnLocation` and the `ColumnRegion`s of `sources/regioned` offer a table together.
pub trait TableLocation: Send + Sync {
    /// What to call the location in an error: a file's path.
    fn name(&self) -> &str;

    /// The number of rows.
    fn size(&self) -> u64;

    /// The values of the rows `rows`, which lie in `0..size()`, of the column at `column`
    /// in the definition of the table the location was made for: an array of that column
    /// type's Arrow type with `rows.len()` elements, nulls as validity bits.
    ///
    /// An error fails the operation that asked.
    fn read(&self, column: usize, rows: Range<u64>) -> Result<ArrayRef, TableFailure>;

    /// The values of the rows `rows`, keys in `0..size()`, of the column at `column`, in
    /// pieces pushed onto `pieces` in the order of the rows: the arrays whose concatenation
    /// is the column's values at `rows`. A location that reads a block of rows at once
    /// overrides this to read each block once however many ranges of `rows` lie in it, and
    /// to answer slices of what it holds where it can.
    ///
    /// The provided implementation reads each range of `rows`.
    fn read_rows(
        &self,
        column: usize,
        rows: &RowSet,
        pieces: &mut Vec<ArrayRef>,
    ) -> Result<(), TableFailure> {
        for range in rows.ranges() {
            let rows = range.first() as u64..range.last() as u64 + 1;
            pieces.push(self.read(column, rows)?);
        }
        Ok(())
    }
}

/// Where the locations of a table that grows come from.
///
/// Behavior: what io.deephaven.engine.table.impl.locations.impl.PollingTableLocationProvider
/// and the `TableLocationKeyFinder` behind it offer a source table
pub trait LocationProvider: Send + Sync {
    /// The locations found since the provider was made or last asked, in the order of
    /// their rows. Called once on each cycle of the update graph, under its exclusive
    /// lock, so a provider that looks at a file system decides itself how often it looks.
    ///
    /// An error fails the table.
    fn poll(&self) -> Result<Vec<Arc<dyn TableLocation>>, TableFailure>;
}

fn failure(message: impl Into<String>) -> TableFailure {
    TableFailure {
        message: message.into(),
    }
}

/// The locations of a table that have rows, in the order of their regions. A table that
/// grows adds to the end.
#[derive(Default)]
struct Regions(RwLock<Vec<Arc<dyn TableLocation>>>);

impl Regions {
    fn get(&self, region: usize) -> Option<Arc<dyn TableLocation>> {
        let regions = self.0.read().unwrap_or_else(PoisonError::into_inner);
        regions.get(region).cloned()
    }

    /// Makes regions of those of `locations` that have rows, and answers their row keys.
    ///
    /// Behavior: io.deephaven.engine.table.impl.sources.regioned.RegionedColumnSourceManager#refresh
    fn add(&self, locations: Vec<Arc<dyn TableLocation>>) -> Result<RowSet, TableFailure> {
        let mut regions = self.0.write().unwrap_or_else(PoisonError::into_inner);
        let locations: Vec<_> = locations.into_iter().filter(|l| l.size() > 0).collect();
        let count = regions.len() + locations.len();
        if count > MAX_REGIONS {
            return Err(failure(format!(
                "a table can have {MAX_REGIONS} locations with rows, not {count}"
            )));
        }
        let mut ranges = Vec::with_capacity(locations.len());
        for (index, location) in locations.iter().enumerate() {
            let size = location.size();
            if size > MAX_LOCATION_ROWS {
                return Err(failure(format!(
                    "{} has {size} rows; a location can have {MAX_LOCATION_ROWS}",
                    location.name()
                )));
            }
            let first = first_row_key(regions.len() + index);
            ranges.push(RowRange::new(first, first + (size - 1) as RowKey));
        }
        regions.extend(locations);
        Ok(RowSet::from_ranges(ranges))
    }
}

/// The table of the rows of `regions`, which are `rows`, before it is static or not.
fn spec(definition: TableDefinition, regions: &Arc<Regions>, rows: RowSet) -> TableSpec {
    let columns = definition.columns().iter().enumerate();
    let sources = columns
        .map(|(column, column_definition)| {
            reads_through(RegionedSource {
                column_type: column_definition.column_type.clone(),
                column,
                regions: regions.clone(),
            })
        })
        .collect();
    TableSpec::new(definition, rows, sources).keeping_partitioning()
}

/// The first row key of region `region`.
///
/// Behavior: io.deephaven.engine.table.impl.sources.regioned.RegionedColumnSource#getFirstRowKey
fn first_row_key(region: usize) -> RowKey {
    (region as RowKey) << ROW_BITS
}

/// A static table of the rows of `locations`, in that order, with the columns of
/// `definition`. Nothing is read until a column is.
///
/// A location without rows is not part of the table. The table is add-only, as Java says a
/// table of locations that do not change is. Java also marks a table without rows as an
/// empty source table, which is not a hint the engine has.
///
/// Behavior: io.deephaven.engine.table.impl.SourceTable#doCoalesce,
/// io.deephaven.engine.table.impl.sources.regioned.RegionedColumnSourceManager#refresh (which
/// locations become regions, and their row keys) and `#getTableAttributes`
pub fn stored_table(
    definition: TableDefinition,
    locations: Vec<Arc<dyn TableLocation>>,
) -> Result<Arc<QueryTable>, TableFailure> {
    let regions = Arc::new(Regions::default());
    let rows = regions.add(locations)?;
    let mut attributes = TableAttributes::default();
    attributes.add_only = true;
    let spec = spec(definition, &regions, rows).with_attributes(attributes);
    Ok(QueryTable::new_static(spec))
}

/// A table of the rows of `locations`, in that order, that grows on a cycle of `graph` by
/// the rows of the locations `provider` then answers, in the order it answers them.
///
/// A location never changes and never leaves, so the table only gains rows after the ones
/// it has: it is append-only. Java says so with that attribute alone, without the add-only
/// one a table of locations that do not change has.
///
/// Behavior: io.deephaven.engine.table.impl.SourceTable#doCoalesce and its
/// `LocationChangePoller`, io.deephaven.engine.table.impl.sources.regioned.RegionedColumnSourceManager#refresh
/// and `#getTableAttributes`
pub fn following_table(
    graph: Arc<dyn UpdateGraph>,
    definition: TableDefinition,
    locations: Vec<Arc<dyn TableLocation>>,
    provider: Arc<dyn LocationProvider>,
) -> Result<Arc<QueryTable>, TableFailure> {
    let regions = Arc::new(Regions::default());
    let rows = regions.add(locations)?;
    let mut attributes = TableAttributes::default();
    attributes.append_only = true;
    let spec = spec(definition, &regions, rows).with_attributes(attributes);
    Ok(QueryTable::root(graph, spec, |table| RootSource {
        source: Arc::new(Follower {
            table,
            regions,
            provider,
        }),
        input: None,
    }))
}

/// Adds the locations a provider finds to a table.
struct Follower {
    table: Weak<QueryTable>,
    regions: Arc<Regions>,
    provider: Arc<dyn LocationProvider>,
}

impl UpdateSource for Follower {
    /// Behavior: io.deephaven.engine.table.impl.SourceTable.LocationChangePoller#instrumentedRefresh
    fn refresh(&self) {
        let Some(table) = self.table.upgrade() else {
            return;
        };
        if table.is_failed() {
            return;
        }
        let found = self.provider.poll();
        match found.and_then(|locations| self.regions.add(locations)) {
            Ok(added) if added.is_empty() => {}
            Ok(added) => table.notify(TableUpdate {
                added,
                ..TableUpdate::empty()
            }),
            Err(failure) => table.fail(failure),
        }
    }
}

/// One column of a stored table: the same column of every region.
///
/// Behavior: io.deephaven.engine.table.impl.sources.regioned.RegionedColumnSourceBase and the
/// `RegionedColumnSource*` of each type, whose `fillChunk` looks up the region of each row
/// key
struct RegionedSource {
    column_type: ColumnType,
    column: usize,
    regions: Arc<Regions>,
}

impl RegionedSource {
    /// Reads the rows `rows`, counted from the first row of region `region`, onto
    /// `pieces`.
    fn read_region(
        &self,
        region: usize,
        rows: &RowSet,
        pieces: &mut Vec<ArrayRef>,
    ) -> Result<(), TableFailure> {
        let (Some(first), Some(last)) = (rows.first_row_key(), rows.last_row_key()) else {
            return Ok(());
        };
        let base = first_row_key(region);
        let location = self.regions.get(region).ok_or_else(|| {
            let first = base + first;
            failure(format!("row key {first} is in no location of the table"))
        })?;
        let location = location.as_ref();
        if last as u64 >= location.size() {
            return Err(failure(format!(
                "row key {} is outside {}, which has {} rows",
                base + last,
                location.name(),
                location.size()
            )));
        }
        let start = pieces.len();
        match rows.as_single_range() {
            Some(range) => {
                let rows = range.first() as u64..range.last() as u64 + 1;
                pieces.push(location.read(self.column, rows)?);
            }
            None => location.read_rows(self.column, rows, pieces)?,
        }
        let read = &pieces[start..];
        let expected = self.column_type.arrow_type();
        let size = rows.size() as usize;
        let length: usize = read.iter().map(|piece| piece.len()).sum();
        let wrong = read.iter().find(|piece| piece.data_type() != &expected);
        if wrong.is_some() || length != size {
            let answered = wrong.unwrap_or(&read[0]).data_type();
            return Err(failure(format!(
                "{} answered {length} values of Arrow type {answered} for {size} rows of a column of type {:?}",
                location.name(),
                self.column_type
            )));
        }
        Ok(())
    }
}

impl ColumnSource for RegionedSource {
    fn column_type(&self) -> &ColumnType {
        &self.column_type
    }

    /// Reads the rows of each region at once, so that a location sees all the rows asked of
    /// it together, and concatenates the pieces once.
    fn chunk(&self, rows: &RowSet) -> Result<ArrayRef, TableFailure> {
        let (Some(first), Some(last)) = (rows.first_row_key(), rows.last_row_key()) else {
            return Ok(new_empty_array(&self.column_type.arrow_type()));
        };
        if first < 0 {
            return Err(failure(format!(
                "row key {first} is in no location of the table"
            )));
        }
        let mut pieces = Vec::new();
        let region = (first >> ROW_BITS) as usize;
        let base = first_row_key(region);
        if last >> ROW_BITS == first >> ROW_BITS {
            // one region: the rows as they are, counted from its first row
            if base == 0 {
                self.read_region(region, rows, &mut pieces)?;
            } else {
                let rows = rows
                    .shift(-base)
                    .map_err(|error| failure(error.to_string()))?;
                self.read_region(region, &rows, &mut pieces)?;
            }
        } else {
            // the ranges of each region in turn, cut where a region ends
            let mut region = region;
            let mut in_region: Vec<RowRange> = Vec::new();
            for range in rows.ranges() {
                let mut from = range.first();
                while from <= range.last() {
                    let at = (from >> ROW_BITS) as usize;
                    if at != region {
                        let ranges = RowSet::from_ranges(in_region.drain(..));
                        self.read_region(region, &ranges, &mut pieces)?;
                        region = at;
                    }
                    let base = first_row_key(region);
                    let to = range.last().min(base | (MAX_LOCATION_ROWS as RowKey - 1));
                    in_region.push(RowRange::new(from - base, to - base));
                    from = to + 1;
                }
            }
            let ranges = RowSet::from_ranges(in_region);
            self.read_region(region, &ranges, &mut pieces)?;
        }
        match pieces.as_slice() {
            [] => Ok(new_empty_array(&self.column_type.arrow_type())),
            [one] => Ok(one.clone()),
            many => {
                let arrays: Vec<&dyn Array> = many.iter().map(|piece| piece.as_ref()).collect();
                concat(&arrays).map_err(|error| failure(error.to_string()))
            }
        }
    }

    fn prev_chunk(&self, rows: &RowSet) -> Result<ArrayRef, TableFailure> {
        self.chunk(rows)
    }

    /// The distinct keys read once in key order, by [`Self::chunk`], and each key's value
    /// taken from them; a key's place among them comes from sorting the keys with their
    /// positions, not from a search for each key.
    fn chunk_by_keys(&self, keys: &[RowKey], use_prev: bool) -> Result<ArrayRef, TableFailure> {
        let mut sorted: Vec<(RowKey, usize)> = keys
            .iter()
            .enumerate()
            .filter(|(_, key)| **key != NULL_ROW_KEY)
            .map(|(position, key)| (*key, position))
            .collect();
        sorted.sort_unstable();
        let mut distinct: Vec<RowKey> = Vec::with_capacity(sorted.len());
        let mut places: Vec<Option<u64>> = vec![None; keys.len()];
        for (key, position) in sorted {
            if distinct.last() != Some(&key) {
                distinct.push(key);
            }
            places[position] = Some(distinct.len() as u64 - 1);
        }
        let distinct = RowSet::from_keys(distinct);
        let values = if use_prev {
            self.prev_chunk(&distinct)?
        } else {
            self.chunk(&distinct)?
        };
        let places = UInt64Array::from(places);
        take(values.as_ref(), &places, None).map_err(|error| failure(error.to_string()))
    }
}
