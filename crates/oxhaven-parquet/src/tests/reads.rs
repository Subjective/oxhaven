//! How a file's values are read: a few rows of a row group decoded alone, many ranges
//! picked from a row group decoded once, and the cache of decoded row groups. Every read
//! must answer what decoding the whole file answers.

use super::{cells_of, scratch};
use crate::cache;
use crate::location::ParquetLocation;
use crate::{read, ReadOptions};
use arrow::array::{
    ArrayRef, AsArray, Int64Array, RecordBatch, StringArray, Time64MicrosecondArray,
};
use arrow::datatypes::Int64Type;
use oxhaven_contracts::rowset::{RowRange, RowSet, NULL_ROW_KEY};
use oxhaven_contracts::table::Table;
use oxhaven_engine::source::TableLocation;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use std::path::Path;
use std::sync::Arc;

const GROUP_ROWS: usize = 1000;
const ROWS: usize = 4 * GROUP_ROWS;

/// The value of `Long` at a row: null every seventh row.
fn long(row: usize) -> Option<i64> {
    (row % 7 != 3).then_some(row as i64 * 3)
}

/// The value of `Text` at a row: null every fifth row.
fn text(row: usize) -> Option<String> {
    (row % 5 != 1).then(|| format!("t{row}"))
}

/// Writes `batch` in row groups of `GROUP_ROWS` rows and pages of 64 rows.
fn write_file(path: &Path, batch: RecordBatch) {
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(GROUP_ROWS))
        .set_data_page_row_count_limit(64)
        .set_write_batch_size(64)
        .build();
    let file = std::fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// A file of `ROWS` rows of `Long` and `Text` in four row groups.
fn four_groups(directory: &Path) -> String {
    let path = directory.join("groups.parquet");
    let longs: Int64Array = (0..ROWS).map(long).collect();
    let texts: StringArray = (0..ROWS).map(text).collect();
    let batch = RecordBatch::try_from_iter([
        ("Long", Arc::new(longs) as ArrayRef),
        ("Text", Arc::new(texts) as ArrayRef),
    ])
    .unwrap();
    write_file(&path, batch);
    path.to_str().unwrap().to_string()
}

fn expected_longs(rows: impl Iterator<Item = usize>) -> Vec<String> {
    let cell = |row| long(row).map_or("null".to_string(), |v| v.to_string());
    rows.map(cell).collect()
}

fn expected_texts(rows: impl Iterator<Item = usize>) -> Vec<String> {
    rows.map(|row| text(row).unwrap_or_else(|| "null".to_string()))
        .collect()
}

fn opened(path: &str) -> ParquetLocation {
    let table = read(path, &ReadOptions::default()).unwrap();
    let options = ReadOptions::default();
    ParquetLocation::open(Path::new(path), None, table.definition(), &options, &[]).unwrap()
}

#[test]
fn a_few_rows_of_a_row_group_are_decoded_alone_and_not_kept() {
    let directory = scratch("few-rows");
    let path = four_groups(&directory);
    let location = opened(&path);
    // rows 5 to 7 and 990 of the first group, and 3 rows of the third: few enough to be
    // decoded alone, across pages of the group
    let rows = RowSet::from_ranges([
        RowRange::new(5, 7),
        RowRange::new(990, 990),
        RowRange::new(2500, 2502),
    ]);
    let mut pieces = Vec::new();
    location.read_rows(0, &rows, &mut pieces).unwrap();
    location.read_rows(1, &rows, &mut pieces).unwrap();
    let longs: Vec<Option<i64>> = pieces[..2]
        .iter()
        .flat_map(|piece| piece.as_primitive::<Int64Type>().iter().collect::<Vec<_>>())
        .collect();
    let wanted = [5, 6, 7, 990, 2500, 2501, 2502];
    assert_eq!(longs, wanted.map(long));
    let texts: Vec<Option<String>> = pieces[2..]
        .iter()
        .flat_map(|piece| {
            let piece = piece.as_string::<i32>().iter();
            piece.map(|v| v.map(str::to_string)).collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(texts, wanted.map(text));
    assert_eq!(cache::held_by(location.id()), 0, "nothing is kept");

    // a read of most of a row group decodes it whole and keeps it, until the location goes
    let most = RowSet::from_range(1000, 1899);
    let mut pieces = Vec::new();
    location.read_rows(0, &most, &mut pieces).unwrap();
    assert_eq!(pieces.len(), 1);
    assert!(cache::held_by(location.id()) > 0);
    let id = location.id();
    drop(location);
    assert_eq!(cache::held_by(id), 0);
}

#[test]
fn rows_of_many_ranges_are_picked_from_each_row_group_once() {
    let directory = scratch("many-ranges");
    let path = four_groups(&directory);
    let table = read(&path, &ReadOptions::default()).unwrap();
    // every third row, which a filter leaves, then runs that cross row groups
    let mut ranges: Vec<RowRange> = (0..ROWS as i64 / 2)
        .step_by(3)
        .map(|row| RowRange::new(row, row))
        .collect();
    ranges.push(RowRange::new(2990, 3010));
    ranges.push(RowRange::new(3500, ROWS as i64 - 1));
    let rows = RowSet::from_ranges(ranges);
    let positions = || rows.iter().map(|key| key as usize);
    assert_eq!(cells_of(&table, "Long", &rows), expected_longs(positions()));
    assert_eq!(cells_of(&table, "Text", &rows), expected_texts(positions()));
    // the same rows again, now from the row groups the first read kept
    assert_eq!(cells_of(&table, "Long", &rows), expected_longs(positions()));

    // keys in any order, repeated, and null
    let keys = [3999, 0, NULL_ROW_KEY, 1500, 0, 2001, 999];
    let index = table.definition().index_of("Long").unwrap();
    let values = table.column(index).chunk_by_keys(&keys, false).unwrap();
    let values: Vec<Option<i64>> = values.as_primitive::<Int64Type>().iter().collect();
    let expected: Vec<Option<i64>> = keys
        .iter()
        .map(|key| {
            (*key != NULL_ROW_KEY)
                .then(|| long(*key as usize))
                .flatten()
        })
        .collect();
    assert_eq!(values, expected);
}

#[test]
fn a_value_that_cannot_be_read_fails_a_read_of_any_row_of_its_row_group() {
    // a time of day past the end of the day, in the last row of the only row group
    let directory = scratch("bad-time");
    let path = directory.join("times.parquet");
    let mut micros: Vec<i64> = (0..GROUP_ROWS as i64).collect();
    micros[GROUP_ROWS - 1] = 86_400_000_000;
    let times = Time64MicrosecondArray::from(micros);
    let batch = RecordBatch::try_from_iter([("When", Arc::new(times) as ArrayRef)]).unwrap();
    write_file(&path, batch);
    let table = read(path.to_str().unwrap(), &ReadOptions::default()).unwrap();
    // the first row alone is fine, but the row group is decoded whole, as before
    let error = table
        .column(0)
        .chunk(&RowSet::from_range(0, 0))
        .unwrap_err();
    assert!(error.message.contains("NanoOfDay"), "{}", error.message);
}
