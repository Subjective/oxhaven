//! Static tables built from data in memory.

use super::{arrange_columns, failure, reads_through, QueryTable, TableSpec};
use arrow::array::{new_empty_array, ArrayRef};
use arrow::record_batch::RecordBatch;
use oxhaven_column::{parallel, FlatSource};
use oxhaven_contracts::rowset::RowSet;
use oxhaven_contracts::schema::{ColumnDefinition, TableDefinition};
use oxhaven_contracts::table::{ColumnSource, TableFailure};
use std::sync::{Arc, Mutex, PoisonError};

/// A static table holding the rows of `batches`, in order, at row keys `0..size`.
///
/// Every batch must have exactly the columns of `definition`, by name, with the Arrow type
/// of the column's type. The order of a batch's columns does not matter.
///
/// Behavior: io.deephaven.engine.table.impl.InMemoryTable#from
pub fn in_memory_table(
    definition: TableDefinition,
    batches: &[RecordBatch],
) -> Result<Arc<QueryTable>, TableFailure> {
    static_table(definition, batches.to_vec(), false)
}

/// As [`in_memory_table`], for the rows a client uploaded. Java keeps those behind a row
/// redirection, so its columns are not in-memory columns: `select` and `update` copy such
/// a column where they would share a column of an [`in_memory_table`], and so a static
/// `select` of rows of this table always has the row keys `0..size`.
///
/// Behavior: the table of io.deephaven.server.arrow.ArrowFlightUtil.DoPutObserver, an
/// io.deephaven.extensions.barrage.table.BarrageRedirectedTable whose columns are
/// io.deephaven.engine.table.impl.sources.WritableRedirectedColumnSource
///
/// The table takes the batches: each column's parts are let go as soon as they are joined.
pub fn uploaded_table(
    definition: TableDefinition,
    batches: Vec<RecordBatch>,
) -> Result<Arc<QueryTable>, TableFailure> {
    static_table(definition, batches, true)
}

fn static_table(
    definition: TableDefinition,
    batches: Vec<RecordBatch>,
    redirected: bool,
) -> Result<Arc<QueryTable>, TableFailure> {
    let declared: Vec<&ColumnDefinition> = definition.columns().iter().collect();
    let size: usize = batches.iter().map(RecordBatch::num_rows).sum();
    // the parts of each column, in batch order
    let mut parts: Vec<Vec<ArrayRef>> = declared
        .iter()
        .map(|_| Vec::with_capacity(batches.len()))
        .collect();
    for batch in batches {
        for (index, part) in arrange_columns(&declared, &batch)?.into_iter().enumerate() {
            parts[index].push(part);
        }
    }
    // Each column is joined on its own thread, and its parts are dropped once it is.
    let parts: Vec<Mutex<Vec<ArrayRef>>> = parts.into_iter().map(Mutex::new).collect();
    let joined = parallel::map_pieces(declared.len(), |index| {
        let parts =
            std::mem::take(&mut *parts[index].lock().unwrap_or_else(PoisonError::into_inner));
        if parts.is_empty() {
            return Ok(new_empty_array(&declared[index].column_type.arrow_type()));
        }
        let parts: Vec<&dyn arrow::array::Array> = parts.iter().map(AsRef::as_ref).collect();
        arrow::compute::concat(&parts).map_err(|e| failure(e.to_string()))
    });

    let mut columns: Vec<Arc<dyn ColumnSource>> = Vec::with_capacity(declared.len());
    for (column, values) in declared.iter().zip(joined) {
        let source = FlatSource::new(column.column_type.clone(), values?)?;
        columns.push(if redirected {
            reads_through(source)
        } else {
            Arc::new(source)
        });
    }
    Ok(QueryTable::new_static(
        TableSpec::new(definition, RowSet::flat(size as u64), columns).flat(),
    ))
}

/// A static table of `size` rows and no columns.
///
/// Behavior: io.deephaven.engine.util.TableTools#emptyTable
pub fn empty_table(size: u64) -> Arc<QueryTable> {
    let definition = match TableDefinition::new(Vec::new()) {
        Ok(definition) => definition,
        Err(e) => panic!("{e}"),
    };
    QueryTable::new_static(TableSpec::new(definition, RowSet::flat(size), Vec::new()).flat())
}
