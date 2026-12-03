//! The column sources this family adds: formulas computed on read, formulas computed on read
//! and remembered by input value, and constants; and the table a formula is evaluated against.

use super::failure;
use super::plan::RowVariables;
use crate::table::{forget_reads_through, register_reads_through};
use arrow::array::{new_empty_array, ArrayRef, Int64Array, UInt32Array};
use arrow::datatypes::DataType;
use arrow::row::{RowConverter, SortField};
use oxhaven_column::FlatSource;
use oxhaven_contracts::expr::Formula;
use oxhaven_contracts::graph::{Dependency, UpdateGraph};
use oxhaven_contracts::rowset::{RowKey, RowSet, NULL_ROW_KEY};
use oxhaven_contracts::schema::{ColumnType, TableDefinition};
use oxhaven_contracts::table::{
    ColumnSource, Table, TableAttributes, TableFailure, UpdateListener,
};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

// The sources of this module that compute their values on read are registered as sources
// that do not hold their values, so that `select` copies them: see `crate::table::holds_values`.

/// Whose rows a formula sees when it asks for row positions and keys.
#[derive(Clone)]
enum Rows {
    /// The rows of the table the operation was applied to, current or previous.
    Of(Arc<dyn Table>),
    /// A fixed set, for a static result that addresses its rows differently from its parent.
    Fixed(Arc<RowSet>),
}

/// The table a formula of one operation is evaluated against: the columns it could name at
/// its place in the column list, over the parent's rows.
///
/// Behavior: the `columnsOfInterest` and `rowSet` that
/// io.deephaven.engine.table.impl.select.SelectColumn#initInputs gives a column.
#[derive(Clone)]
pub(super) struct FormulaInput {
    definition: TableDefinition,
    columns: Vec<Arc<dyn ColumnSource>>,
    rows: Rows,
}

impl FormulaInput {
    pub(super) fn over(
        parent: &Arc<dyn Table>,
        definition: TableDefinition,
        columns: Vec<Arc<dyn ColumnSource>>,
    ) -> Self {
        Self {
            definition,
            columns,
            rows: Rows::Of(parent.clone()),
        }
    }

    pub(super) fn fixed(
        rows: RowSet,
        definition: TableDefinition,
        columns: Vec<Arc<dyn ColumnSource>>,
    ) -> Self {
        Self {
            definition,
            columns,
            rows: Rows::Fixed(Arc::new(rows)),
        }
    }
}

impl Dependency for FormulaInput {
    fn satisfied(&self, step: u64) -> bool {
        match &self.rows {
            Rows::Of(parent) => parent.satisfied(step),
            Rows::Fixed(_) => true,
        }
    }
}

impl Table for FormulaInput {
    fn definition(&self) -> &TableDefinition {
        &self.definition
    }

    fn row_set(&self) -> Arc<RowSet> {
        match &self.rows {
            Rows::Of(parent) => parent.row_set(),
            Rows::Fixed(rows) => rows.clone(),
        }
    }

    fn prev_row_set(&self) -> Arc<RowSet> {
        match &self.rows {
            Rows::Of(parent) => parent.prev_row_set(),
            Rows::Fixed(rows) => rows.clone(),
        }
    }

    fn column(&self, index: usize) -> Arc<dyn ColumnSource> {
        self.columns[index].clone()
    }

    fn is_refreshing(&self) -> bool {
        match &self.rows {
            Rows::Of(parent) => parent.is_refreshing(),
            Rows::Fixed(_) => false,
        }
    }

    fn attributes(&self) -> TableAttributes {
        TableAttributes::default()
    }

    fn update_graph(&self) -> Option<Arc<dyn UpdateGraph>> {
        match &self.rows {
            Rows::Of(parent) => parent.update_graph(),
            Rows::Fixed(_) => None,
        }
    }

    /// Nothing listens to a formula's input: the operation listens to the parent.
    fn add_listener(&self, _listener: &Arc<dyn UpdateListener>) {}
}

/// A column whose values are computed from a formula each time they are read, and stored
/// nowhere. A formula that fails makes the read fail, and only for the rows asked for.
///
/// Behavior: io.deephaven.engine.table.impl.sources.ViewColumnSource, as made by
/// io.deephaven.engine.table.impl.select.AbstractFormulaColumn#getDataView
pub(super) struct FormulaSource {
    formula: Arc<dyn Formula>,
    input: FormulaInput,
}

impl FormulaSource {
    pub(super) fn shared(formula: Arc<dyn Formula>, input: FormulaInput) -> Arc<dyn ColumnSource> {
        register_reads_through(Self { formula, input })
    }
}

impl Drop for FormulaSource {
    fn drop(&mut self) {
        forget_reads_through(self);
    }
}

impl ColumnSource for FormulaSource {
    fn column_type(&self) -> &ColumnType {
        self.formula.result_type()
    }

    fn chunk(&self, rows: &RowSet) -> Result<ArrayRef, TableFailure> {
        self.formula.evaluate(&self.input, rows, false)
    }

    /// Behavior: io.deephaven.engine.table.impl.sources.ViewColumnSource#getPrev: the formula
    /// over the previous values of its inputs and the previous rows.
    fn prev_chunk(&self, rows: &RowSet) -> Result<ArrayRef, TableFailure> {
        self.formula.evaluate(&self.input, rows, true)
    }
}

/// What a [`LazySource`] has computed so far: one result per distinct tuple of input values.
struct Remembered {
    /// Encodes a tuple of input values as bytes that are equal exactly when the values are.
    /// `None` for a formula that reads no column and uses no row variable, whose only
    /// tuple is the empty one.
    encoder: Option<RowConverter>,
    /// Where the result for each encoded tuple is: an array of `results` and an index in it.
    places: BTreeMap<Vec<u8>, (usize, usize)>,
    results: Vec<ArrayRef>,
}

/// A column computed from a formula on read, like [`FormulaSource`], that remembers every
/// result by the values of the formula's input columns and never computes one twice. Results
/// are remembered for as long as the column lives, and by previous-value reads too.
///
/// Behavior: io.deephaven.engine.table.impl.select.AbstractFormulaColumn#getLazyView and the
/// `__lazyResultCache` of the class that
/// io.deephaven.engine.table.impl.select.DhFormulaColumn#generateClassBody writes. Java keys
/// its cache by the boxed input values, so every NaN is one key; here NaNs with different
/// bit patterns are different keys, which costs a recomputation and changes no result.
///
/// The key is what Java passes to `applyFormulaPerItem`
/// (`DhFormulaColumn#generateFillChunkHelper` and `#generateAppropriateGetMethod`, with
/// `#visitFormulaParameters`): the row variables the formula uses and the values of the
/// columns it reads at the row. The column arrays it reads and the query scope are fields
/// of Java's formula and no part of the key, so a result is remembered through a change of
/// a column array; `validate_safe_for_refresh` lets a column array through only for a
/// static or a blink table. `i` is the `int` of `ii`, so the row's position stands for
/// both here.
pub(super) struct LazySource {
    formula: Arc<dyn Formula>,
    input: FormulaInput,
    /// The input's columns that the formula reads at the current row.
    reads: Vec<Arc<dyn ColumnSource>>,
    /// The row variables the formula uses.
    row_variables: RowVariables,
    remembered: Mutex<Remembered>,
}

impl LazySource {
    pub(super) fn shared(
        formula: Arc<dyn Formula>,
        input: FormulaInput,
        row_variables: RowVariables,
    ) -> Result<Arc<dyn ColumnSource>, TableFailure> {
        let reads = formula
            .columns()
            .iter()
            .map(|name| {
                input
                    .definition
                    .index_of(name)
                    .map(|index| input.columns[index].clone())
                    .ok_or_else(|| failure(format!("the formula reads a missing column {name}")))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let variables = usize::from(row_variables.position) + usize::from(row_variables.key);
        let fields: Vec<SortField> = reads
            .iter()
            .map(|source| SortField::new(source.column_type().arrow_type()))
            .chain(std::iter::repeat_n(
                SortField::new(DataType::Int64),
                variables,
            ))
            .collect();
        let encoder = if fields.is_empty() {
            None
        } else {
            Some(RowConverter::new(fields).map_err(|e| failure(e.to_string()))?)
        };
        Ok(register_reads_through(Self {
            formula,
            input,
            reads,
            row_variables,
            remembered: Mutex::new(Remembered {
                encoder,
                places: BTreeMap::new(),
                results: Vec::new(),
            }),
        }))
    }

    fn read(&self, rows: &RowSet, use_prev: bool) -> Result<ArrayRef, TableFailure> {
        let size = rows.size() as usize;
        if size == 0 {
            return Ok(new_empty_array(&self.column_type().arrow_type()));
        }
        let mut inputs = self
            .reads
            .iter()
            .map(|source| {
                if use_prev {
                    source.prev_chunk(rows)
                } else {
                    source.chunk(rows)
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        if self.row_variables.position {
            let all = if use_prev {
                self.input.prev_row_set()
            } else {
                self.input.row_set()
            };
            let positions = all.invert(rows).map_err(|e| failure(e.to_string()))?;
            inputs.push(Arc::new(Int64Array::from_iter_values(positions.iter())));
        }
        if self.row_variables.key {
            inputs.push(Arc::new(Int64Array::from_iter_values(rows.iter())));
        }

        let mut remembered = self
            .remembered
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let keys: Vec<Vec<u8>> = match &mut remembered.encoder {
            None => vec![Vec::new(); size],
            Some(encoder) => {
                let encoded = encoder
                    .convert_columns(&inputs)
                    .map_err(|e| failure(e.to_string()))?;
                encoded.iter().map(|row| row.as_ref().to_vec()).collect()
            }
        };

        // The first row of each tuple not seen before, in row order.
        let mut unseen: BTreeMap<&[u8], usize> = BTreeMap::new();
        let mut first_rows = Vec::new();
        for (position, key) in keys.iter().enumerate() {
            if !remembered.places.contains_key(key) && !unseen.contains_key(key.as_slice()) {
                unseen.insert(key, first_rows.len());
                first_rows.push(position as RowKey);
            }
        }
        if !first_rows.is_empty() {
            let positions = RowSet::from_keys(first_rows.iter().copied());
            let compute = rows.sub_set_for_positions(&positions, false);
            let computed = self.formula.evaluate(&self.input, &compute, use_prev)?;
            if computed.len() != first_rows.len() {
                return Err(failure(format!(
                    "the formula returned {} values for {} rows",
                    computed.len(),
                    first_rows.len()
                )));
            }
            let batch = remembered.results.len();
            remembered.results.push(computed);
            for (key, index) in unseen {
                remembered.places.insert(key.to_vec(), (batch, index));
            }
        }

        let places: Vec<(usize, usize)> = keys.iter().map(|key| remembered.places[key]).collect();
        let results: Vec<&dyn arrow::array::Array> = remembered
            .results
            .iter()
            .map(|result| result.as_ref())
            .collect();
        arrow::compute::interleave(&results, &places).map_err(|e| failure(e.to_string()))
    }
}

impl Drop for LazySource {
    fn drop(&mut self) {
        forget_reads_through(self);
    }
}

impl ColumnSource for LazySource {
    fn column_type(&self) -> &ColumnType {
        self.formula.result_type()
    }

    fn chunk(&self, rows: &RowSet) -> Result<ArrayRef, TableFailure> {
        self.read(rows, false)
    }

    fn prev_chunk(&self, rows: &RowSet) -> Result<ArrayRef, TableFailure> {
        self.read(rows, true)
    }
}

/// A column with the same value in every row, now and on the previous cycle.
///
/// Behavior: io.deephaven.engine.table.impl.sources.SingleValueColumnSource as filled by
/// io.deephaven.engine.table.impl.select.analyzers.ConstantColumnLayer
pub(super) struct ConstantSource {
    column_type: ColumnType,
    /// One element.
    value: ArrayRef,
}

impl ConstantSource {
    /// Evaluates `formula`, which reads no column and no row variable, once.
    ///
    /// Behavior: io.deephaven.engine.table.impl.select.analyzers.ConstantColumnLayer#initialize,
    /// which reads the formula at row key 0 whatever rows the table has.
    pub(super) fn evaluate(
        formula: &Arc<dyn Formula>,
        definition: TableDefinition,
        columns: Vec<Arc<dyn ColumnSource>>,
    ) -> Result<Arc<dyn ColumnSource>, TableFailure> {
        let row = RowSet::from_keys([0]);
        let input = FormulaInput::fixed(row.clone(), definition, columns);
        let value = formula.evaluate(&input, &row, false)?;
        if value.len() != 1 {
            return Err(failure(format!(
                "the formula returned {} values for one row",
                value.len()
            )));
        }
        Ok(Arc::new(Self {
            column_type: formula.result_type().clone(),
            value,
        }))
    }

    fn repeat(&self, count: usize) -> Result<ArrayRef, TableFailure> {
        let indices = UInt32Array::from(vec![0u32; count]);
        arrow::compute::take(self.value.as_ref(), &indices, None)
            .map_err(|e| failure(e.to_string()))
    }
}

impl ColumnSource for ConstantSource {
    fn column_type(&self) -> &ColumnType {
        &self.column_type
    }

    fn chunk(&self, rows: &RowSet) -> Result<ArrayRef, TableFailure> {
        self.repeat(rows.size() as usize)
    }

    fn prev_chunk(&self, rows: &RowSet) -> Result<ArrayRef, TableFailure> {
        self.repeat(rows.size() as usize)
    }

    fn chunk_by_keys(&self, keys: &[RowKey], _use_prev: bool) -> Result<ArrayRef, TableFailure> {
        let indices: UInt32Array = keys
            .iter()
            .map(|&key| (key != NULL_ROW_KEY).then_some(0u32))
            .collect();
        arrow::compute::take(self.value.as_ref(), &indices, None)
            .map_err(|e| failure(e.to_string()))
    }
}

/// A column of a parent that is not flat, read by position: position `p` has the value of
/// the parent's `p`th row. How a flat static result reads the columns of its parent.
///
/// A read of positions is a read of the parent's rows at those positions, so a read of all
/// of them is one read of the parent's row set, not a lookup of each key.
///
/// Behavior: io.deephaven.engine.table.impl.util.WrappedRowSetRowRedirection over a static
/// table's row set
pub(super) struct AtPosition {
    /// The parent's rows.
    pub(super) rows: Arc<RowSet>,
    pub(super) inner: Arc<dyn ColumnSource>,
}

impl AtPosition {
    /// The parent's key at each of `positions`, `NULL_ROW_KEY` beyond its rows.
    fn keys_at(&self, positions: &[RowKey]) -> Vec<RowKey> {
        positions
            .iter()
            .map(|&position| {
                u64::try_from(position)
                    .ok()
                    .and_then(|position| self.rows.get(position))
                    .unwrap_or(NULL_ROW_KEY)
            })
            .collect()
    }

    fn read(&self, positions: &RowSet, use_prev: bool) -> Result<ArrayRef, TableFailure> {
        let read = |keys: &RowSet| {
            if use_prev {
                self.inner.prev_chunk(keys)
            } else {
                self.inner.chunk(keys)
            }
        };
        let size = self.rows.size();
        match positions.last_row_key() {
            None => read(positions),
            // All the parent's rows.
            Some(last) if positions.size() == size && last as u64 + 1 == size => read(&self.rows),
            Some(last) if (last as u64) < size => {
                read(&self.rows.sub_set_for_positions(positions, false))
            }
            // A position beyond the parent's rows reads as null.
            Some(_) => {
                let keys = self.keys_at(&positions.iter().collect::<Vec<_>>());
                self.inner.chunk_by_keys(&keys, use_prev)
            }
        }
    }
}

impl ColumnSource for AtPosition {
    fn column_type(&self) -> &ColumnType {
        self.inner.column_type()
    }

    fn chunk(&self, rows: &RowSet) -> Result<ArrayRef, TableFailure> {
        self.read(rows, false)
    }

    fn prev_chunk(&self, rows: &RowSet) -> Result<ArrayRef, TableFailure> {
        self.read(rows, true)
    }

    fn chunk_by_keys(&self, keys: &[RowKey], use_prev: bool) -> Result<ArrayRef, TableFailure> {
        self.inner.chunk_by_keys(&self.keys_at(keys), use_prev)
    }
}

/// The values of a static column whose rows are those of a row set that is not flat, held
/// in one array in the row set's order: the `p`th key's value is at position `p`. A key
/// outside the row set reads as null, as from a column it was never written to.
///
/// Behavior: the storage of a static `update` of a table that is not flat,
/// io.deephaven.engine.table.impl.sources.SparseArrayColumnSource, which holds the same
/// values by key.
pub(super) struct InRowOrder {
    rows: Arc<RowSet>,
    values: FlatSource,
}

impl InRowOrder {
    /// `values` has one value for each of `rows`, in their order.
    pub(super) fn new(
        column_type: ColumnType,
        rows: Arc<RowSet>,
        values: ArrayRef,
    ) -> Result<Self, TableFailure> {
        if values.len() as u64 != rows.size() {
            return Err(failure(format!(
                "{} values for {} row keys",
                values.len(),
                rows.size()
            )));
        }
        Ok(Self {
            rows,
            values: FlatSource::new(column_type, values)?,
        })
    }
}

impl ColumnSource for InRowOrder {
    fn column_type(&self) -> &ColumnType {
        self.values.column_type()
    }

    fn chunk(&self, rows: &RowSet) -> Result<ArrayRef, TableFailure> {
        match self.rows.invert(rows) {
            Ok(positions) => self.values.chunk(&positions),
            // Some key is not one of the rows.
            Err(_) => self.chunk_by_keys(&rows.iter().collect::<Vec<_>>(), false),
        }
    }

    fn prev_chunk(&self, rows: &RowSet) -> Result<ArrayRef, TableFailure> {
        self.chunk(rows)
    }

    fn chunk_by_keys(&self, keys: &[RowKey], use_prev: bool) -> Result<ArrayRef, TableFailure> {
        let positions: Vec<RowKey> = keys
            .iter()
            .map(|&key| {
                self.rows
                    .find(key)
                    .map_or(NULL_ROW_KEY, |position| position as RowKey)
            })
            .collect();
        self.values.chunk_by_keys(&positions, use_prev)
    }
}
