//! Aggregation. Task 3.6, extended by 4.1.
//!
//! [`aggregate`] is `Table#aggBy`: it groups the rows of a table by key columns and
//! computes one result column per aggregation, and keeps the result up to date as the
//! table changes.
//!
//! | Part | What it does |
//! | --- | --- |
//! | [`aggregate`] | Checks the request, picks the operators, builds the result table |
//! | `aggregator` | The framework: keys to slots, rows to operators, operator answers to result rows |
//! | `keys` | The slot of each key, in first-seen order |
//! | [`AggOperator`] | What one aggregation implements |
//! | [`Run`], [`Values`], [`Scalar`] | Column values as an operator sees them, whatever the column type |
//! | `sum`, `min_max`, `first_last` | The operators: count, sum, abs sum, avg; min, max; first, last |
//! | `var` | Variance and standard deviation |
//! | `big` | Sum, abs sum, avg, variance and standard deviation of `BigDecimal` and `BigInteger` |
//! | `distinct` | Count distinct, distinct, unique, median and percentile, over a sorted multiset per group |
//! | `count_where` | Count where: the rows of each group that pass filters |
//! | `weighted` | Weighted average and weighted sum, which read a weight column too |
//! | `sorted` | Sorted first and sorted last, which read sort columns and an output column |
//! | `group` | Group, and with it [`group_by`]: the values of each group as a vector |
//! | `formula` | Formula: a formula over the values of each group as vectors, in both of Java's forms |
//!
//! # Adding an aggregation
//!
//! 1. Implement [`AggOperator`]. It is given the rows of one group at a time as a [`Run`]
//!    and answers with an [`Effect`]. Read values through `Run::longs`, `Run::doubles`,
//!    `Run::bools` or `Run::scalars`, so one implementation serves every column type.
//! 2. Decide what the operator needs. If a group's result can always be brought up to date
//!    from the rows that came and went, implement `add` and `remove` and nothing else. If a
//!    removal can leave it unable to answer, return `true` from `needs_group_rows` and
//!    [`Effect::RECOMPUTE`] when that happens; `recompute` is then called with the rows of
//!    the group. The framework keeps the rows of every group only if some operator of the
//!    aggregation asks.
//! 3. Add a variant to [`AggSpec`] and an arm to `make_operator`, where the operator for
//!    the input column's type and the kind of parent is chosen and unsupported types are
//!    refused. An operator that reads a second column gets it as the weight of its
//!    [`Run`]s; one that reads columns itself names them in `Planned::reads`, so that it is
//!    told when they are modified.
//!
//! `Table#groupBy` is [`group_by`]: the `group` aggregation of every column that is not
//! grouped by.
//!
//! Not here: the aggregation whose results are tables (`Partition`): there are no
//! partitioned tables. Nor `FirstRowKey`, `LastRowKey`, the
//! approximate percentile, t-digest and freeze; and, of a column of
//! vectors or arrays, every aggregation but `first`, `last`, `group` and the output of a
//! sorted first or last. The gRPC handler refuses each of them by name.

mod aggregator;
mod big;
mod count_where;
mod distinct;
mod first_last;
mod formula;
mod group;
pub(crate) mod keys;
mod min_max;
mod operator;
mod periods;
pub(crate) mod slot_source;
mod sorted;
mod sum;
mod values;
mod var;
mod weighted;

#[cfg(test)]
mod tests;

pub use big::{BigAvg, BigSum, BigVar};
pub use count_where::CountWhere;
pub use distinct::{SetMode, SortedValues};
pub use first_last::{FirstLast, FirstLastCell, FirstLastMode, ShownRows};
pub use formula::{FormulaAgg, FormulaConstant, FormulaSource};
pub use group::Group;
pub use min_max::MinMax;
pub use operator::{AggOperator, Effect, GroupReader};
pub use slot_source::release_previous_values;
pub use sorted::{SortColumn, SortedFirstLast};
pub use sum::{BooleanSum, Count, FloatAvg, FloatSum, LongAvg, LongSum};
pub use values::{build, Run, Scalar, Shape, Values};
pub use var::Var;
pub use weighted::{WeightedFloat, WeightedLongSum};

use crate::ops::filter::RowFilters;
use crate::ops::partitioned::{Partition, ResultLink};
use crate::ops::select::ArrayFormula;
use crate::table::{memoized, CopyType, QueryTable, TableSpec, UnaryOperator};
use aggregator::{Aggregator, Layout, Planned};
use oxhaven_contracts::expr::{FormulaCompiler, FormulaError};
use oxhaven_contracts::rowset::RowSet;
use oxhaven_contracts::schema::{ColumnDefinition, ColumnType, TableClass, TableDefinition};
use oxhaven_contracts::table::{Table, TableAttributes, TableFailure};
use oxhaven_contracts::unported;
use oxhaven_contracts::update::TableUpdate;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError, Weak};

/// An aggregation of one input column into one output column.
///
/// Behavior: the `io.deephaven.api.agg.spec.AggSpec` implementations of the same names.
#[derive(Clone, PartialEq, Debug)]
#[non_exhaustive]
pub enum AggSpec {
    /// The sum of the non-null values. See [`LongSum`], [`FloatSum`], [`BooleanSum`].
    Sum,
    /// The sum of the absolute values of the non-null values. See [`LongSum`],
    /// [`FloatSum`], [`BooleanSum`].
    AbsSum,
    /// The mean of the non-null values. See [`LongAvg`], [`FloatAvg`].
    Avg,
    /// The least non-null value. See [`MinMax`].
    Min,
    /// The greatest non-null value. See [`MinMax`].
    Max,
    /// The value in the group's first row. See [`FirstLast`].
    First,
    /// The value in the group's last row. See [`FirstLast`].
    Last,
    /// The sample variance of the non-null values. See [`Var`].
    Var,
    /// The sample standard deviation of the non-null values. See [`Var`].
    Std,
    /// The median of the non-null values. See [`SortedValues`].
    Median { average_evenly_divided: bool },
    /// A percentile, between 0 and 1, of the non-null values. See [`SortedValues`].
    Percentile {
        percentile: f64,
        average_evenly_divided: bool,
    },
    /// The number of distinct values. See [`SortedValues`].
    CountDistinct { count_nulls: bool },
    /// The only distinct value; null for a group without values, and `non_unique` for one
    /// with several. See [`SortedValues`] and [`Sentinel`].
    Unique {
        include_nulls: bool,
        non_unique: Sentinel,
    },
    /// The distinct values, sorted, as a vector. See [`SortedValues`].
    Distinct { include_nulls: bool },
    /// The average weighted by another column. See [`WeightedFloat`].
    WeightedAvg { weight: String },
    /// The sum weighted by another column. See [`WeightedFloat`], [`WeightedLongSum`].
    WeightedSum { weight: String },
    /// The value in the row that sorts first by the columns given, ascending. See
    /// [`SortedFirstLast`].
    SortedFirst { columns: Vec<String> },
    /// The value in the row that sorts last by the columns given, ascending. See
    /// [`SortedFirstLast`].
    SortedLast { columns: Vec<String> },
    /// The values of the group's rows, in row order, as a vector. See [`Group`].
    Group,
    /// A formula of the input column's values in the group as a vector, which the formula
    /// names by `param_token`: `sum(each)` with the token `each`. See [`FormulaAgg`].
    Formula {
        formula: String,
        param_token: String,
    },
}

/// The value `unique` shows for a group with more than one distinct value, as a client
/// gives it: a value of one of these types, which need not be the column's.
///
/// Behavior: io.deephaven.api.object.UnionObject, as
/// io.deephaven.server.table.ops.AggSpecAdapter#adapt(AggSpecNonUniqueSentinel) makes one
#[derive(Clone, PartialEq, Debug)]
pub enum Sentinel {
    Null,
    Boolean(bool),
    Byte(i8),
    Char(u16),
    Short(i16),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    String(String),
}

impl Sentinel {
    /// The Java class of the value, as an error names it.
    fn java_class(&self) -> &'static str {
        match self {
            Sentinel::Null => "null",
            Sentinel::Boolean(_) => "java.lang.Boolean",
            Sentinel::Byte(_) => "java.lang.Byte",
            Sentinel::Char(_) => "java.lang.Character",
            Sentinel::Short(_) => "java.lang.Short",
            Sentinel::Int(_) => "java.lang.Integer",
            Sentinel::Long(_) => "java.lang.Long",
            Sentinel::Float(_) => "java.lang.Float",
            Sentinel::Double(_) => "java.lang.Double",
            Sentinel::String(_) => "java.lang.String",
        }
    }

    fn text(&self) -> String {
        match self {
            Sentinel::Null => "null".to_string(),
            Sentinel::Boolean(v) => v.to_string(),
            Sentinel::Byte(v) => v.to_string(),
            Sentinel::Char(v) => String::from_utf16_lossy(&[*v]),
            Sentinel::Short(v) => v.to_string(),
            Sentinel::Int(v) => v.to_string(),
            Sentinel::Long(v) => v.to_string(),
            Sentinel::Float(v) => format!("{v:?}"),
            Sentinel::Double(v) => format!("{v:?}"),
            Sentinel::String(v) => v.clone(),
        }
    }

    /// The value as an exact integer, if it is a number without a fraction. `Err` for a
    /// NaN or an infinity, which Java cannot make a `BigDecimal` of.
    fn integer(&self) -> Result<Option<i128>, ()> {
        let float = |v: f64| {
            if !v.is_finite() {
                Err(())
            } else if v.fract() == 0.0 {
                // A finite double without a fraction is an integer of at most 1024 bits;
                // beyond 127 of them it is out of every range asked about.
                Ok(Some(if v.abs() < 1e38 {
                    v as i128
                } else if v > 0.0 {
                    i128::MAX
                } else {
                    i128::MIN
                }))
            } else {
                Ok(None)
            }
        };
        match self {
            Sentinel::Byte(v) => Ok(Some(i128::from(*v))),
            Sentinel::Short(v) => Ok(Some(i128::from(*v))),
            Sentinel::Int(v) => Ok(Some(i128::from(*v))),
            Sentinel::Long(v) => Ok(Some(i128::from(*v))),
            Sentinel::Float(v) => float(f64::from(*v)),
            Sentinel::Double(v) => float(*v),
            _ => Ok(None),
        }
    }

    /// The value as a `double`, if it is a number: an integer converted, a `float` widened.
    fn double(&self) -> Option<f64> {
        match self {
            Sentinel::Byte(v) => Some(f64::from(*v)),
            Sentinel::Short(v) => Some(f64::from(*v)),
            Sentinel::Int(v) => Some(f64::from(*v)),
            Sentinel::Long(v) => Some(*v as f64),
            Sentinel::Float(v) => Some(f64::from(*v)),
            Sentinel::Double(v) => Some(*v),
            _ => None,
        }
    }
}

/// The Java class Java's errors name for a column type that can have a sentinel.
fn boxed_class(column_type: &ColumnType) -> &'static str {
    match column_type {
        ColumnType::Boolean => "java.lang.Boolean",
        ColumnType::Byte => "java.lang.Byte",
        ColumnType::Char => "java.lang.Character",
        ColumnType::Short => "java.lang.Short",
        ColumnType::Int => "java.lang.Integer",
        ColumnType::Long => "java.lang.Long",
        ColumnType::Float => "java.lang.Float",
        ColumnType::Double => "java.lang.Double",
        ColumnType::String => "java.lang.String",
        ColumnType::Instant => "java.time.Instant",
        _ => "java.lang.Object",
    }
}

/// The sentinel as a value of a column of `column_type`, for the output column `output`.
///
/// A sentinel of the column's own type is taken as it is, and one that is the type's null
/// value (`Byte.MIN_VALUE` and the like, `Character.MAX_VALUE`, `-Float.MAX_VALUE`) is a
/// null. A number for a column of another numeric type is converted if it is in the range
/// of the column's type without its null value, and for an integer column has no
/// fraction; a NaN or an infinity is refused there, since Java cannot make a `BigDecimal`
/// of it. Anything else is refused: a number for a `char`, `Boolean`, `String` or
/// `Instant` column, and every sentinel a client can send for an `Instant` column.
///
/// Behavior: io.deephaven.engine.table.impl.by.AggregationProcessor#makeUniqueOperator,
/// #checkType and #isNumericallyCompatible, io.deephaven.engine.table.impl.by.UnionObjectUtils
fn sentinel_value(
    column_type: &ColumnType,
    sentinel: &Sentinel,
    output: &str,
) -> Result<Scalar, AggregateError> {
    let out_of_range = || {
        Err(AggregateError::InvalidSentinel(format!(
            "For result column {output} the Non Unique Sentinel {} is out of range for {}",
            sentinel.text(),
            boxed_class(column_type)
        )))
    };
    let integer_in = |min: i64, max: i64| match sentinel.integer() {
        Err(()) => Err(AggregateError::InvalidSentinel(format!(
            "For result column {output} the Non Unique Sentinel {} is infinite or NaN",
            sentinel.text()
        ))),
        Ok(Some(value)) if (i128::from(min)..=i128::from(max)).contains(&value) => {
            Ok(Scalar::Long(value as i64))
        }
        Ok(_) => out_of_range(),
    };
    // The null value of each integer type is its least value.
    let or_null = |value: i64, null: i64| {
        if value == null {
            Scalar::Null
        } else {
            Scalar::Long(value)
        }
    };
    match (column_type, sentinel) {
        (_, Sentinel::Null) => Ok(Scalar::Null),
        (ColumnType::Boolean, Sentinel::Boolean(v)) => Ok(Scalar::Bool(*v)),
        (ColumnType::String, Sentinel::String(v)) => Ok(Scalar::Str(v.as_str().into())),
        (ColumnType::Char, Sentinel::Char(v)) => Ok(or_null(i64::from(*v), i64::from(u16::MAX))),
        (ColumnType::Byte, Sentinel::Byte(v)) => Ok(or_null(i64::from(*v), i64::from(i8::MIN))),
        (ColumnType::Short, Sentinel::Short(v)) => Ok(or_null(i64::from(*v), i64::from(i16::MIN))),
        (ColumnType::Int, Sentinel::Int(v)) => Ok(or_null(i64::from(*v), i64::from(i32::MIN))),
        (ColumnType::Long, Sentinel::Long(v)) => Ok(or_null(*v, i64::MIN)),
        (ColumnType::Float, Sentinel::Float(v)) if *v == -f32::MAX => Ok(Scalar::Null),
        (ColumnType::Float, Sentinel::Float(v)) => Ok(Scalar::Double(f64::from(*v))),
        (ColumnType::Double, Sentinel::Double(v)) if *v == -f64::MAX => Ok(Scalar::Null),
        (ColumnType::Double, Sentinel::Double(v)) => Ok(Scalar::Double(*v)),
        (ColumnType::Byte, _) if sentinel.double().is_some() => {
            integer_in(i64::from(i8::MIN) + 1, i64::from(i8::MAX))
        }
        (ColumnType::Short, _) if sentinel.double().is_some() => {
            integer_in(i64::from(i16::MIN) + 1, i64::from(i16::MAX))
        }
        (ColumnType::Int, _) if sentinel.double().is_some() => {
            integer_in(i64::from(i32::MIN) + 1, i64::from(i32::MAX))
        }
        (ColumnType::Long, _) if sentinel.double().is_some() => integer_in(i64::MIN + 1, i64::MAX),
        (ColumnType::Float | ColumnType::Double, _) if sentinel.double().is_some() => {
            let value = sentinel.double().expect("a number");
            if !value.is_finite() {
                return Err(AggregateError::InvalidSentinel(format!(
                    "For result column {output} the Non Unique Sentinel {} is infinite or NaN",
                    sentinel.text()
                )));
            }
            // An integer always fits. Its conversion may round, as Java's does.
            if *column_type == ColumnType::Double {
                return Ok(Scalar::Double(value));
            }
            // `MIN_FINITE_FLOAT` is the value above `-Float.MAX_VALUE`, which is the null.
            let least = f64::from(f32::from_bits((-f32::MAX).to_bits() - 1));
            if value < least || value > f64::from(f32::MAX) {
                return out_of_range();
            }
            Ok(Scalar::Double(f64::from(value as f32)))
        }
        _ => Err(AggregateError::InvalidSentinel(format!(
            "For result column {output} the Non Unique Sentinel must be of type {} but is {}",
            boxed_class(column_type),
            sentinel.java_class()
        ))),
    }
}

/// An input column and the output column aggregated from it.
///
/// Behavior: io.deephaven.api.Pair
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Pair {
    pub output: String,
    pub input: String,
}

impl Pair {
    pub fn new(output: impl Into<String>, input: impl Into<String>) -> Pair {
        Pair {
            output: output.into(),
            input: input.into(),
        }
    }

    /// The pair whose output has the name of its input.
    pub fn of(column: impl Into<String>) -> Pair {
        let column = column.into();
        Pair::new(column.clone(), column)
    }
}

/// One entry of an `aggBy` request.
///
/// Behavior: io.deephaven.api.agg.Aggregation, of which this is
/// io.deephaven.api.agg.ColumnAggregation / ColumnAggregations and io.deephaven.api.agg.Count.
#[derive(Clone, PartialEq, Debug)]
#[non_exhaustive]
pub enum Aggregation {
    /// `spec` applied to each pair.
    Columns { spec: AggSpec, pairs: Vec<Pair> },
    /// The number of rows of each group, as a `long` column named `column`.
    Count { column: String },
    /// The number of rows of each group that pass every filter, as a `long` column named
    /// `column`. The filters are filter strings as `where` takes them. See [`CountWhere`].
    ///
    /// Behavior: io.deephaven.api.agg.CountWhere, as
    /// io.deephaven.api.agg.Aggregation#AggCountWhere(String, String...) makes one
    CountWhere {
        column: String,
        filters: Vec<String>,
    },
    /// The value of `expression` for each group, as a column named `column`. The
    /// expression names columns of the table: one that is grouped by is the group's key,
    /// and any other is a vector of the column's values in the group. See [`FormulaAgg`].
    ///
    /// Behavior: io.deephaven.api.agg.Formula, as
    /// io.deephaven.api.agg.Aggregation#AggFormula(String) makes one of `column = expression`
    Formula { column: String, expression: String },
    /// A table of the rows of each group, as a column of tables named `column`: the
    /// constituents of a partitioned table. They have the table's columns, without the
    /// group-by columns unless `include_group_by_columns`. One per aggregation; refused
    /// for a blink table. See [`Partition`](crate::ops::partitioned::Partition).
    ///
    /// Behavior: io.deephaven.api.agg.Partition, by the `visit(Partition)` of
    /// io.deephaven.engine.table.impl.by.AggregationProcessor.NormalConverter
    Partition {
        column: String,
        include_group_by_columns: bool,
    },
}

impl Aggregation {
    pub fn columns(spec: AggSpec, pairs: impl IntoIterator<Item = Pair>) -> Aggregation {
        Aggregation::Columns {
            spec,
            pairs: pairs.into_iter().collect(),
        }
    }

    pub fn count(column: impl Into<String>) -> Aggregation {
        Aggregation::Count {
            column: column.into(),
        }
    }

    pub fn formula(column: impl Into<String>, expression: impl Into<String>) -> Aggregation {
        Aggregation::Formula {
            column: column.into(),
            expression: expression.into(),
        }
    }

    pub fn count_where(
        column: impl Into<String>,
        filters: impl IntoIterator<Item = impl Into<String>>,
    ) -> Aggregation {
        Aggregation::CountWhere {
            column: column.into(),
            filters: filters.into_iter().map(Into::into).collect(),
        }
    }
}

/// Why an aggregation could not be made. Java reports all but `Failed` as an
/// `IllegalArgumentException` or a `NoSuchColumnException`, which a client sees as
/// `INVALID_ARGUMENT`.
#[derive(Clone, PartialEq, Debug)]
pub enum AggregateError {
    /// No aggregation was given.
    NoAggregations,
    /// A `group_by` of a table whose columns are all grouped by.
    NothingToAggregate,
    /// A group-by column or an input column is not a column of the table.
    UnknownColumn(String),
    /// Two aggregations have the same output column.
    DuplicateOutput(String),
    /// The aggregation is not defined for the type of its input column.
    UnsupportedType {
        spec: AggSpec,
        column: String,
        column_type: ColumnType,
    },
    /// A percentile outside `[0, 1]`.
    InvalidPercentile(String),
    /// A sorted first or last without sort columns.
    NoSortColumns,
    /// A non-unique sentinel that is not a value of the column's type.
    InvalidSentinel(String),
    /// A filter of a count where that is not a filter of the table, or that reads other
    /// rows (`Column_`) or the row's position or key (`i`, `ii`, `k`).
    InvalidFilter(String),
    /// A formula that does not compile against the vectors of its inputs, or that a
    /// formula aggregation does not take.
    InvalidFormula(String),
    /// The aggregation is not defined for a blink table. Java reports this one as an
    /// `UnsupportedOperationException`.
    BlinkUnsupported(AggSpec),
    /// What Java refuses with an `UnsupportedOperationException` and this text.
    Unsupported(String),
    /// Initial groups without group-by columns, without one of them, or with one of
    /// another type; the text is Java's.
    InvalidInitialGroups(String),
    /// A group-by column of an array type, of elements of `element`. Java reports this
    /// one as an `IllegalArgumentException`.
    ///
    /// Behavior: io.deephaven.engine.table.impl.by.ChunkedOperatorAggregationHelper#aggregation
    ArrayKey { column: String, element: ColumnType },
    /// The table has failed, or could not be read.
    Failed(TableFailure),
}

impl fmt::Display for AggregateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AggregateError::NoAggregations => {
                write!(
                    f,
                    "aggBy must have at least one aggregation, none specified"
                )
            }
            AggregateError::NothingToAggregate => {
                write!(f, "aggAllBy has no columns to aggregate")
            }
            AggregateError::UnknownColumn(column) => write!(f, "unknown column {column}"),
            AggregateError::DuplicateOutput(column) => {
                write!(f, "duplicate output column {column}")
            }
            AggregateError::UnsupportedType {
                spec,
                column,
                column_type,
            } => write!(
                f,
                "{spec:?} is not supported for column {column} of type {column_type:?}"
            ),
            AggregateError::InvalidPercentile(percentile) => {
                write!(f, "percentile {percentile} is not between 0 and 1")
            }
            AggregateError::NoSortColumns => write!(f, "columns() must be non-empty"),
            AggregateError::InvalidSentinel(message)
            | AggregateError::InvalidInitialGroups(message)
            | AggregateError::Unsupported(message)
            | AggregateError::InvalidFilter(message)
            | AggregateError::InvalidFormula(message) => f.write_str(message),
            AggregateError::BlinkUnsupported(spec) => write!(
                f,
                "Blink tables do not support {spec:?}; use BlinkTableTools.blinkToAppendOnly \
                 to accumulate full history"
            ),
            AggregateError::ArrayKey { column, element } => write!(
                f,
                "Cannot aggregate using an array column: {column}, column type is an array of {}",
                java_class(element)
            ),
            AggregateError::Failed(failure) => failure.fmt(f),
        }
    }
}

impl std::error::Error for AggregateError {}

impl From<TableFailure> for AggregateError {
    fn from(failure: TableFailure) -> Self {
        AggregateError::Failed(failure)
    }
}

/// What the parent can do to its rows, which decides the operator for min, max, first and
/// last.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ParentKind {
    Static,
    /// Refreshing, and rows are only ever added.
    AddOnly,
    Blink,
    /// Rows are added, removed, modified and shifted.
    General,
}

impl ParentKind {
    fn of(parent: &dyn Table) -> ParentKind {
        let attributes = parent.attributes();
        if !parent.is_refreshing() {
            ParentKind::Static
        } else if attributes.blink {
            ParentKind::Blink
        } else if attributes.add_only || attributes.append_only {
            ParentKind::AddOnly
        } else {
            ParentKind::General
        }
    }
}

fn is_integer(column_type: &ColumnType) -> bool {
    matches!(
        column_type,
        ColumnType::Byte
            | ColumnType::Char
            | ColumnType::Short
            | ColumnType::Int
            | ColumnType::Long
    )
}

fn is_floating(column_type: &ColumnType) -> bool {
    matches!(column_type, ColumnType::Float | ColumnType::Double)
}

/// The operator for `spec` on column `input` of `parent`, or `None` if Java has none for
/// the column's type.
///
/// Behavior: io.deephaven.engine.table.impl.by.AggregationProcessor's `NormalConverter`:
/// `visit(AggSpecSum)`, `visit(AggSpecAbsSum)` / `makeSumOperator`, `visit(AggSpecAvg)` /
/// `makeAvgOperator`, `visit(AggSpecMin)`, `visit(AggSpecMax)` / `makeMinOrMaxOperator`,
/// `visit(AggSpecFirst)`, `visit(AggSpecLast)` / `addFirstOrLastOperators`,
/// `visit(AggSpecVar)`, `visit(AggSpecStd)` / `makeVarOrStdOperator`,
/// `visit(AggSpecMedian)`, `visit(AggSpecPercentile)`, `visit(AggSpecCountDistinct)` /
/// `makeCountDistinctOperator`, `visit(AggSpecDistinct)` / `makeDistinctOperator`,
/// `visit(AggSpecUnique)` / `makeUniqueOperator`,
/// `visit(AggSpecWAvg)`, `visit(AggSpecWSum)` / `addWeightedAvgOrSumOperator`,
/// `visit(AggSpecSortedFirst)`, `visit(AggSpecSortedLast)` / `addSortedFirstOrLastOperator`,
/// and `visit(AggSpecGroup)`, which takes a column of any type and refuses a blink table
/// (`unsupportedForBlinkTables`)
/// The rows the groups of one aggregation show as their last (index 0) and as their first
/// (index 1), once a cell that shows them has been made.
type SharedShownRows = [Option<Arc<Mutex<ShownRows>>>; 2];

/// Whether the distinct values of a column of `column_type`, a vector, are served: a
/// vector of integers, `char`s, strings, floats or doubles, whose distinct vectors Java
/// keeps in an `ObjectVector` that names the input's vector class as its component type,
/// and of the other objects of [`typed_vector_element`], whose inner vectors Java sends as
/// vectors of strings and Oxhaven with their element type (allowed difference A27 of
/// `PARITY.md`, owner item 3.3).
///
/// Of floats and doubles, two vectors that differ only in the sign of a zero are one
/// value. Oxhaven shows the first of them the group was given, as it does for distinct
/// plain doubles; Java shows the one its sorted set kept, which on a ticking table depends
/// on the order rows came and went. That is allowed difference A20 of `PARITY.md` (owner
/// item 7.13).
///
/// Behavior: io.deephaven.engine.table.impl.by.AggregationProcessor#makeDistinctOperator,
/// io.deephaven.engine.table.impl.by.ssmcountdistinct.distinct.ObjectChunkedDistinctOperator,
/// which orders the vectors by io.deephaven.vector.IntVector#compareTo and its siblings
fn distinct_vector(column_type: &ColumnType) -> bool {
    matches!(column_type, ColumnType::Vector(element) if typed_vector_element(element))
}

/// Whether a vector of `element`s that an operator orders and keeps as an object is served:
/// one of a primitive type or of strings, whose element type Java keeps, or of Booleans,
/// Instants, `LocalDate`s, `LocalTime`s, `LocalDateTime`s, `Duration`s, `DayOfWeek`s or
/// `ZonedDateTime`s, whose element type Java loses (it sends their text) and Oxhaven keeps,
/// allowed difference A27 of `PARITY.md` (owner item 3.3; Java's answers are in
/// `oracle/corpus/agg_typed_vectors` and `oracle/corpus/agg_object_vectors`).
///
/// Not of `ZoneId`s or `Period`s, which are not `Comparable`, so that Java fails to order
/// two vectors of them unless the elements it compares are the same objects (owner item
/// 2.2), nor of `BigDecimal`s or `BigInteger`s, whose order is not ported.
///
/// Behavior: io.deephaven.vector.ObjectVector#compareTo, which compares the elements with
/// io.deephaven.util.compare.ObjectComparisons#compare
fn typed_vector_element(element: &ColumnType) -> bool {
    matches!(
        element,
        ColumnType::Byte
            | ColumnType::Char
            | ColumnType::Short
            | ColumnType::Int
            | ColumnType::Long
            | ColumnType::Float
            | ColumnType::Double
            | ColumnType::String
            | ColumnType::Boolean
            | ColumnType::Instant
            | ColumnType::LocalDate
            | ColumnType::LocalTime
            | ColumnType::LocalDateTime
            | ColumnType::Duration
            | ColumnType::DayOfWeek
            | ColumnType::ZonedDateTime
    )
}

/// Whether the formula aggregation's result, a vector of `element`s, is served: those of
/// [`typed_vector_element`], and of `ZoneId`s, which the formula does not order. Java gives
/// such a vector of an object the element type `Object` and sends its elements as text;
/// Oxhaven keeps the element type (allowed difference A27 of `PARITY.md`). A vector of
/// `ZoneId`s is sent as text either way.
///
/// Not of `Period`s, which a client is sent as their months alone, nor of `BigDecimal`s or
/// `BigInteger`s, which no formula can make and whose result the oracle has not recorded.
fn typed_formula_element(element: &ColumnType) -> bool {
    typed_vector_element(element) || *element == ColumnType::ZoneId
}

fn make_operator(
    spec: &AggSpec,
    parent: &Arc<dyn Table>,
    input: usize,
    kind: ParentKind,
    keyed: bool,
    output: &str,
    shown: &mut SharedShownRows,
) -> Result<Option<Planned>, AggregateError> {
    let definition = parent.definition();
    let column = |name: &str| {
        definition
            .index_of(name)
            .ok_or_else(|| AggregateError::UnknownColumn(name.to_string()))
    };
    let input_type = &definition.columns()[input].column_type;
    let integer = is_integer(input_type);
    let floating = is_floating(input_type);
    // The sums, averages, variances and weighted aggregations have no operator for a
    // vector or an array, as for a `String`. Every other aggregation takes one in Java, by
    // its comparison and storage of objects. A vector is a `Comparable`, ordered element
    // by element (`Scalar::compare`), so the operators here take one whose elements are
    // not themselves vectors or arrays. An array is not a `Comparable`: Java fails when it
    // first compares two of them.
    let vectors_only = |java_method: &str, column_type: &ColumnType| {
        let vector_of_scalars = matches!(
            column_type,
            ColumnType::Vector(element) if element.list_element().is_none()
        );
        if column_type.list_element().is_some() && !vector_of_scalars {
            unported!(
                "io.deephaven.engine.table.impl.by.AggregationProcessor",
                "{java_method} for a column of type {column_type:?}"
            );
        }
    };
    // Observed: the operators that store their result as objects (minimum, maximum,
    // median, percentile, unique) make the column of a vector of objects an `ObjectVector`
    // of `Object`, which a client receives as lists of strings. For strings that is the
    // same; for the other objects of `typed_vector_element` Oxhaven keeps the element type,
    // allowed difference A27 of `PARITY.md` (owner item 3.3). Vectors of other objects are
    // not ported. The first, the last and the sorted first and last read the input column
    // itself, and keep its type.
    let object_result = |java_method: &str| {
        if let ColumnType::Vector(element) = input_type {
            if element.list_element().is_none() && !typed_vector_element(element) {
                unported!(
                    "io.deephaven.engine.table.impl.by.AggregationProcessor",
                    "{java_method} for a column of type {input_type:?}, whose result Java \
                     gives with the element type Object"
                );
            }
        }
    };
    // Seen on Java 42.9: the maximum of a `ZoneId` column fails with "class
    // java.time.ZoneRegion cannot be cast to class java.lang.Comparable".
    if *input_type == ColumnType::ZoneId
        && matches!(
            spec,
            AggSpec::Min | AggSpec::Max | AggSpec::Median { .. } | AggSpec::Percentile { .. }
        )
    {
        unported!(
            "io.deephaven.engine.table.impl.by.AggregationProcessor",
            "an ordering of a column of type ZoneId, which Java fails: \
             java.lang.ClassCastException: class java.time.ZoneRegion cannot be cast to class \
             java.lang.Comparable"
        );
    }
    // Seen on Java 42.9: a `Period` is not a `Comparable`, and these aggregations fail with
    // a `ClassCastException` once they compare two periods that are not null.
    let periods = |column_type: &ColumnType| {
        matches!(
            column_type.list_element().unwrap_or(column_type),
            ColumnType::Period
        )
    };
    // A `Period` is ordered only in a group that holds one period value
    // (`periods::PeriodGuard`); a vector of periods is not.
    let guard_periods = matches!(
        spec,
        AggSpec::Min
            | AggSpec::Max
            | AggSpec::Median { .. }
            | AggSpec::Percentile { .. }
            | AggSpec::CountDistinct { .. }
            | AggSpec::Unique { .. }
            | AggSpec::Distinct { .. }
    );
    if guard_periods && *input_type != ColumnType::Period && periods(input_type) {
        unported!(
            "io.deephaven.engine.table.impl.by.AggregationProcessor",
            "an ordering of a column of type {input_type:?}, which Java fails once it \
             compares two periods: java.lang.ClassCastException: class java.time.Period \
             cannot be cast to class java.lang.Comparable"
        );
    }
    match spec {
        AggSpec::Min | AggSpec::Max => object_result("makeMinOrMaxOperator"),
        AggSpec::Median { .. } | AggSpec::Percentile { .. } => {
            object_result("visit(AggSpecPercentile)");
        }
        AggSpec::Unique { .. } => object_result("makeUniqueOperator"),
        _ => {}
    }
    match spec {
        AggSpec::Min | AggSpec::Max => vectors_only("makeMinOrMaxOperator", input_type),
        // Observed: the distinct vectors of a group, ordered as vectors are (`Scalar::compare`),
        // as a vector of vectors whose component type is the input's vector class. That
        // holds for vectors of integers, `char`s, strings, floats and doubles. Of a vector of
        // Booleans, Instants and the other objects of `typed_vector_element` Java's result
        // loses the inner element type (a client receives strings), which Oxhaven keeps
        // (A27); vectors of other objects, deeper vectors and arrays are refused.
        AggSpec::Distinct { .. }
            if input_type.list_element().is_some() && !distinct_vector(input_type) =>
        {
            unported!(
                "io.deephaven.engine.table.impl.by.AggregationProcessor",
                "makeDistinctOperator for a column of type {input_type:?}"
            );
        }
        AggSpec::Median { .. } | AggSpec::Percentile { .. } => {
            vectors_only("visit(AggSpecPercentile)", input_type);
        }
        AggSpec::CountDistinct { .. } => vectors_only("makeCountDistinctOperator", input_type),
        AggSpec::Unique { .. } => vectors_only("makeUniqueOperator", input_type),
        AggSpec::SortedFirst { columns } | AggSpec::SortedLast { columns } => {
            vectors_only("addSortedFirstOrLastOperator", input_type);
            for name in columns {
                vectors_only(
                    "addSortedFirstOrLastOperator",
                    &definition.columns()[column(name)?].column_type,
                );
            }
        }
        _ => {}
    }
    // Java computes the sums, averages and variances of a `BigDecimal` or `BigInteger`
    // column with arbitrary precision (`big`), and orders the values by `compareTo`; its
    // sorted sets tell them apart by `equals`, which for `1.0` and `1.00` disagree, and
    // the operators refuse a group where that leaves the answer to their layout
    // (`distinct`, `min_max`, `sorted`).
    let big = |column_type: &ColumnType| {
        matches!(column_type, ColumnType::BigDecimal | ColumnType::BigInteger)
    };
    // A non-unique sentinel for such a column is converted to the column's class by
    // `AggregationProcessor#maybeConvertType`, which is not ported.
    if let AggSpec::Unique { non_unique, .. } = spec {
        if big(input_type) && *non_unique != Sentinel::Null {
            unported!(
                "io.deephaven.engine.table.impl.by.AggregationProcessor#maybeConvertType",
                "a non-unique sentinel for a column of type {input_type:?}"
            );
        }
    }
    let op: Box<dyn AggOperator> = match spec {
        AggSpec::Formula { .. } => unreachable!("a formula is planned by each_formula"),
        AggSpec::Group => {
            if kind == ParentKind::Blink {
                return Err(AggregateError::BlinkUnsupported(spec.clone()));
            }
            // The operator reads the column itself, by the rows of each group, so the
            // framework need not decode it: it is told when the column is modified.
            return Ok(Some(Planned {
                reads: vec![input],
                ..Planned::new(Box::new(Group::new(parent.column(input), input_type)), None)
            }));
        }
        AggSpec::Sum | AggSpec::AbsSum => {
            let absolute = *spec == AggSpec::AbsSum;
            match input_type {
                ColumnType::Boolean => Box::<BooleanSum>::default(),
                ColumnType::BigDecimal => Box::new(BigSum::new(absolute, false)),
                ColumnType::BigInteger => Box::new(BigSum::new(absolute, true)),
                ColumnType::Float => Box::new(FloatSum::new(true, absolute)),
                ColumnType::Double => Box::new(FloatSum::new(false, absolute)),
                _ if integer => Box::new(LongSum::new(absolute)),
                _ => return Ok(None),
            }
        }
        AggSpec::Avg => match input_type {
            ColumnType::BigDecimal | ColumnType::BigInteger => Box::<BigAvg>::default(),
            _ if floating => Box::<FloatAvg>::default(),
            _ if integer => Box::<LongAvg>::default(),
            _ => return Ok(None),
        },
        AggSpec::Min | AggSpec::Max => Box::new(MinMax::new(
            input_type.clone(),
            *spec == AggSpec::Min,
            kind == ParentKind::General,
        )),
        AggSpec::First | AggSpec::Last => {
            let mode = match kind {
                ParentKind::Static | ParentKind::AddOnly => FirstLastMode::ByRowKey,
                ParentKind::Blink => FirstLastMode::Arrival,
                ParentKind::General => FirstLastMode::Tracked,
            };
            // Behavior: AggregationProcessor#addFirstOrLastOperators gives the operator
            // of a table that is not add-only no input columns, and
            // ChunkedOperatorAggregationHelper.OperatorDivision then hands it the modified
            // rows whatever column changed. So the operator watches every column.
            let reads: Vec<usize> = match mode {
                FirstLastMode::Tracked => (0..definition.columns().len()).collect(),
                _ => vec![input],
            };
            if input_type.list_element().is_some()
                || matches!(input_type, ColumnType::Table(_))
                || mode != FirstLastMode::Tracked
            {
                // The cells are read by row key, so the framework need not decode the
                // column, and are written straight to the result column: Java's operator
                // for these keeps a row key per group and shows the column through it, or
                // for a blink parent copies the cell. A cell of a column of tables is
                // copied as its handle, and the result's source keeps the table it names.
                let first = *spec == AggSpec::First;
                let mut op =
                    FirstLastCell::new(parent.column(input), input_type.clone(), first, mode);
                if mode != FirstLastMode::Tracked {
                    // The first of these cells leads; it is before the others among
                    // the operators, which are in the order they are made here.
                    let shared = &mut shown[usize::from(first)];
                    let leads = shared.is_none();
                    op = op.sharing(shared.get_or_insert_default().clone(), leads);
                }
                return Ok(Some(Planned {
                    reads,
                    ..Planned::new(Box::new(op), None)
                }));
            }
            let op = FirstLast::new(input_type.clone(), *spec == AggSpec::First, mode);
            return Ok(Some(Planned {
                reads,
                ..Planned::new(Box::new(op), Some(input))
            }));
        }
        AggSpec::Var | AggSpec::Std if integer || floating => {
            Box::new(Var::new(*spec == AggSpec::Std, floating))
        }
        AggSpec::Var | AggSpec::Std if big(input_type) => {
            Box::new(BigVar::new(*spec == AggSpec::Std))
        }
        AggSpec::Var | AggSpec::Std => return Ok(None),
        AggSpec::Median {
            average_evenly_divided,
        } => Box::new(SortedValues::percentile(
            input_type.clone(),
            0.5,
            *average_evenly_divided,
        )),
        AggSpec::Percentile {
            percentile,
            average_evenly_divided,
        } => {
            // Behavior: io.deephaven.api.agg.spec.AggSpecPercentile#checkPercentile
            if !(0.0..=1.0).contains(percentile) {
                return Err(AggregateError::InvalidPercentile(percentile.to_string()));
            }
            Box::new(SortedValues::percentile(
                input_type.clone(),
                *percentile,
                *average_evenly_divided,
            ))
        }
        AggSpec::CountDistinct { count_nulls } => Box::new(SortedValues::count_distinct(
            input_type.clone(),
            *count_nulls,
        )),
        AggSpec::Unique {
            include_nulls,
            non_unique,
        } => Box::new(SortedValues::unique(
            input_type.clone(),
            *include_nulls,
            sentinel_value(input_type, non_unique, output)?,
        )),
        AggSpec::Distinct { include_nulls } => Box::new(SortedValues::distinct(
            input_type.clone(),
            *include_nulls,
            !keyed,
        )),
        AggSpec::WeightedAvg { weight } | AggSpec::WeightedSum { weight } => {
            let weight = column(weight)?;
            let weight_type = &definition.columns()[weight].column_type;
            if !(is_integer(weight_type) || is_floating(weight_type)) {
                return Err(AggregateError::UnsupportedType {
                    spec: spec.clone(),
                    column: definition.columns()[weight].name.clone(),
                    column_type: weight_type.clone(),
                });
            }
            if !(integer || floating) {
                return Ok(None);
            }
            let sum = matches!(spec, AggSpec::WeightedSum { .. });
            let op: Box<dyn AggOperator> = if sum && integer && is_integer(weight_type) {
                Box::new(WeightedLongSum::new(input_type, weight_type))
            } else {
                Box::new(WeightedFloat::new(!sum))
            };
            return Ok(Some(Planned {
                weight: Some(weight),
                ..Planned::new(op, Some(input))
            }));
        }
        AggSpec::SortedFirst { columns } | AggSpec::SortedLast { columns } => {
            // Behavior: io.deephaven.api.agg.spec.AggSpecSortedFirst#nonEmptyColumns
            if columns.is_empty() {
                return Err(AggregateError::NoSortColumns);
            }
            let mut sort = Vec::with_capacity(columns.len());
            let mut reads = Vec::with_capacity(columns.len() + 1);
            for name in columns {
                let index = column(name)?;
                let sort_type = &definition.columns()[index].column_type;
                // A static parent's operator compares each row with the best so far, so
                // Java fails only when it compares two periods that are not null
                // (`SortedFirstLast` does the same). Other parents keep a sorted array,
                // and more columns a tuple.
                if periods(sort_type)
                    && (kind != ParentKind::Static
                        || columns.len() > 1
                        || *sort_type != ColumnType::Period)
                {
                    unported!(
                        "io.deephaven.engine.table.impl.by.SortedFirstOrLastChunkedOperator",
                        "sorted first or last by a column of type {sort_type:?}, of a \
                         refreshing parent or with other sort columns"
                    );
                }
                sort.push(SortColumn {
                    source: parent.column(index),
                    column_type: definition.columns()[index].column_type.clone(),
                });
                reads.push(index);
            }
            reads.push(input);
            let mut op = SortedFirstLast::new(
                matches!(spec, AggSpec::SortedFirst { .. }),
                kind == ParentKind::Blink,
                sort,
                parent.column(input),
                input_type.clone(),
            );
            if kind == ParentKind::General {
                op = op.of_refreshing();
            }
            let op = Box::new(op);
            return Ok(Some(Planned {
                reads,
                ..Planned::new(op, None)
            }));
        }
    };
    let op = if guard_periods && *input_type == ColumnType::Period {
        let sorts_runs =
            !matches!(spec, AggSpec::Min | AggSpec::Max) || kind == ParentKind::General;
        Box::new(periods::PeriodGuard::new(op, sorts_runs))
    } else {
        op
    };
    Ok(Some(Planned::new(op, Some(input))))
}

/// Groups the rows of `parent` by the `group_by` columns and aggregates each group.
///
/// The result has the group-by columns, then one column per aggregation output in the
/// order given. An output with the name of a group-by column takes that column's place:
/// the result then has the aggregated values where the key was, and not the key, though
/// the rows are still grouped by it. It has one row per group that has rows, in the order the groups were first
/// seen; a group that empties and fills again returns to its place. With no group-by
/// columns the whole table is one group, and the result has one row, or none if the table
/// is empty. With `preserve_empty` a group keeps its row when it loses its last row, and
/// the aggregation without keys always has its row.
///
/// The result is static if `parent` is, and otherwise changes with it.
///
/// A [`Aggregation::CountWhere`] needs a formula compiler for its filters, and a formula
/// aggregation for its formula; they are refused here. [`aggregate_with`] takes one.
///
/// [`aggregate_seeded`] takes initial groups.
///
/// Behavior: io.deephaven.engine.table.impl.QueryTable#aggBy and #aggNoMemo, over
/// io.deephaven.engine.table.impl.by.ChunkedOperatorAggregationHelper#aggregation
pub fn aggregate(
    parent: &Arc<dyn Table>,
    aggregations: &[Aggregation],
    preserve_empty: bool,
    group_by: &[&str],
) -> Result<Arc<dyn Table>, AggregateError> {
    aggregate_inner(
        parent,
        aggregations,
        preserve_empty,
        None,
        group_by,
        false,
        Formulas {
            compiler: None,
            constants: &[],
        },
    )
}

/// [`aggregate_with`], with a table of initial groups: every key among the rows of
/// `initial_groups` is a group before any row of `parent` is read. The result therefore
/// has those groups first, in the order of the rows of `initial_groups`, and then the
/// other groups of `parent` as they are first seen. With `preserve_empty` a group that
/// `parent` has no row for has a row all the same; without it the group has none until
/// `parent` gets a row for it, and then that row is where the initial groups put it.
///
/// `initial_groups` must have every group-by column, with the type it has in `parent`;
/// its other columns are not read. It is read once: a refreshing table of initial groups
/// gives the groups it has now, and its later changes do nothing. Initial groups are
/// refused for an aggregation without group-by columns.
///
/// Not ported: a refreshing `parent` without `preserve_empty` when it has no row for one
/// of the initial groups. Java's result shows that group with null in its key columns
/// once it gets rows.
///
/// Behavior: io.deephaven.engine.table.impl.QueryTable#aggBy with `initialGroups`, over
/// io.deephaven.engine.table.impl.by.ChunkedOperatorAggregationHelper#aggregation and
/// #initialKeyTableAddition
pub fn aggregate_seeded(
    parent: &Arc<dyn Table>,
    aggregations: &[Aggregation],
    preserve_empty: bool,
    initial_groups: &Arc<dyn Table>,
    group_by: &[&str],
    compiler: &dyn FormulaCompiler,
) -> Result<Arc<dyn Table>, AggregateError> {
    aggregate_inner(
        parent,
        aggregations,
        preserve_empty,
        Some(initial_groups),
        group_by,
        false,
        Formulas {
            compiler: Some(compiler),
            constants: &[],
        },
    )
}

/// Java's description of a group-by column: its name, the text of `Class#toString` for
/// its data type and, for a vector or an array, for its component type.
///
/// Behavior: io.deephaven.engine.table.ColumnDefinition#describeForCompatibility
pub(crate) fn describe_for_compatibility(name: &str, column_type: &ColumnType) -> String {
    match column_type.list_element() {
        None => format!("[{name}, {}]", java_class(column_type)),
        Some(element) => format!(
            "[{name}, {}, {}]",
            java_class(column_type),
            java_class(element)
        ),
    }
}

/// The text of Java's `Class#toString` for the class of a column's values: the
/// primitive's name, or `class` or `interface` and the binary name of the class.
pub(crate) fn java_class(column_type: &ColumnType) -> String {
    let primitive = match column_type {
        ColumnType::Byte => Some("byte"),
        ColumnType::Char => Some("char"),
        ColumnType::Short => Some("short"),
        ColumnType::Int => Some("int"),
        ColumnType::Long => Some("long"),
        ColumnType::Float => Some("float"),
        ColumnType::Double => Some("double"),
        ColumnType::PrimitiveBoolean => Some("boolean"),
        _ => None,
    };
    if let Some(name) = primitive {
        return name.to_string();
    }
    let binary = |column_type: &ColumnType| -> String {
        match column_type {
            ColumnType::Boolean => "java.lang.Boolean".into(),
            ColumnType::String => "java.lang.String".into(),
            ColumnType::Instant => "java.time.Instant".into(),
            ColumnType::BigDecimal => "java.math.BigDecimal".into(),
            ColumnType::BigInteger => "java.math.BigInteger".into(),
            ColumnType::LocalDate => "java.time.LocalDate".into(),
            ColumnType::LocalTime => "java.time.LocalTime".into(),
            ColumnType::LocalDateTime => "java.time.LocalDateTime".into(),
            ColumnType::Duration => "java.time.Duration".into(),
            ColumnType::Period => "java.time.Period".into(),
            ColumnType::ZoneId => "java.time.ZoneId".into(),
            ColumnType::ZonedDateTime => "java.time.ZonedDateTime".into(),
            ColumnType::Object(_) => "java.lang.Object".into(),
            ColumnType::DayOfWeek => "java.time.DayOfWeek".into(),
            ColumnType::Table(TableClass::Table) => "io.deephaven.engine.table.Table".into(),
            ColumnType::Table(TableClass::QueryTable) => {
                "io.deephaven.engine.table.impl.QueryTable".into()
            }
            other => format!("{other:?}"),
        }
    };
    match column_type {
        ColumnType::Table(TableClass::Table) => format!("interface {}", binary(column_type)),
        ColumnType::Vector(element) => {
            let vector = match **element {
                ColumnType::Byte => "Byte",
                ColumnType::Char => "Char",
                ColumnType::Short => "Short",
                ColumnType::Int => "Int",
                ColumnType::Long => "Long",
                ColumnType::Float => "Float",
                ColumnType::Double => "Double",
                _ => "Object",
            };
            format!("interface io.deephaven.vector.{vector}Vector")
        }
        ColumnType::Array(_) => {
            // `Class#getName` of an array: a `[` per dimension, then the element's code.
            let mut name = String::new();
            let mut element = column_type;
            while let ColumnType::Array(inner) = element {
                name.push('[');
                element = inner;
            }
            match element {
                ColumnType::Byte => name.push('B'),
                ColumnType::Char => name.push('C'),
                ColumnType::Short => name.push('S'),
                ColumnType::Int => name.push('I'),
                ColumnType::Long => name.push('J'),
                ColumnType::Float => name.push('F'),
                ColumnType::Double => name.push('D'),
                ColumnType::PrimitiveBoolean => name.push('Z'),
                ColumnType::Vector(_) => {
                    let interface = java_class(element);
                    let interface = interface.trim_start_matches("interface ");
                    name.push_str(&format!("L{interface};"));
                }
                other => name.push_str(&format!("L{};", binary(other))),
            }
            format!("class {name}")
        }
        other => format!("class {}", binary(other)),
    }
}

/// The columns of `initial_groups` that hold the group-by columns `key_columns` of
/// `parent`, or Java's refusal.
///
/// Behavior: the checks of
/// io.deephaven.engine.table.impl.by.ChunkedOperatorAggregationHelper#aggregation
fn initial_group_columns(
    parent: &TableDefinition,
    key_columns: &[usize],
    initial_groups: &TableDefinition,
) -> Result<Vec<usize>, AggregateError> {
    if key_columns.is_empty() {
        return Err(AggregateError::InvalidInitialGroups(
            "aggregation: initial groups must not be specified if no group-by columns are \
             specified"
                .to_string(),
        ));
    }
    let keys = || key_columns.iter().map(|&index| &parent.columns()[index]);
    let key_names: Vec<&str> = keys().map(|key| key.name.as_str()).collect();
    let missing: Vec<&str> = key_names
        .iter()
        .copied()
        .filter(|name| initial_groups.index_of(name).is_none())
        .collect();
    if !missing.is_empty() {
        let available: Vec<&str> = initial_groups
            .columns()
            .iter()
            .map(|column| column.name.as_str())
            .collect();
        return Err(AggregateError::InvalidInitialGroups(format!(
            "aggregation: not all group-by columns [{}] are present in initial groups with \
             columns [{}]. Missing columns: [{}]",
            key_names.join(", "),
            available.join(", "),
            missing.join(", "),
        )));
    }
    let mut columns = Vec::with_capacity(key_columns.len());
    for key in keys() {
        let Some(index) = initial_groups.index_of(&key.name) else {
            continue;
        };
        let theirs = &initial_groups.columns()[index].column_type;
        if *theirs != key.column_type {
            return Err(AggregateError::InvalidInitialGroups(format!(
                "aggregation: column definition mismatch between input table and initial \
                 groups table for {name}; input has {}, initial groups has {}",
                describe_for_compatibility(&key.name, &key.column_type),
                describe_for_compatibility(&key.name, theirs),
                name = key.name,
            )));
        }
        columns.push(index);
    }
    Ok(columns)
}

/// [`aggregate`], with the compiler of the formulas among the filters of a
/// [`Aggregation::CountWhere`], and of the formulas of [`AggSpec::Formula`] and
/// [`Aggregation::Formula`].
pub fn aggregate_with(
    parent: &Arc<dyn Table>,
    aggregations: &[Aggregation],
    preserve_empty: bool,
    group_by: &[&str],
    compiler: &dyn FormulaCompiler,
) -> Result<Arc<dyn Table>, AggregateError> {
    aggregate_inner(
        parent,
        aggregations,
        preserve_empty,
        None,
        group_by,
        false,
        Formulas {
            compiler: Some(compiler),
            constants: &[],
        },
    )
}

/// [`aggregate_with`] without `preserve_empty`, where a formula aggregation may also read
/// `constants`, each the same value for every group. A rollup makes its levels with it.
///
/// Behavior: io.deephaven.engine.table.impl.by.AggregationProcessor#forRollupBase, whose
/// formulas are compiled with the extra definitions of the rollup's formula columns
pub fn aggregate_with_constants(
    parent: &Arc<dyn Table>,
    aggregations: &[Aggregation],
    group_by: &[&str],
    compiler: Option<&dyn FormulaCompiler>,
    constants: &[FormulaConstant],
) -> Result<Arc<dyn Table>, AggregateError> {
    aggregate_inner(
        parent,
        aggregations,
        false,
        None,
        group_by,
        false,
        Formulas {
            compiler,
            constants,
        },
    )
}

/// `spec` applied to each of `pairs`, as the aggregation of every column of `parent` that
/// is not grouped by: the result of [`aggregate_with`] for that one aggregation, with the
/// attributes of `parent` that Java copies to a first or a last of every column. Of the
/// attributes this engine has that is `AppendOnly`, for a first.
///
/// Which columns the pairs are is the caller's to say; Java leaves out the group-by
/// columns and the columns the spec reads.
///
/// Behavior: io.deephaven.engine.table.impl.QueryTable#aggAllBy, which walks the spec with
/// io.deephaven.engine.table.impl.AggAllByCopyAttributes, and the entries of
/// io.deephaven.engine.table.impl.BaseTable#attributeToCopySet that list
/// `CopyAttributeOperation.FirstBy` or `LastBy`
pub fn aggregate_all_with(
    parent: &Arc<dyn Table>,
    spec: AggSpec,
    pairs: impl IntoIterator<Item = Pair>,
    group_by: &[&str],
    compiler: &dyn FormulaCompiler,
) -> Result<Arc<dyn Table>, AggregateError> {
    let append_only = matches!(spec, AggSpec::First) && parent.attributes().append_only;
    aggregate_inner(
        parent,
        &[Aggregation::columns(spec, pairs)],
        false,
        None,
        group_by,
        append_only,
        Formulas {
            compiler: Some(compiler),
            constants: &[],
        },
    )
}

/// The operator of a count where.
///
/// Java refuses a formula that uses `i`, `ii` or `k`, and fails to make its filter of one
/// that reads a column as an array. Without filters Java's count is not defined: with key
/// columns it counts the flags a pooled chunk was left with (observed: 3, 1, 1, 2 for
/// groups of 3, 2, 1 and 2 rows), and without it counts nothing.
///
/// Behavior: io.deephaven.engine.table.impl.by.AggregationProcessor.Converter#addCountWhereOperator,
/// io.deephaven.engine.table.impl.by.CountWhereOperator#CountWhereOperator
fn count_where(
    parent: &Arc<dyn Table>,
    filters: &[String],
    keyed: bool,
    compiler: Option<&dyn FormulaCompiler>,
) -> Result<Planned, AggregateError> {
    let Some(compiler) = compiler else {
        return Err(AggregateError::InvalidFilter(
            "a count where needs a formula compiler: use aggregate_with".to_string(),
        ));
    };
    if filters.is_empty() {
        unported!(
            "io.deephaven.engine.table.impl.by.CountWhereOperator#applyFilters",
            "a count where without filters, which in Java counts the contents of an unset chunk"
        );
    }
    let definition = parent.definition();
    let filters =
        RowFilters::parse(filters, definition, compiler).map_err(AggregateError::InvalidFilter)?;
    if filters.uses_row_variables() {
        return Err(AggregateError::InvalidFilter(
            "Count-where does not support filters that reference virtual row variables (i, ii, k)"
                .to_string(),
        ));
    }
    if filters.reads_arrays() {
        return Err(AggregateError::InvalidFilter(
            "Error creating condition filter in CountWhereOperator".to_string(),
        ));
    }
    // A filter of a vector or an array column counts the rows `where` keeps, and fails
    // where `where` fails (a method of a null vector or array): Java runs the same filter
    // over the column of objects (observed: `X.size() > 2`, `A[0] > 3`, `Q == null`,
    // `len(A) > 1`; `Q.length > 0` of a null array fails with a NullPointerException).
    let reads = filters.columns().to_vec();
    let op = CountWhere::new(parent.clone(), filters, keyed);
    Ok(Planned {
        reads,
        ..Planned::new(Box::new(op), None)
    })
}

/// `formula` with every `token` that stands alone replaced by `replacement`. A token
/// stands alone unless a letter or `_` is before it, or a letter, a digit or `_` after it;
/// a digit before it does not join it.
///
/// Behavior: io.deephaven.engine.table.impl.select.FormulaUtil#replaceFormulaTokens
fn replace_formula_tokens(
    formula: &str,
    token: &str,
    replacement: &str,
) -> Result<String, AggregateError> {
    if token.is_empty() {
        return Err(AggregateError::InvalidFormula(
            "sourceToken cannot be empty".to_string(),
        ));
    }
    let mut text: Vec<char> = formula.chars().collect();
    let token: Vec<char> = token.chars().collect();
    let replacement: Vec<char> = replacement.chars().collect();
    let mut at = 0;
    while at + token.len() <= text.len() {
        if text[at..at + token.len()] != token[..] {
            at += 1;
            continue;
        }
        let joined_before = at > 0 && (text[at - 1].is_alphabetic() || text[at - 1] == '_');
        let joined_after = text
            .get(at + token.len())
            .is_some_and(|&next| next.is_alphabetic() || next == '_' || next.is_numeric());
        if joined_before || joined_after {
            at += 1;
            continue;
        }
        text.splice(at..at + token.len(), replacement.iter().copied());
        at += replacement.len();
    }
    Ok(text.into_iter().collect())
}

fn invalid_formula(error: FormulaError) -> AggregateError {
    AggregateError::InvalidFormula(error.to_string())
}

/// The operator of a formula that names its input column by a token
/// ([`AggSpec::Formula`]), for the input column `input`.
///
/// The formula can read that one column, as a vector, and nothing else: not the key
/// columns either. Java refuses a blink table.
///
/// Not ported: `i`, `ii` and `k`, which Java takes here and evaluates as the position of
/// the group's row in the result when the formula was last evaluated for the group.
///
/// Behavior: io.deephaven.engine.table.impl.by.AggregationProcessor's
/// `visit(AggSpecFormula)` and
/// io.deephaven.engine.table.impl.by.FormulaChunkedOperator#FormulaChunkedOperator, which
/// compiles the formula against the definition of the one grouped input column
fn each_formula(
    spec: &AggSpec,
    parent: &Arc<dyn Table>,
    input: usize,
    kind: ParentKind,
    preserve_empty: bool,
    compiler: Option<&dyn FormulaCompiler>,
) -> Result<Planned, AggregateError> {
    let AggSpec::Formula {
        formula,
        param_token,
    } = spec
    else {
        unreachable!("called for a formula");
    };
    if kind == ParentKind::Blink {
        return Err(AggregateError::BlinkUnsupported(spec.clone()));
    }
    let Some(compiler) = compiler else {
        return Err(AggregateError::InvalidFormula(
            "a formula aggregation needs a formula compiler: use aggregate_with".to_string(),
        ));
    };
    let column = &parent.definition().columns()[input];
    let expression = replace_formula_tokens(formula, param_token, &column.name)?;
    let vector = ColumnType::vector(column.column_type.clone());
    let grouped = TableDefinition::new(vec![ColumnDefinition::new(
        column.name.as_str(),
        vector.clone(),
    )])
    .expect("one column");
    let parsed = compiler.parse(&expression).map_err(invalid_formula)?;
    if compiler
        .compile(&parsed, &grouped)
        .is_ok_and(|formula| formula.uses_row_variables())
    {
        unported!(
            "io.deephaven.engine.table.impl.by.FormulaChunkedOperator#propagateInitialState",
            "i, ii or k in an AggSpecFormula, which Java evaluates as the position of the \
             group in the result"
        );
    }
    let formula = ArrayFormula::compile(compiler, &expression, &[(column.name.as_str(), vector)])
        .map_err(invalid_formula)?;
    // Observed: `each` for a Boolean column is an `ObjectVector` whose element type Java
    // has lost, which a client receives as a list of the strings `true` and `false`; for
    // an Instant column, of the instants as text, and so for the other objects. Oxhaven
    // keeps the element type: allowed difference A27 of `PARITY.md` (owner item 3.3). The
    // objects `typed_formula_element` does not take are not ported.
    if let ColumnType::Vector(element) = formula.result_type() {
        if element.list_element().is_none() && !typed_formula_element(element) {
            unported!(
                "io.deephaven.engine.table.impl.by.FormulaChunkedOperator#FormulaChunkedOperator",
                "an AggSpecFormula whose result is a vector of {element:?}, which Java gives \
                 with the element type Object"
            );
        }
    }
    let source = FormulaSource::Grouped {
        source: parent.column(input),
        column_type: column.column_type.clone(),
    };
    Ok(Planned {
        reads: vec![input],
        ..Planned::new(
            Box::new(FormulaAgg::new(formula, vec![source], preserve_empty, true)),
            None,
        )
    })
}

/// What the formulas of an aggregation are compiled with: the compiler, and the constants
/// a formula aggregation may read besides the parent's columns.
#[derive(Clone, Copy)]
struct Formulas<'a> {
    compiler: Option<&'a dyn FormulaCompiler>,
    constants: &'a [FormulaConstant],
}

/// The operator of a formula over several columns ([`Aggregation::Formula`]), and the
/// key columns, by their index among `key_columns`, that the formula reads.
///
/// The formula is compiled against the columns of the parent, each as a vector of its
/// type unless it is grouped by, and may not read a column as an array (`Column_`) or use
/// `i`, `ii` or `k`. Java refuses a blink table.
///
/// The result row of a group is reported modified as the group aggregation's is, by the
/// columns the formula reads as vectors. A formula that reads no column at all has its
/// rows reported in the same way and its column never among the modified columns. Nor
/// has a formula that comes after a `group` aggregation (`after_group`): Java gives it
/// that aggregation's operator, which reports the rows, and the formula's own operator
/// then reports nothing, so that its column is not named. Observed in
/// `fixtures/formula_ticking.json`, table `group_then_formula`.
///
/// Behavior: io.deephaven.engine.table.impl.by.AggregationProcessor's `visit(Formula)`,
/// `prepareFormula`, `maybeInitializeVectorColumns` and `validateSelectColumnForFormula`;
/// io.deephaven.engine.table.impl.by.FormulaMultiColumnChunkedOperator#initializeRefreshing
fn multi_formula(
    parent: &Arc<dyn Table>,
    expression: &str,
    key_columns: &[usize],
    kind: ParentKind,
    preserve_empty: bool,
    after_group: bool,
    formulas: Formulas<'_>,
) -> Result<(Planned, Vec<usize>), AggregateError> {
    let Formulas {
        compiler,
        constants,
    } = formulas;
    if kind == ParentKind::Blink {
        return Err(AggregateError::BlinkUnsupported(AggSpec::Formula {
            formula: expression.to_string(),
            param_token: String::new(),
        }));
    }
    let Some(compiler) = compiler else {
        return Err(AggregateError::InvalidFormula(
            "a formula aggregation needs a formula compiler: use aggregate_with".to_string(),
        ));
    };
    let columns = parent.definition().columns();
    let seen = |index: usize| {
        let column = &columns[index];
        if key_columns.contains(&index) {
            column.column_type.clone()
        } else {
            ColumnType::vector(column.column_type.clone())
        }
    };
    // A constant takes the place of a column of its name, as Java's extra definitions
    // replace the table's in the map the formula is compiled against.
    let constant = |name: &str| constants.iter().find(|constant| constant.name == name);
    let mut all: Vec<(&str, ColumnType)> = columns
        .iter()
        .enumerate()
        .filter(|(_, column)| constant(&column.name).is_none())
        .map(|(index, column)| (column.name.as_str(), seen(index)))
        .collect();
    all.extend(
        constants
            .iter()
            .map(|constant| (constant.name.as_str(), constant.column_type.clone())),
    );
    let read_names: Vec<String> = ArrayFormula::compile(compiler, expression, &all)
        .map_err(invalid_formula)?
        .inputs_read()
        .to_vec();
    let mut inputs: Vec<(&str, ColumnType)> = Vec::new();
    let mut sources = Vec::new();
    let mut reads = Vec::new();
    let mut keys_read = Vec::new();
    for name in &read_names {
        if let Some(constant) = constant(name) {
            inputs.push((constant.name.as_str(), constant.column_type.clone()));
            sources.push(FormulaSource::Constant(constant.value.clone()));
            continue;
        }
        let index = parent
            .definition()
            .index_of(name)
            .expect("the formula compiled against the columns");
        inputs.push((columns[index].name.as_str(), seen(index)));
        match key_columns.iter().position(|&key| key == index) {
            Some(key) => {
                keys_read.push(key);
                sources.push(FormulaSource::Key(key));
            }
            None => {
                reads.push(index);
                sources.push(FormulaSource::Grouped {
                    source: parent.column(index),
                    column_type: columns[index].column_type.clone(),
                });
            }
        }
    }
    let read = &read_names;
    if read.is_empty() {
        let Some((name, column_type)) = all.first() else {
            unported!(
                "io.deephaven.engine.table.impl.by.FormulaMultiColumnChunkedOperator#propagateInitialState",
                "a formula aggregation of a table without columns"
            );
        };
        sources.push(FormulaSource::Unread(column_type.arrow_type()));
        inputs.push((name, column_type.clone()));
    }
    let formula = ArrayFormula::compile(compiler, expression, &inputs).map_err(invalid_formula)?;
    let op = FormulaAgg::new(
        formula,
        sources,
        preserve_empty,
        !read.is_empty() && !after_group,
    );
    Ok((
        Planned {
            reads,
            ..Planned::new(Box::new(op), None)
        },
        keys_read,
    ))
}

/// What Java's one shared group operator has when a later aggregation asks for it: the
/// columns it groups, and the names of the columns it shows.
///
/// A `group` aggregation makes the operator. A later `group`, and a later formula over
/// several columns, uses it, and when it needs a column the operator does not group yet
/// Java makes the operator again with that column, and gives the new one to every formula
/// operator made so far, also to those of formulas with a parameter token, which had a
/// group operator of their own. Such a formula then looks for its input among the
/// columns the shared operator shows.
///
/// Behavior: io.deephaven.engine.table.impl.by.AggregationProcessor.Converter#ensureGroupByOperator
#[derive(Default)]
struct SharedGroup<'a> {
    /// `None` until a `group` aggregation is seen.
    grouped: Option<Vec<&'a str>>,
    shown: Vec<&'a str>,
    /// The input columns of the formulas with a parameter token seen so far.
    token_inputs: Vec<&'a str>,
}

impl<'a> SharedGroup<'a> {
    fn group(&mut self, pairs: &'a [Pair]) -> Result<(), AggregateError> {
        if self.grouped.is_none() {
            self.grouped = Some(pairs.iter().map(|pair| pair.input.as_str()).collect());
            self.shown = pairs.iter().map(|pair| pair.output.as_str()).collect();
            return Ok(());
        }
        self.uses(pairs.iter().map(|pair| pair.input.as_str()))
    }

    /// A later aggregation reads the vectors of `columns`.
    fn uses(&mut self, columns: impl Iterator<Item = &'a str>) -> Result<(), AggregateError> {
        let Some(grouped) = &mut self.grouped else {
            return Ok(());
        };
        let before = grouped.len();
        for column in columns {
            if !grouped.contains(&column) {
                grouped.push(column);
            }
        }
        if grouped.len() == before || self.token_inputs.is_empty() {
            return Ok(());
        }
        // Behavior: FormulaChunkedOperator#propagateInitialState, which takes its input
        // from `groupBy.getResultColumns()` by the input's name.
        if let Some(missing) = self
            .token_inputs
            .iter()
            .find(|input| !self.shown.contains(input))
        {
            return Err(AggregateError::InvalidFormula(format!(
                "a formula with a parameter token for column {missing}, before a group \
                 aggregation that a later aggregation extends: Java fails with a \
                 NullPointerException"
            )));
        }
        unported!(
            "io.deephaven.engine.table.impl.by.AggregationProcessor.Converter#ensureGroupByOperator",
            "a formula with a parameter token that Java moves to the shared group operator, \
             where it reads the group aggregation's output of its input's name"
        );
    }
}

/// The incremental half of an aggregation.
struct Aggregating(Mutex<Aggregator>);

impl UnaryOperator for Aggregating {
    fn on_update(
        &self,
        _result: &QueryTable,
        upstream: &TableUpdate,
    ) -> Result<TableUpdate, TableFailure> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .on_update(upstream)
    }

    fn on_failure(&self, failure: &TableFailure) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .on_failure(failure);
    }
}

fn aggregate_inner(
    parent: &Arc<dyn Table>,
    aggregations: &[Aggregation],
    preserve_empty: bool,
    initial_groups: Option<&Arc<dyn Table>>,
    group_by: &[&str],
    append_only: bool,
    formulas: Formulas<'_>,
) -> Result<Arc<dyn Table>, AggregateError> {
    let compiler = formulas.compiler;
    if aggregations.is_empty() {
        return Err(AggregateError::NoAggregations);
    }
    let definition = parent.definition();
    let column = |name: &str| {
        definition
            .index_of(name)
            .ok_or_else(|| AggregateError::UnknownColumn(name.to_string()))
    };

    // Group-by columns named twice count once, as in Java's map of key columns.
    let mut key_columns: Vec<usize> = Vec::new();
    for name in group_by {
        let index = column(name)?;
        if !key_columns.contains(&index) {
            key_columns.push(index);
        }
    }
    let seed = initial_groups
        .map(|initial| {
            let columns = initial_group_columns(definition, &key_columns, initial.definition())?;
            Ok::<_, AggregateError>((initial.clone(), columns))
        })
        .transpose()?;
    // After the initial groups are checked and before any aggregation is planned, as in
    // Java.
    for &index in &key_columns {
        let key = &definition.columns()[index];
        if let ColumnType::Array(element) = &key.column_type {
            return Err(AggregateError::ArrayKey {
                column: key.name.clone(),
                element: (**element).clone(),
            });
        }
    }
    let mut result_columns: Vec<ColumnDefinition> = key_columns
        .iter()
        .map(|&index| definition.columns()[index].clone())
        .collect();

    let kind = ParentKind::of(&**parent);
    let keyed = !key_columns.is_empty();
    // Behavior: AggregationContext#getStateChangeRecorder takes the first operator that
    // records when a group gets its first row or loses its last. The first and last
    // operators of an add-only or blink table are recorders that record nothing
    // (NoopStateChangeRecorder: "We can never empty or reincarnate states"), which is
    // wrong for an initial group without rows; a count before them records.
    let never_records_states = matches!(kind, ParentKind::AddOnly | ParentKind::Blink)
        && aggregations
            .iter()
            .find_map(|aggregation| match aggregation {
                Aggregation::Count { .. } => Some(false),
                Aggregation::Columns {
                    spec:
                        AggSpec::First
                        | AggSpec::Last
                        | AggSpec::SortedFirst { .. }
                        | AggSpec::SortedLast { .. },
                    pairs,
                } if !pairs.is_empty() => Some(true),
                _ => None,
            })
            .unwrap_or(false);
    let mut layout = Layout {
        keys: (0..key_columns.len()).map(Some).collect(),
        ops: Vec::new(),
    };
    let mut operators: Vec<Planned> = Vec::new();
    let mut outputs: Vec<&str> = Vec::new();
    let mut planned: Vec<(&str, Planned)> = Vec::new();
    let mut shown: SharedShownRows = [None, None];
    // The key columns that formulas read, by their index among the key columns.
    let mut keys_read: Vec<usize> = Vec::new();
    let mut shared_group = SharedGroup::default();
    // What tells the constituents of a partition when the result has finished a step.
    let link = Arc::new(ResultLink::default());
    let mut partitions = 0;
    for aggregation in aggregations {
        match aggregation {
            Aggregation::Partition {
                column,
                include_group_by_columns,
            } => {
                // Behavior: AggregationProcessor.Converter#multiplePartitionsUnsupported
                // and #unsupportedForBlinkTables
                partitions += 1;
                if partitions > 1 {
                    return Err(AggregateError::Unsupported(
                        "Only one AggPartition is permitted per aggregation".into(),
                    ));
                }
                if kind == ParentKind::Blink {
                    return Err(AggregateError::Unsupported(
                        "Blink tables do not support Partition; use \
                         BlinkTableTools.blinkToAppendOnly to accumulate full history"
                            .into(),
                    ));
                }
                let partition = Partition::new(
                    parent,
                    &key_columns,
                    *include_group_by_columns,
                    link.clone(),
                );
                let watched = partition.watched_columns();
                let mut operator = Planned::new(Box::new(partition), None);
                operator.reads = watched;
                planned.push((column, operator));
            }
            Aggregation::Count { column } => {
                planned.push((column, Planned::new(Box::<Count>::default(), None)));
            }
            Aggregation::CountWhere { column, filters } => {
                planned.push((column, count_where(parent, filters, keyed, compiler)?));
            }
            Aggregation::Formula { column, expression } => {
                let (operator, keys) = multi_formula(
                    parent,
                    expression,
                    &key_columns,
                    kind,
                    preserve_empty,
                    shared_group.grouped.is_some(),
                    formulas,
                )?;
                keys_read.extend(keys);
                shared_group.uses(
                    operator
                        .reads
                        .iter()
                        .map(|&index| definition.columns()[index].name.as_str()),
                )?;
                planned.push((column, operator));
            }
            Aggregation::Columns { spec, pairs } => {
                if *spec == AggSpec::Group {
                    for pair in pairs {
                        column(&pair.input)?;
                    }
                    shared_group.group(pairs)?;
                }
                for pair in pairs {
                    let index = column(&pair.input)?;
                    if matches!(spec, AggSpec::Formula { .. }) {
                        shared_group.token_inputs.push(&pair.input);
                        let operator =
                            each_formula(spec, parent, index, kind, preserve_empty, compiler)?;
                        planned.push((&pair.output, operator));
                        continue;
                    }
                    let operator =
                        make_operator(spec, parent, index, kind, keyed, &pair.output, &mut shown)?
                            .ok_or_else(|| AggregateError::UnsupportedType {
                                spec: spec.clone(),
                                column: pair.input.clone(),
                                column_type: definition.columns()[index].column_type.clone(),
                            })?;
                    planned.push((&pair.output, operator));
                }
            }
        }
    }
    for (name, operator) in planned {
        if outputs.contains(&name) {
            return Err(AggregateError::DuplicateOutput(name.to_string()));
        }
        outputs.push(name);
        let output = ColumnDefinition::new(name, operator.op.result_type());
        // Behavior: AggregationContext#getResultColumns; see `Layout`.
        let key = key_columns
            .iter()
            .position(|&index| definition.columns()[index].name == name);
        match key.and_then(|key| layout.keys[key].take()) {
            Some(place) => {
                if key.is_some_and(|key| keys_read.contains(&key)) {
                    // Java's formula reads the result's column of that name, which is
                    // this output: observed, `K = K + 1` by `K` is a column of nulls.
                    unported!(
                        "io.deephaven.engine.table.impl.by.FormulaMultiColumnChunkedOperator#propagateInitialState",
                        "a formula that reads the group-by column {name}, whose place an \
                         aggregation output of that name takes"
                    );
                }
                result_columns[place] = output;
                layout.ops.push(place);
            }
            None => {
                layout.ops.push(result_columns.len());
                result_columns.push(output);
            }
        }
        operators.push(operator);
    }
    let result_definition = TableDefinition::new(result_columns)
        .map_err(|duplicate| AggregateError::DuplicateOutput(duplicate.0))?;

    // Behavior: the `setFlat` at the end of ChunkedOperatorAggregationHelper#aggregation.
    // Without `preserve_empty` an initial group that has no row yet leaves a gap in the
    // row set: a static result is flat when it has none, and a refreshing one is not.
    let gaps = !preserve_empty
        && seed
            .as_ref()
            .is_some_and(|(initial, _)| initial.is_refreshing() || !initial.row_set().is_empty());
    let flat = move |rows: &RowSet| match kind {
        ParentKind::Static => *rows == RowSet::flat(rows.size()),
        ParentKind::AddOnly | ParentKind::Blink => !gaps,
        ParentKind::General => !keyed,
    };
    let table = QueryTable::derive(parent, || {
        let mut aggregator = Aggregator::new(
            parent.clone(),
            key_columns,
            operators,
            preserve_empty,
            layout,
        )?;
        if let Some((initial, columns)) = &seed {
            aggregator.seed(initial, columns)?;
        }
        let rows = aggregator.initial()?;
        if kind != ParentKind::Static
            && !preserve_empty
            && never_records_states
            && aggregator.has_empty_group()
        {
            // Observed: Java accepts the request, and the result fails in the cycle that
            // brings such a group its first row ("RowSet update error detected": the row
            // is reported modified and never added). There is no result to match.
            unported!(
                "io.deephaven.engine.table.impl.by.BaseAddOnlyFirstOrLastChunkedOperator",
                "initial groups that the add-only table has no rows for, without \
                 preserveEmpty, with first, last, sortedFirst or sortedLast before any \
                 count: Java's result fails when such a group gets its first row"
            );
        }
        let flat = flat(&rows);
        let mut spec = TableSpec::new(result_definition, rows, aggregator.columns());
        if flat {
            spec = spec.flat();
        }
        if append_only {
            let mut attributes = TableAttributes::default();
            attributes.append_only = true;
            spec = spec.with_attributes(attributes);
        }
        Ok((spec, Aggregating(Mutex::new(aggregator))))
    })?;
    let result: Weak<QueryTable> = Arc::downgrade(&table);
    link.set(result);
    // Behavior: QueryTable#aggBy and #aggAllBy memoize their result. Where #aggBy puts the
    // columns in another order afterwards, with a `view` of a copy, the answer is a copy
    // with the same attributes.
    Ok(memoized(parent, CopyType::None, true, table)?)
}

/// Groups the rows of `parent` by the `group_by` columns. The result has the group-by
/// columns, then every other column of `parent` as a vector of each group's values: the
/// `group` aggregation ([`AggSpec::Group`]) of each. A table whose columns are all grouped
/// by has nothing to aggregate, which Java refuses.
///
/// The gRPC handler has its own form of this, which also leaves out formatting columns.
///
/// Behavior: io.deephaven.api.TableOperationsDefaults#groupBy(Collection), which is
/// io.deephaven.engine.table.impl.QueryTable#aggAllBy with `AggSpec.group()`
pub fn group_by(
    parent: &Arc<dyn Table>,
    group_by: &[&str],
) -> Result<Arc<dyn Table>, AggregateError> {
    let definition = parent.definition();
    if let Some(unknown) = group_by
        .iter()
        .find(|name| definition.index_of(name).is_none())
    {
        return Err(AggregateError::UnknownColumn(unknown.to_string()));
    }
    let pairs: Vec<Pair> = definition
        .columns()
        .iter()
        .filter(|column| !group_by.contains(&column.name.as_str()))
        .map(|column| Pair::of(column.name.as_str()))
        .collect();
    if pairs.is_empty() {
        return Err(AggregateError::NothingToAggregate);
    }
    aggregate(
        parent,
        &[Aggregation::columns(AggSpec::Group, pairs)],
        false,
        group_by,
    )
}
