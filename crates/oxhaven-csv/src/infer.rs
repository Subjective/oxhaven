//! From the cells of a column to its type and values.
//!
//! A column whose type the caller named is read with that type's parser, and a cell it
//! does not take is an error. Otherwise the type is inferred, by the rules of Java's
//! reader:
//!
//! - An empty cell is null and says nothing about the type. A column of nulls only is a
//!   `String` column.
//! - The first cell with text decides the family. A number starts the numeric family; then
//!   `true` or `false` starts booleans, and a date-time starts instants.
//! - Numeric: `int` as far as the cells are `int`s, then `long` from the first cell that
//!   is not, then `double`. The column has the last type that was needed and the earlier
//!   values are converted to it. The null of a type is not one of its values: an `int`
//!   column cannot hold `-2147483648`, which makes it a `long` column.
//! - When a cell does not fit its family, and for every other column: `char` if every
//!   cell with text is a single character, else `String`.
//!
//! Each parser carries on from the cell the one before it stopped at, and the rows above
//! are read again only by the parser that reaches the end. That is why what a cell
//! "would have been" under another type never matters.

use std::sync::Arc;

use arrow::array::{ArrayRef, ArrowPrimitiveType, BooleanArray, NullBufferBuilder, PrimitiveArray};
use arrow::buffer::{BooleanBuffer, ScalarBuffer};
use arrow::datatypes::ArrowNativeType;
use arrow::datatypes::{
    Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Int8Type, TimestampNanosecondType,
    UInt16Type,
};
use oxhaven_contracts::schema::ColumnType;

use crate::cells::CellColumn;
use crate::tokens::{self, DateTime};
use crate::{not_ported, CsvError};

/// A type a column can be read as.
///
/// Behavior: the parsers of `io.deephaven.csv.parsers.Parsers` that
/// `deephaven.csv.read` can name
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Parser {
    Boolean,
    Byte,
    Short,
    Int,
    Long,
    /// A `float`: the cell read as a `double` and narrowed (`Parsers.FLOAT_FAST`).
    Float,
    Double,
    DateTime,
    Char,
    String,
}

impl Parser {
    /// The class of Java's parser, which its error message names.
    fn java_class(self) -> &'static str {
        match self {
            Parser::Boolean => "io.deephaven.csv.parsers.BooleanAsByteParser",
            Parser::Byte => "io.deephaven.csv.parsers.ByteParser",
            Parser::Short => "io.deephaven.csv.parsers.ShortParser",
            Parser::Int => "io.deephaven.csv.parsers.IntParser",
            Parser::Long => "io.deephaven.csv.parsers.LongParser",
            Parser::Float => "io.deephaven.csv.parsers.FloatFastParser",
            Parser::Double => "io.deephaven.csv.parsers.DoubleParser",
            Parser::DateTime => "io.deephaven.csv.parsers.DateTimeAsLongParser",
            Parser::Char => "io.deephaven.csv.parsers.CharParser",
            Parser::String => "io.deephaven.csv.parsers.StringParser",
        }
    }
}

/// The values of a run of rows, and which of them are null.
pub(crate) struct Run<T> {
    values: Vec<T>,
    nulls: NullBufferBuilder,
}

impl<T: Default> Run<T> {
    fn with_capacity(rows: usize) -> Self {
        Run {
            values: Vec::with_capacity(rows),
            nulls: NullBufferBuilder::new(rows),
        }
    }

    fn push(&mut self, value: T) {
        self.values.push(value);
        self.nulls.append_non_null();
    }

    fn push_nulls(&mut self, rows: usize) {
        self.values
            .extend(std::iter::repeat_with(T::default).take(rows));
        self.nulls.append_n_nulls(rows);
    }

    /// The same rows as `U`, with room for as many rows as `self` had.
    fn widened<U>(self, widen: impl FnMut(T) -> U) -> Run<U> {
        let mut values = Vec::with_capacity(self.values.capacity());
        values.extend(self.values.into_iter().map(widen));
        Run {
            values,
            nulls: self.nulls,
        }
    }

    /// `self` followed by `tail`.
    fn extend(&mut self, mut tail: Run<T>) {
        self.values.append(&mut tail.values);
        let rows = tail.nulls.len();
        match tail.nulls.finish() {
            Some(nulls) => self.nulls.append_buffer(&nulls),
            None => self.nulls.append_n_non_nulls(rows),
        }
    }
}

impl<T: ArrowNativeType> Run<T> {
    fn into_array<A: ArrowPrimitiveType<Native = T>>(mut self) -> PrimitiveArray<A> {
        PrimitiveArray::new(ScalarBuffer::from(self.values), self.nulls.finish())
    }
}

/// The values of a column, or of a run of its rows. A `String` column has none here: it
/// is made of the cells as they are ([`CellColumn::into_strings`]).
pub(crate) enum Values {
    Boolean(Run<bool>),
    Byte(Run<i8>),
    Short(Run<i16>),
    Int(Run<i32>),
    Long(Run<i64>),
    Float(Run<f32>),
    Double(Run<f64>),
    /// Nanoseconds since the epoch, and the zone of the first cell that is a time in a
    /// zone with rules, which this crate cannot read yet: the column is refused when it
    /// ends up a date-time column, and not otherwise.
    DateTime(Run<i64>, Option<String>),
    Char(Run<u16>),
    String,
}

impl Values {
    /// No values yet, of the type of `parser`, with room for `rows` rows.
    fn empty(parser: Parser, rows: usize) -> Values {
        match parser {
            Parser::Boolean => Values::Boolean(Run::with_capacity(rows)),
            Parser::Byte => Values::Byte(Run::with_capacity(rows)),
            Parser::Short => Values::Short(Run::with_capacity(rows)),
            Parser::Int => Values::Int(Run::with_capacity(rows)),
            Parser::Long => Values::Long(Run::with_capacity(rows)),
            Parser::Float => Values::Float(Run::with_capacity(rows)),
            Parser::Double => Values::Double(Run::with_capacity(rows)),
            Parser::DateTime => Values::DateTime(Run::with_capacity(rows), None),
            Parser::Char => Values::Char(Run::with_capacity(rows)),
            Parser::String => Values::String,
        }
    }

    fn column_type(&self) -> ColumnType {
        match self {
            Values::Boolean(_) => ColumnType::Boolean,
            Values::Byte(_) => ColumnType::Byte,
            Values::Short(_) => ColumnType::Short,
            Values::Int(_) => ColumnType::Int,
            Values::Long(_) => ColumnType::Long,
            Values::Float(_) => ColumnType::Float,
            Values::Double(_) => ColumnType::Double,
            Values::DateTime(..) => ColumnType::Instant,
            Values::Char(_) => ColumnType::Char,
            Values::String => ColumnType::String,
        }
    }

    /// The values as the Arrow array of their column type; `cells` are those of a
    /// `String` column.
    fn into_array(self, cells: CellColumn) -> Result<ArrayRef, CsvError> {
        Ok(match self {
            Values::Boolean(mut run) => {
                let values = BooleanBuffer::collect_bool(run.values.len(), |row| run.values[row]);
                Arc::new(BooleanArray::new(values, run.nulls.finish()))
            }
            Values::Byte(run) => Arc::new(run.into_array::<Int8Type>()),
            Values::Short(run) => Arc::new(run.into_array::<Int16Type>()),
            Values::Int(run) => Arc::new(run.into_array::<Int32Type>()),
            Values::Long(run) => Arc::new(run.into_array::<Int64Type>()),
            Values::Float(run) => Arc::new(run.into_array::<Float32Type>()),
            Values::Double(run) => Arc::new(run.into_array::<Float64Type>()),
            Values::Char(run) => Arc::new(run.into_array::<UInt16Type>()),
            Values::String => Arc::new(cells.into_strings()?),
            Values::DateTime(_, Some(zone)) => {
                return Err(not_ported(
                    "io.deephaven.csv.DeephavenTimeZoneParser#tryParse",
                    format_args!("a date-time in the time zone {zone}"),
                ))
            }
            Values::DateTime(run, None) => Arc::new(
                run.into_array::<TimestampNanosecondType>()
                    .with_timezone("UTC"),
            ),
        })
    }

    /// `self` followed by `tail`, which is of the same type.
    fn followed_by(mut self, tail: Values) -> Values {
        match (&mut self, tail) {
            (Values::Boolean(head), Values::Boolean(tail)) => head.extend(tail),
            (Values::Byte(head), Values::Byte(tail)) => head.extend(tail),
            (Values::Short(head), Values::Short(tail)) => head.extend(tail),
            (Values::Int(head), Values::Int(tail)) => head.extend(tail),
            (Values::Long(head), Values::Long(tail)) => head.extend(tail),
            (Values::Float(head), Values::Float(tail)) => head.extend(tail),
            (Values::Double(head), Values::Double(tail)) => head.extend(tail),
            (Values::Char(head), Values::Char(tail)) => head.extend(tail),
            (Values::DateTime(head, zone), Values::DateTime(tail, tail_zone)) => {
                head.extend(tail);
                // the first such cell in row order
                if zone.is_none() {
                    *zone = tail_zone;
                }
            }
            (Values::String, Values::String) => {}
            _ => unreachable!("two runs of one parser have one type"),
        }
        self
    }
}

/// What the parsers of one column share.
struct Column<'a> {
    cells: &'a CellColumn,
    /// Whether every cell with text read so far is one byte long or one character: only
    /// then can the column still be a `char` column.
    ///
    /// Behavior: `io.deephaven.csv.parsers.Parser.GlobalContext#isNullOrWidthOneSoFar`
    width_one: bool,
}

/// A parser of the cells of one type: the value of a cell with text, or `None` when the
/// parser does not take it. The flag is [`Column::width_one`].
trait ReadCell<T>: FnMut(&[u8], &mut bool) -> Result<Option<T>, CsvError> {}

impl<T, F: FnMut(&[u8], &mut bool) -> Result<Option<T>, CsvError>> ReadCell<T> for F {}

// a number, a date-time or a string longer than one byte rules out `char`
fn wide(cell: &[u8], width_one: &mut bool) {
    if cell.len() > 1 {
        *width_one = false;
    }
}

fn integer<T: TryFrom<i64> + PartialEq>(null: T) -> impl ReadCell<T> {
    move |cell, width_one| {
        let value = tokens::parse_long(cell).and_then(|value| T::try_from(value).ok());
        let value = value.filter(|value| *value != null);
        if value.is_some() {
            wide(cell, width_one);
        }
        Ok(value)
    }
}

fn double() -> impl ReadCell<f64> {
    |cell, width_one| {
        let value = tokens::parse_double(cell)?.filter(|value| *value != -f64::MAX);
        if value.is_some() {
            wide(cell, width_one);
        }
        Ok(value)
    }
}

impl Column<'_> {
    /// Reads rows `begin..end` as `T` onto the end of `run`, stopping at the first cell
    /// `read` does not take. Gives the row it stopped at, which is `end` when it took them
    /// all.
    fn run_of<T: Default>(
        &mut self,
        run: &mut Run<T>,
        begin: usize,
        end: usize,
        mut read: impl ReadCell<T>,
    ) -> Result<usize, CsvError> {
        for row in begin..end {
            let cell = self.cells.get(row);
            if cell.is_empty() {
                run.push_nulls(1);
            } else {
                match read(cell, &mut self.width_one)? {
                    Some(value) => run.push(value),
                    None => return Ok(row),
                }
            }
        }
        Ok(end)
    }

    /// Reads rows `begin..end` onto the end of `values` with the parser of their type, as
    /// [`Column::run_of`].
    ///
    /// Behavior: `io.deephaven.csv.parsers.Parser#tryParse` of each parser, with the
    /// reserved values of `io.deephaven.csv.CsvTools#makeMySinkFactory`: the null of each
    /// primitive type is not a value a cell can have
    fn run(&mut self, values: &mut Values, begin: usize, end: usize) -> Result<usize, CsvError> {
        match values {
            Values::Byte(run) => self.run_of(run, begin, end, integer(i8::MIN)),
            Values::Short(run) => self.run_of(run, begin, end, integer(i16::MIN)),
            Values::Int(run) => self.run_of(run, begin, end, integer(i32::MIN)),
            Values::Long(run) => self.run_of(run, begin, end, integer(i64::MIN)),
            Values::Double(run) => self.run_of(run, begin, end, double()),
            Values::Float(run) => self.run_of(run, begin, end, |cell, width_one| {
                // Behavior: `io.deephaven.csv.tokenization.RangeTests#isInRangeForFloat`
                let in_range =
                    |value: &f64| !value.is_finite() || value.abs() <= f64::from(f32::MAX);
                let value = tokens::parse_double(cell)?
                    .filter(in_range)
                    .filter(|value| *value != f64::from(-f32::MAX));
                if value.is_some() {
                    wide(cell, width_one);
                }
                Ok(value.map(|value| value as f32))
            }),
            Values::Boolean(run) => self.run_of(run, begin, end, |cell, width_one| {
                let value = tokens::parse_boolean(cell);
                if value.is_some() {
                    *width_one = false;
                }
                Ok(value)
            }),
            Values::DateTime(run, zone) => self.run_of(run, begin, end, |cell, width_one| {
                let value = match tokens::parse_date_time(cell)? {
                    None | Some(DateTime::Nanos(i64::MIN)) => return Ok(None),
                    Some(DateTime::Nanos(nanos)) => nanos,
                    Some(DateTime::Region(region)) => {
                        zone.get_or_insert(region);
                        0
                    }
                };
                wide(cell, width_one);
                Ok(Some(value))
            }),
            Values::Char(run) => {
                if !self.width_one {
                    return Ok(begin);
                }
                self.run_of(run, begin, end, |cell, width_one| {
                    let Some(value) = tokens::parse_char(cell) else {
                        *width_one = false;
                        return Ok(None);
                    };
                    Ok((value != u16::MAX).then_some(value))
                })
            }
            // every cell is a string
            Values::String => Ok(end),
        }
    }

    /// The whole column read with `parser`, which is the last one there is to try.
    ///
    /// Behavior: `io.deephaven.csv.reading.ParseDenseStorageToColumn.OnePhaseParser#onePhaseParse`
    fn one_phase(&mut self, parser: Parser) -> Result<Values, CsvError> {
        let end = self.cells.len();
        let mut values = Values::empty(parser, end);
        let stop = self.run(&mut values, 0, end)?;
        if stop < end {
            return Err(CsvError::Invalid(format!(
                "Parsing failed on input, with nothing left to fall back to. Parser {} \
                 successfully parsed {stop} items before failure.",
                parser.java_class()
            )));
        }
        Ok(values)
    }

    /// The numeric family, from the first cell with text at row `first`. The values read
    /// so far are widened in place when a cell needs a wider type.
    ///
    /// Behavior: `io.deephaven.csv.reading.ParseDenseStorageToColumn#parseNumerics` and
    /// `#unifyNumericResults`
    fn numerics(&mut self, first: usize) -> Result<Values, CsvError> {
        let end = self.cells.len();
        let mut ints = Run::with_capacity(end);
        ints.push_nulls(first);
        let stop = self.run_of(&mut ints, first, end, integer(i32::MIN))?;
        if stop == end {
            return Ok(Values::Int(ints));
        }
        let mut longs = ints.widened(i64::from);
        let stop = self.run_of(&mut longs, stop, end, integer(i64::MIN))?;
        if stop == end {
            return Ok(Values::Long(longs));
        }
        // Behavior: `io.deephaven.csv.reading.TypeConverter#copyLongToDouble`, a cast
        let mut doubles = longs.widened(|value| value as f64);
        let stop = self.run_of(&mut doubles, stop, end, double())?;
        if stop == end {
            return Ok(Values::Double(doubles));
        }
        self.others(None, stop)
    }

    /// What is left when the column is not numeric: `first`, the parser the first cell
    /// with text suggested, if any, then `char`, each from the row the one before stopped
    /// at, starting with `from`; and `String` for the whole column when neither reaches
    /// the end.
    ///
    /// Behavior: `io.deephaven.csv.reading.ParseDenseStorageToColumn.AFewOtherParsers#parse`
    fn others(&mut self, first: Option<Parser>, from: usize) -> Result<Values, CsvError> {
        let end = self.cells.len();
        let mut begin = from;
        for parser in first.into_iter().chain([Parser::Char]) {
            let mut tail = Values::empty(parser, end - begin);
            let stop = self.run(&mut tail, begin, end)?;
            if stop < end {
                begin = stop;
                continue;
            }
            if begin == 0 {
                return Ok(tail);
            }
            // the rows before the parser took over: nulls, or cells that a parser tried
            // earlier took and that this one takes as well
            let mut head = Values::empty(parser, end);
            let stop = self.run(&mut head, 0, begin)?;
            if stop < begin {
                return Err(CsvError::Invalid(format!(
                    "Logic error: second parser phase failed on input. Parser was: {}",
                    parser.java_class()
                )));
            }
            return Ok(head.followed_by(tail));
        }
        self.one_phase(Parser::String)
    }
}

/// The type and values of a column from its cells: read with `parser`, or inferred. The
/// cells are consumed: a `String` column is made of them.
///
/// Behavior: `io.deephaven.csv.reading.ParseDenseStorageToColumn#doit` with the parsers
/// `io.deephaven.csv.parsers.Parsers#DEFAULT` when none is named, and `Parsers#STRING` for
/// a column without a value
pub(crate) fn column_array(
    cells: CellColumn,
    parser: Option<Parser>,
) -> Result<(ColumnType, ArrayRef), CsvError> {
    let values = column_values(&cells, parser)?;
    let column_type = values.column_type();
    Ok((column_type, values.into_array(cells)?))
}

fn column_values(cells: &CellColumn, parser: Option<Parser>) -> Result<Values, CsvError> {
    let mut column = Column {
        cells,
        width_one: true,
    };
    if let Some(parser) = parser {
        return column.one_phase(parser);
    }
    let Some(first) = (0..cells.len()).find(|row| !cells.get(*row).is_empty()) else {
        return column.one_phase(Parser::String);
    };
    let cell = cells.get(first);
    if tokens::parse_double(cell)?.is_some() {
        return column.numerics(first);
    }
    let suggested = if tokens::parse_boolean(cell).is_some() {
        Some(Parser::Boolean)
    } else if tokens::parse_date_time(cell)?.is_some() {
        Some(Parser::DateTime)
    } else {
        None
    };
    column.others(suggested, first)
}
