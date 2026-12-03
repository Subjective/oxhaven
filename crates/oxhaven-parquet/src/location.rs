//! A Parquet file as a location of a stored table.

use crate::cache;
use crate::schema::{self, FileColumn};
use crate::{not_ported, ReadError, ReadOptions, UnsignedLongTarget};
use arrow::array::{
    downcast_primitive_array, new_null_array, Array, ArrayRef, ArrowPrimitiveType, AsArray,
    BinaryArray, BooleanArray, BooleanBufferBuilder, Int64Array, Int8Array, ListArray,
    PrimitiveArray, StringArray, Time64NanosecondArray, UInt32Array,
};
use arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow::compute::{cast_with_options, concat, filter, take, CastOptions};
use arrow::datatypes::{
    DataType, Field, Time32MillisecondType, Time64MicrosecondType, Time64NanosecondType, TimeUnit,
    TimestampNanosecondType, UInt64Type,
};
use bytes::Bytes;
use oxhaven_column::java_values::{
    big_decimal_cell, big_decimal_precision, big_decimal_text, big_integer_cell,
    big_integer_cell_unsigned, minimal,
};
use oxhaven_column::parallel::map_pieces;
use oxhaven_column::sentinel::sentinels_to_nulls;
use oxhaven_contracts::rowset::{RowKey, RowSet};
use oxhaven_contracts::schema::{ColumnDefinition, ColumnType, TableDefinition};
use oxhaven_contracts::table::TableFailure;
use oxhaven_engine::source::TableLocation;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection,
    RowSelector,
};
use parquet::arrow::ProjectionMask;
use parquet::basic::{Compression, LogicalType, Type as PhysicalType};
use parquet::column::reader::{ColumnReader, ColumnReaderImpl};
use parquet::data_type::DataType as ParquetDataType;
use parquet::errors::ParquetError;
use parquet::file::properties::ReaderProperties;
use parquet::file::reader::{ChunkReader, Length, RowGroupReader};
use parquet::file::serialized_reader::SerializedRowGroupReader;
use std::fs::File;
use std::io::{BufReader, Read};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};

/// One Parquet file. Opening it reads the footer. The values of a column are decoded a
/// row group at a time, when a row of the group is first read, and kept while the cache of
/// decoded values has room for them (`crate::cache`). A read of a few rows of a row group
/// that is not decoded decodes those rows alone, and keeps nothing.
///
/// Behavior: `io.deephaven.parquet.table.location.ParquetTableLocation` and
/// `ParquetColumnLocation`. Java keeps the pages it has decoded behind soft references.
pub(crate) struct ParquetLocation {
    /// The key of this location's entries in the cache of decoded values.
    id: u64,
    name: String,
    path: PathBuf,
    metadata: ArrowReaderMetadata,
    /// For each column of the table, where it is in the file; `None` for a column the
    /// file does not have, which reads as nulls.
    columns: Vec<Option<FileColumn>>,
    types: Vec<ColumnType>,
    /// For each partitioning column of the table, the value every row of the file has in
    /// it: an array of one element.
    constants: Vec<Option<ArrayRef>>,
    /// The first row of each row group, and after them the number of rows of the file.
    group_rows: Vec<u64>,
    /// The decoded values of each row group's columns, while the cache or a reader holds
    /// them: `groups * columns` cells.
    decoded: Vec<Mutex<Option<Weak<dyn Array>>>>,
}

/// The footer of a file and its columns, read once.
pub(crate) struct Loaded {
    metadata: ArrowReaderMetadata,
    columns: Vec<FileColumn>,
}

/// The ids of locations, for the cache of decoded values.
static NEXT_ID: AtomicU64 = AtomicU64::new(0);

/// How much smaller than its row group a read must be to decode only the rows it asks for:
/// a read of at most an eighth of a row group that is not decoded decodes those rows, and
/// anything larger decodes the row group and keeps it.
const PARTIAL_READ: u64 = 8;

fn failure(message: impl Into<String>) -> TableFailure {
    TableFailure {
        message: message.into(),
    }
}

/// The codecs whose crates this build has (`docs/STORAGE.md`, "Dependencies").
pub(crate) fn check_codec(path: &Path, codec: Compression) -> Result<(), ReadError> {
    match codec {
        Compression::UNCOMPRESSED
        | Compression::SNAPPY
        | Compression::GZIP(_)
        | Compression::LZ4
        | Compression::ZSTD(_)
        | Compression::LZ4_RAW => Ok(()),
        other => Err(not_ported(
            "io.deephaven.parquet.compress.DeephavenCompressorAdapterFactory#getByName",
            format_args!("{}: pages compressed with {other}", path.display()),
        )),
    }
}

impl ParquetLocation {
    /// Reads the footer of `path` and the columns of the file.
    pub(crate) fn load(path: &Path, options: &ReadOptions) -> Result<Loaded, ReadError> {
        let problem =
            |error: &dyn std::fmt::Display| ReadError::Io(format!("{}: {error}", path.display()));
        let file = File::open(path).map_err(|error| problem(&error))?;
        // the types come from the Parquet schema, as in Java, not from an Arrow schema
        // the writer may have left in the footer
        let reader_options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
        let metadata =
            ArrowReaderMetadata::load(&file, reader_options).map_err(|error| problem(&error))?;
        let footer = metadata.metadata();
        let file_metadata = footer.file_metadata();
        let columns = schema::columns(
            file_metadata.schema_descr(),
            file_metadata.key_value_metadata(),
            options,
        )?;
        for group in footer.row_groups() {
            for chunk in group.columns() {
                check_codec(path, chunk.compression())?;
            }
        }
        // what the reader will hand back must be a plain array or a list of plain values
        for column in &columns {
            let field = metadata.schema().field(column.root);
            if column.nested || column.column_type == ColumnType::array(ColumnType::Byte) {
                // the one leaf of a struct, or bytes that are no list: `decode` knows both
                continue;
            }
            let plain = match (column.column_type.list_element(), field.data_type()) {
                (Some(_), DataType::List(element)) => !element.data_type().is_nested(),
                (Some(_), _) => false,
                (None, stored) => !stored.is_nested(),
            };
            if !plain {
                return Err(not_ported(
                    "io.deephaven.parquet.table.location.ParquetColumnLocation#makeToPage",
                    format_args!(
                        "{}: column {} of type {:?}, stored as {}",
                        path.display(),
                        column.name,
                        column.column_type,
                        field.data_type()
                    ),
                ));
            }
        }
        Ok(Loaded { metadata, columns })
    }

    fn new(
        path: &Path,
        metadata: ArrowReaderMetadata,
        columns: Vec<Option<FileColumn>>,
        types: Vec<ColumnType>,
        constants: Vec<Option<ArrayRef>>,
    ) -> Self {
        let mut group_rows = vec![0];
        let mut rows = 0;
        for group in metadata.metadata().row_groups() {
            rows += group.num_rows().max(0) as u64;
            group_rows.push(rows);
        }
        let cells = (group_rows.len() - 1) * columns.len();
        Self {
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            name: path.display().to_string(),
            path: path.to_path_buf(),
            metadata,
            columns,
            types,
            constants,
            group_rows,
            decoded: (0..cells).map(|_| Mutex::new(None)).collect(),
        }
    }

    /// The columns of the file at `path`, which need not hold rows: a metadata file has
    /// columns too.
    ///
    /// Behavior: `io.deephaven.parquet.table.ParquetSchemaReader#convertSchema` of the
    /// footer of a file
    pub(crate) fn file_columns(loaded: &Loaded) -> Vec<ColumnDefinition> {
        let columns = loaded.columns.iter();
        columns
            .map(|column| ColumnDefinition::new(&column.name, column.column_type.clone()))
            .collect()
    }

    /// [`Self::file_columns`], each with the name of its field in the file.
    pub(crate) fn named_file_columns(
        path: &Path,
        options: &ReadOptions,
    ) -> Result<Vec<(String, ColumnDefinition)>, ReadError> {
        let Loaded { metadata, columns } = Self::load(path, options)?;
        let fields = metadata.parquet_schema().root_schema().get_fields();
        let columns = columns.into_iter().map(|column| {
            let field = fields[column.root].name().to_string();
            (
                field,
                ColumnDefinition::new(column.name, column.column_type),
            )
        });
        Ok(columns.collect())
    }

    /// The key of this location's entries in the cache of decoded values.
    #[cfg(test)]
    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    /// The number of row groups of the file.
    pub(crate) fn row_groups(&self) -> usize {
        self.group_rows.len() - 1
    }

    /// The file at `path` as a location of a table with the columns of `definition`. A
    /// column the file does not have reads as nulls; a column the file has with another
    /// type is refused. A partitioning column is not read from the file, whether the file
    /// has it or not: every row has the value `partitions` gives for its name, an array of
    /// one element, or null.
    ///
    /// Behavior: `io.deephaven.parquet.table.location.ParquetTableLocation#makeColumnLocation`
    /// and `ParquetColumnLocation#exists`; Java converts between some types where a file
    /// disagrees with the definition, which is not ported.
    ///
    /// `loaded` is the footer of the file when it has been read already.
    pub(crate) fn open(
        path: &Path,
        loaded: Option<Loaded>,
        definition: &TableDefinition,
        options: &ReadOptions,
        partitions: &[(&str, ArrayRef)],
    ) -> Result<Self, ReadError> {
        let loaded = match loaded {
            Some(loaded) => loaded,
            None => Self::load(path, options)?,
        };
        let Loaded {
            metadata,
            columns: mut found,
        } = loaded;
        let mut columns = Vec::with_capacity(definition.columns().len());
        let mut constants = Vec::with_capacity(definition.columns().len());
        for wanted in definition.columns() {
            if wanted.partitioning {
                let value = partitions.iter().find(|(name, _)| *name == wanted.name);
                let value = value.map(|(_, value)| value.clone());
                let null = || new_null_array(&wanted.column_type.arrow_type(), 1);
                constants.push(Some(value.unwrap_or_else(null)));
                columns.push(None);
                continue;
            }
            constants.push(None);
            let position = found.iter().position(|column| column.name == wanted.name);
            let column = position.map(|position| found.swap_remove(position));
            if let Some(column) = column
                .as_ref()
                .filter(|c| c.column_type != wanted.column_type)
            {
                return Err(not_ported(
                    "io.deephaven.parquet.table.location.ParquetColumnLocation#makeToPage",
                    format_args!(
                        "{}: column {} is {:?} in this file and {:?} in the table",
                        path.display(),
                        wanted.name,
                        column.column_type,
                        wanted.column_type
                    ),
                ));
            }
            columns.push(column);
        }
        let types = definition.columns().iter();
        let types = types.map(|column| column.column_type.clone()).collect();
        Ok(Self::new(path, metadata, columns, types, constants))
    }

    /// Decodes the values of row group `group` of the file column `column`: all of them,
    /// or with `ranges`, those of these rows of the group, in order.
    fn decode(
        &self,
        file: &Opened,
        group: usize,
        column: &FileColumn,
        ranges: Option<&[Range<usize>]>,
    ) -> Result<ArrayRef, TableFailure> {
        let problem = |error: &dyn std::fmt::Display| failure(format!("{}: {error}", self.name));
        let named = |message: String| problem(&format_args!("column {}: {message}", column.name));
        let group_size = (self.group_rows[group + 1] - self.group_rows[group]) as usize;
        let rows = ranges.map_or(group_size, |ranges| ranges.iter().map(Range::len).sum());
        let descriptor = self.metadata.parquet_schema().column(column.leaf);
        if column.nested && descriptor.max_def_level() > 1 {
            // Behavior: `io.deephaven.parquet.base.ColumnPageReaderImpl`, which refuses a
            // value that two levels of its path can leave out
            return Err(named(
                "Failed to read parquet page because nested optional levels are not supported"
                    .to_string(),
            ));
        }
        let values = if let Some(LogicalType::Decimal(decimal)) = schema::annotation(&descriptor) {
            let raw = self.raw(file, group, column.leaf, rows).map_err(named)?;
            let decimal = Decimal {
                precision: decimal.precision,
                scale: decimal.scale,
                fixed: descriptor.physical_type() == PhysicalType::FIXED_LEN_BYTE_ARRAY,
                integer: column.column_type == ColumnType::BigInteger,
            };
            decimal.cells(raw).map_err(named)?
        } else {
            let projection = ProjectionMask::roots(self.metadata.parquet_schema(), [column.root]);
            let mut builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
                file.clone(),
                self.metadata.clone(),
            )
            .with_projection(projection)
            .with_row_groups(vec![group])
            .with_batch_size(rows.max(1));
            if let Some(ranges) = ranges {
                builder = builder.with_row_selection(selection(ranges));
            }
            let reader = builder.build().map_err(|error| problem(&error))?;
            let mut batches = Vec::new();
            for batch in reader {
                let batch = batch.map_err(|error| problem(&error))?;
                batches.push(batch.column(0).clone());
            }
            let values = match batches.as_slice() {
                [one] => one.clone(),
                many => {
                    let arrays: Vec<&dyn Array> = many.iter().map(|batch| batch.as_ref()).collect();
                    concat(&arrays).map_err(|error| problem(&error))?
                }
            };
            let values = if column.nested {
                only_field(values).map_err(named)?
            } else {
                values
            };
            to_column_type(values, &column.column_type, column.unsigned_long).map_err(named)?
        };
        if values.len() != rows {
            return Err(problem(&format_args!(
                "column {} has {} values in a row group of {rows} rows",
                column.name,
                values.len()
            )));
        }
        Ok(values)
    }

    /// Whether a read of some rows of `column` may decode those rows alone: whether no
    /// value of the column can fail to convert to its column type, so that leaving rows
    /// out cannot leave out an error. A decimal, a time of day, a date and time, an
    /// unsigned long that must fit a long, a timestamp in a unit other than nanoseconds
    /// and a list are always decoded a row group at a time.
    fn reads_rows_alone(&self, column: &FileColumn) -> bool {
        let descriptor = self.metadata.parquet_schema().column(column.leaf);
        if matches!(
            schema::annotation(&descriptor),
            Some(LogicalType::Decimal(_))
        ) {
            return false;
        }
        match &column.column_type {
            ColumnType::Boolean
            | ColumnType::Byte
            | ColumnType::Char
            | ColumnType::Short
            | ColumnType::Int
            | ColumnType::Float
            | ColumnType::Double
            | ColumnType::String
            | ColumnType::LocalDate => true,
            ColumnType::Long => column.unsigned_long != Some(UnsignedLongTarget::Long),
            ColumnType::Instant => matches!(
                self.metadata.schema().field(column.root).data_type(),
                DataType::Timestamp(TimeUnit::Nanosecond, _)
            ),
            _ => false,
        }
    }

    /// The values of the leaf column `leaf` in row group `group` as the file holds them,
    /// before any logical type: an integer as the bytes of its two's complement, bytes as
    /// they are, and `None` for a value that is left out.
    fn raw(&self, file: &Opened, group: usize, leaf: usize, rows: usize) -> Result<Raw, String> {
        let text = |error: &dyn std::fmt::Display| error.to_string();
        let footer = self.metadata.metadata();
        let row_group = SerializedRowGroupReader::new(
            Arc::new(file.clone()),
            footer.row_group(group),
            footer.page_index_for_row_group(group),
            Arc::new(ReaderProperties::builder().build()),
        )
        .map_err(|error| text(&error))?;
        let column = row_group
            .get_column_reader(leaf)
            .map_err(|error| text(&error))?;
        let descriptor = self.metadata.parquet_schema().column(leaf);
        let max_def = descriptor.max_def_level();
        let integer = |value: i64| big_integer_cell(i128::from(value));
        let (values, bytes) = match column {
            ColumnReader::Int32ColumnReader(mut reader) => {
                let cell = |value: &i32| integer(i64::from(*value));
                (read_all(&mut reader, rows, max_def, cell)?, false)
            }
            ColumnReader::Int64ColumnReader(mut reader) => {
                let cell = |value: &i64| integer(*value);
                (read_all(&mut reader, rows, max_def, cell)?, false)
            }
            ColumnReader::ByteArrayColumnReader(mut reader) => {
                let cell = |value: &parquet::data_type::ByteArray| value.data().to_vec();
                (read_all(&mut reader, rows, max_def, cell)?, true)
            }
            ColumnReader::FixedLenByteArrayColumnReader(mut reader) => {
                let cell = |value: &parquet::data_type::FixedLenByteArray| value.data().to_vec();
                (read_all(&mut reader, rows, max_def, cell)?, true)
            }
            _ => {
                return Err(format!(
                    "a decimal stored as {}",
                    descriptor.physical_type()
                ))
            }
        };
        Ok(Raw { values, bytes })
    }

    /// The decoded values of row group `group` of the table column `column`, if the cache
    /// or a reader holds them.
    fn cached(&self, group: usize, column: usize) -> Option<ArrayRef> {
        let cell = &self.decoded[group * self.columns.len() + column];
        let cell = cell.lock().unwrap_or_else(PoisonError::into_inner);
        cell.as_ref().and_then(Weak::upgrade)
    }

    /// The values of row group `group` of the table column `column`, decoded once while
    /// they are held.
    fn group(
        &self,
        file: &Opened,
        group: usize,
        column: usize,
        source: &FileColumn,
    ) -> Result<ArrayRef, TableFailure> {
        let cell = &self.decoded[group * self.columns.len() + column];
        // held while decoding, so that two readers of one cell decode it once
        let mut cell = cell.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(values) = cell.as_ref().and_then(Weak::upgrade) {
            return Ok(values);
        }
        let values = self.decode(file, group, source, None)?;
        *cell = Some(Arc::downgrade(&values));
        Ok(values)
    }
}

/// The rows `ranges` of a row group, in order, as a selection of the Parquet reader.
fn selection(ranges: &[Range<usize>]) -> RowSelection {
    let mut selectors = Vec::with_capacity(2 * ranges.len());
    let mut next = 0;
    for range in ranges {
        if range.start > next {
            selectors.push(RowSelector::skip(range.start - next));
        }
        selectors.push(RowSelector::select(range.len()));
        next = range.end;
    }
    RowSelection::from(selectors)
}

/// The rows `ranges`, in order, of `values`.
fn pick(values: &ArrayRef, ranges: &[Range<usize>]) -> Result<ArrayRef, String> {
    if let [one] = ranges {
        return Ok(values.slice(one.start, one.len()));
    }
    let end = ranges.last().map_or(0, |range| range.end);
    let mut mask = BooleanBufferBuilder::new(end);
    for range in ranges {
        mask.append_n(range.start - mask.len(), false);
        mask.append_n(range.len(), true);
    }
    let mask = BooleanArray::new(mask.finish(), None);
    filter(&values.slice(0, end), &mask).map_err(|error| error.to_string())
}

/// `value`, an array of one element, repeated `rows` times.
fn repeated(value: &ArrayRef, rows: usize) -> Result<ArrayRef, String> {
    if value.is_null(0) {
        return Ok(new_null_array(value.data_type(), rows));
    }
    let repeated: ArrayRef = downcast_primitive_array!(
        value => repeated_primitive(value, rows),
        DataType::Utf8 => Arc::new(StringArray::new_repeated(value.as_string::<i32>().value(0), rows)),
        DataType::Boolean => {
            let bit = value.as_boolean().value(0);
            let bits = if bit { BooleanBuffer::new_set(rows) } else { BooleanBuffer::new_unset(rows) };
            Arc::new(BooleanArray::new(bits, None))
        }
        _ => {
            let first = UInt32Array::from_value(0, rows);
            take(value, &first, None).map_err(|error| error.to_string())?
        }
    );
    Ok(repeated)
}

/// The first value of `value` repeated `rows` times.
fn repeated_primitive<T: ArrowPrimitiveType>(value: &PrimitiveArray<T>, rows: usize) -> ArrayRef {
    let values = PrimitiveArray::<T>::from_value(value.value(0), rows);
    Arc::new(values.with_data_type(value.data_type().clone()))
}

/// A file opened once for the reads of one call, read at an offset without a position of
/// its own, so that the threads of the call can read it at once.
#[derive(Clone)]
struct Opened {
    file: Arc<File>,
    length: u64,
}

impl Opened {
    fn open(path: &Path) -> std::io::Result<Self> {
        let file = File::open(path)?;
        let length = file.metadata()?.len();
        Ok(Self {
            file: Arc::new(file),
            length,
        })
    }
}

/// Reads at `offset` of `file` into `buffer`, without moving a position.
fn read_at(file: &File, buffer: &mut [u8], offset: u64) -> std::io::Result<usize> {
    #[cfg(unix)]
    {
        std::os::unix::fs::FileExt::read_at(file, buffer, offset)
    }
    #[cfg(windows)]
    {
        std::os::windows::fs::FileExt::seek_read(file, buffer, offset)
    }
}

impl Length for Opened {
    fn len(&self) -> u64 {
        self.length
    }
}

impl ChunkReader for Opened {
    type T = BufReader<At>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(BufReader::new(At {
            file: self.file.clone(),
            offset: start,
        }))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let mut buffer = vec![0; length];
        let mut read = 0;
        while read < length {
            match read_at(&self.file, &mut buffer[read..], start + read as u64) {
                Ok(0) => {
                    return Err(ParquetError::EOF(format!(
                        "Expected to read {length} bytes, read only {read}"
                    )))
                }
                Ok(count) => read += count,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(buffer.into())
    }
}

/// A reader of an [`Opened`] file from an offset on.
struct At {
    file: Arc<File>,
    offset: u64,
}

impl Read for At {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let count = read_at(&self.file, buffer, self.offset)?;
        self.offset += count as u64;
        Ok(count)
    }
}

/// Every value of the `rows` rows of a column chunk that does not repeat: `None` where the
/// definition level says the value is left out.
fn read_all<T: ParquetDataType>(
    reader: &mut ColumnReaderImpl<T>,
    rows: usize,
    max_def: i16,
    bytes: impl Fn(&T::T) -> Vec<u8>,
) -> Result<Vec<Option<Vec<u8>>>, String> {
    let mut levels = Vec::new();
    let mut values = Vec::new();
    let mut read = 0;
    while read < rows {
        let levels = (max_def > 0).then_some(&mut levels);
        let (records, _, _) = reader
            .read_records(rows - read, levels, None, &mut values)
            .map_err(|error| error.to_string())?;
        if records == 0 {
            break;
        }
        read += records;
    }
    let mut values = values.iter().map(bytes);
    if max_def == 0 {
        return Ok(values.map(Some).collect());
    }
    let present = levels.iter().map(|level| *level == max_def);
    Ok(present
        .map(|present| present.then(|| values.next()).flatten())
        .collect())
}

/// The raw values of a column chunk, and whether the file holds them as bytes and not as
/// an integer.
struct Raw {
    values: Vec<Option<Vec<u8>>>,
    bytes: bool,
}

/// How the values of a decimal column of a file become cells.
struct Decimal {
    precision: i32,
    scale: i32,
    /// Whether the file holds the values in a fixed number of bytes.
    fixed: bool,
    /// Whether the column is a `BigInteger` column, which Java writes as a decimal of
    /// precision 1 and scale 0, and not a `BigDecimal` one.
    integer: bool,
}

impl Decimal {
    /// The cells of a `BigDecimal` or `BigInteger` column from the raw values of the file.
    ///
    /// Three accidents of Java are kept. Bytes of a fixed length that are all `0xff`,
    /// which is the unscaled integer -1, read as null. So do no bytes at all. And a
    /// `BigInteger` column stored as `INT32` or `INT64` cannot be read.
    ///
    /// Behavior: `io.deephaven.parquet.base.BigDecimalParquetBytesCodec#decode`,
    /// `io.deephaven.parquet.base.BigIntegerParquetBytesCodec#decode`,
    /// `io.deephaven.parquet.base.materializers.BigDecimalFromIntMaterializer`, and the
    /// decimal case of `ParquetColumnLocation.LogicalTypeVisitor#visit`
    fn cells(&self, raw: Raw) -> Result<ArrayRef, String> {
        let Decimal {
            precision, scale, ..
        } = *self;
        if !raw.bytes {
            if self.integer {
                let text = "The native type for a BigDecimal column is java.math.BigInteger";
                return Err(text.to_string());
            }
            let cells = raw.values.iter();
            let cells = cells.map(|value| value.as_deref().map(|v| big_decimal_cell(scale, v)));
            return Ok(Arc::new(BinaryArray::from_iter(cells)));
        }
        if !self.integer {
            // Behavior: `BigDecimalParquetBytesCodec#verifyPrecisionAndScale`
            let invalid = if precision <= 0 {
                Some(format!("precision (={precision}) should be > 0"))
            } else if scale < 0 {
                Some(format!("scale (={scale}) should be >= 0"))
            } else if scale > precision {
                Some(format!(
                    "scale (={scale}) is greater than precision (={precision})"
                ))
            } else {
                None
            };
            if let Some(invalid) = invalid {
                return Err(format!("Invalid scale and precision: {invalid}"));
            }
        }
        let mut cells = Vec::with_capacity(raw.values.len());
        for value in &raw.values {
            let value = value.as_deref().filter(|bytes| {
                !bytes.is_empty() && !(self.fixed && bytes.iter().all(|byte| *byte == 0xff))
            });
            let Some(bytes) = value else {
                cells.push(None);
                continue;
            };
            if self.integer {
                cells.push(Some(minimal(bytes).to_vec()));
                continue;
            }
            if big_decimal_precision(bytes) > precision as usize {
                return Err(format!(
                    "Unable to decode '{}' with decimal(precision={precision}, scale={scale})",
                    big_decimal_text(scale, bytes)
                ));
            }
            cells.push(Some(big_decimal_cell(scale, bytes)));
        }
        Ok(Arc::new(BinaryArray::from_iter(cells)))
    }
}

/// The one field of a struct, or of a struct in a struct: a value is null where it or a
/// struct around it is.
fn only_field(values: ArrayRef) -> Result<ArrayRef, String> {
    let mut values = values;
    while let Some(group) = values.as_struct_opt() {
        let [field] = group.columns() else {
            return Err(format!("a struct with {} fields", group.num_columns()));
        };
        let nulls = NullBuffer::union(group.nulls(), field.nulls());
        let data = field.to_data().into_builder().nulls(nulls).build();
        values = arrow::array::make_array(data.map_err(|error| error.to_string())?);
    }
    Ok(values)
}

/// The nanoseconds of the times of day `values`, whatever unit the file has them in.
///
/// Behavior: `io.deephaven.parquet.base.materializers.LocalTimeFromMillisMaterializer#convertValue`
/// and its two relatives, where `java.time.LocalTime#ofNanoOfDay` refuses a value outside
/// the day. Java multiplies before it checks, so that a count of microseconds too large
/// for a `long` of nanoseconds wraps around first; here it is refused like any other.
fn times_of_day(values: &ArrayRef) -> Result<ArrayRef, String> {
    let nanos: Vec<Option<i64>> = match values.data_type() {
        DataType::Time32(TimeUnit::Millisecond) => {
            let millis = values.as_primitive::<Time32MillisecondType>().iter();
            millis
                .map(|v| v.map(|v| i64::from(v) * 1_000_000))
                .collect()
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let micros = values.as_primitive::<Time64MicrosecondType>().iter();
            micros
                .map(|v| v.map(|v| v.checked_mul(1_000).unwrap_or(-1)))
                .collect()
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            let nanos = values.as_primitive::<Time64NanosecondType>();
            nanos.iter().collect()
        }
        other => return Err(format!("a time of day stored as {other}")),
    };
    const LAST: i64 = 86_399_999_999_999;
    if let Some(outside) = nanos.iter().flatten().find(|v| !(0..=LAST).contains(*v)) {
        return Err(format!(
            "Invalid value for NanoOfDay (valid values 0 - {LAST}): {outside}"
        ));
    }
    Ok(Arc::new(Time64NanosecondArray::from(nanos)))
}

/// A column of byte strings as a column of `byte[]`: each string a list of its bytes, and
/// the byte Java reserves for a null `byte` a null element, as in every list of bytes.
///
/// Behavior: `io.deephaven.util.codec.SimpleByteArrayCodec#decode`
fn byte_arrays(values: &ArrayRef) -> Result<ArrayRef, String> {
    let binary = match values.data_type() {
        DataType::Binary => values.clone(),
        DataType::FixedSizeBinary(_) => {
            cast_with_options(values, &DataType::Binary, &CHECKED).map_err(|e| e.to_string())?
        }
        other => return Err(format!("a byte[] stored as {other}")),
    };
    let binary = binary.as_binary::<i32>();
    let bytes = ScalarBuffer::<i8>::from(binary.values().clone());
    let bytes: ArrayRef = Arc::new(Int8Array::new(bytes, None));
    let bytes = sentinels_to_nulls(&bytes).map_err(|failure| failure.message)?;
    let field = Arc::new(Field::new("", DataType::Int8, true));
    let offsets = OffsetBuffer::new(binary.offsets().inner().clone());
    let list = ListArray::try_new(field, offsets, bytes, binary.nulls().cloned());
    Ok(Arc::new(list.map_err(|error| error.to_string())?))
}

/// A cast that fails where a value does not fit, where the default makes it null.
const CHECKED: CastOptions<'static> = CastOptions {
    safe: false,
    format_options: arrow::util::display::FormatOptions::new(),
};

/// `values`, as the Parquet reader decoded them, as an array of a column of type
/// `column_type`: unsigned and narrower integers widened, timestamps in nanoseconds, the
/// elements of a list under the element field every list column has here, and a value
/// equal to the Java null of its type as a null.
///
/// Behavior: the `ToPage` implementations of
/// `io.deephaven.parquet.table.pagestore.topage` that
/// `io.deephaven.parquet.table.location.ParquetColumnLocation#makeToPage` chooses, which
/// write each value into a Java array where the null of the type is a reserved value
fn to_column_type(
    values: ArrayRef,
    column_type: &ColumnType,
    unsigned_long: Option<UnsignedLongTarget>,
) -> Result<ArrayRef, String> {
    // The types Java holds as objects: nothing in a file stands for null but a value
    // that is left out, so no value becomes one here.
    match column_type {
        ColumnType::LocalDate => {
            return match values.data_type() {
                DataType::Date32 => Ok(values),
                other => Err(format!("a date stored as {other}")),
            };
        }
        ColumnType::LocalTime => return times_of_day(&values),
        ColumnType::LocalDateTime => {
            // Behavior: `LocalDateTimeFromMillisMaterializer#convertValue` and its two
            // relatives. A date and time too far from 1970 for a count of nanoseconds,
            // which Java holds, is an error here.
            let DataType::Timestamp(_, None) = values.data_type() else {
                return Err(format!(
                    "a local timestamp stored as {}",
                    values.data_type()
                ));
            };
            return cast_with_options(&values, &column_type.arrow_type(), &CHECKED)
                .map_err(|error| error.to_string());
        }
        ColumnType::BigInteger => {
            // Behavior: `BigIntegerFromUnsignedLongMaterializer#convertValue`
            let Some(unsigned) = values.as_primitive_opt::<UInt64Type>() else {
                return Err(format!("a BigInteger stored as {}", values.data_type()));
            };
            let cells = unsigned.iter().map(|v| v.map(big_integer_cell_unsigned));
            return Ok(Arc::new(BinaryArray::from_iter(cells)));
        }
        ColumnType::Array(element)
            if **element == ColumnType::Byte
                && !matches!(values.data_type(), DataType::List(_)) =>
        {
            return byte_arrays(&values);
        }
        _ => {}
    }
    if let Some(element) = column_type.list_element() {
        let Some(list) = values.as_list_opt::<i32>() else {
            return Err(format!("a list column stored as {}", values.data_type()));
        };
        let elements = to_column_type(list.values().clone(), element, unsigned_long)?;
        let field = Arc::new(Field::new("", element.arrow_type(), true));
        let list = ListArray::try_new(
            field,
            list.offsets().clone(),
            elements,
            list.nulls().cloned(),
        );
        return Ok(Arc::new(list.map_err(|error| error.to_string())?));
    }
    let target = column_type.arrow_type();
    let values = match (values.data_type(), unsigned_long) {
        (DataType::UInt64, Some(target)) => {
            let unsigned = values.as_primitive::<UInt64Type>();
            if target == UnsignedLongTarget::Long {
                // Behavior: `ToLongPage` for `UnsignedLongTarget#LONG`
                let too_large = |value: &Option<u64>| value.is_some_and(|v| v > i64::MAX as u64);
                if let Some(value) = unsigned.iter().find(too_large).flatten() {
                    return Err(format!("the unsigned value {value} does not fit a long"));
                }
            }
            let signed: Int64Array = unsigned.unary(|value| value as i64);
            Arc::new(signed) as ArrayRef
        }
        (stored, _) if *stored == target => values,
        (DataType::Timestamp(_, zone), _) => {
            // The unit is changed and the zone is not: every timestamp read as an
            // instant counts from the epoch in UTC, whatever its zone is called, and an
            // INT96 has none.
            let nanoseconds = DataType::Timestamp(TimeUnit::Nanosecond, zone.clone());
            let values = cast_with_options(&values, &nanoseconds, &CHECKED);
            let values = values.map_err(|error| error.to_string())?;
            let values = values.as_primitive::<TimestampNanosecondType>().clone();
            Arc::new(values.with_data_type(target))
        }
        _ => cast_with_options(&values, &target, &CHECKED).map_err(|error| error.to_string())?,
    };
    sentinels_to_nulls(&values).map_err(|failure| failure.message)
}

impl Drop for ParquetLocation {
    fn drop(&mut self) {
        cache::forget(self.id);
    }
}

/// How a row group gives the rows a read asks of it.
enum Source {
    /// Its decoded values, of which the rows are picked.
    Group(ArrayRef),
    /// The rows themselves, decoded alone.
    Rows(ArrayRef),
}

impl TableLocation for ParquetLocation {
    fn name(&self) -> &str {
        &self.name
    }

    fn size(&self) -> u64 {
        self.group_rows[self.group_rows.len() - 1]
    }

    fn read(&self, column: usize, rows: Range<u64>) -> Result<ArrayRef, TableFailure> {
        let size = (rows.end - rows.start) as usize;
        if size == 0 {
            return Ok(new_null_array(&self.types[column].arrow_type(), 0));
        }
        let mut pieces = Vec::new();
        let rows = RowSet::from_range(rows.start as RowKey, rows.end as RowKey - 1);
        self.read_rows(column, &rows, &mut pieces)?;
        match pieces.as_slice() {
            [one] => Ok(one.clone()),
            many => {
                let arrays: Vec<&dyn Array> = many.iter().map(|piece| piece.as_ref()).collect();
                concat(&arrays).map_err(|error| failure(format!("{}: {error}", self.name)))
            }
        }
    }

    /// Decodes each row group the rows lie in once, the groups that are not decoded yet on
    /// several threads, and answers a piece for each group: a slice of its values, the
    /// rows picked from them, or for a few rows of a group that is not decoded, those rows
    /// decoded alone.
    fn read_rows(
        &self,
        column: usize,
        rows: &RowSet,
        pieces: &mut Vec<ArrayRef>,
    ) -> Result<(), TableFailure> {
        let size = rows.size() as usize;
        if let Some(value) = &self.constants[column] {
            let values = repeated(value, size);
            pieces.push(values.map_err(|error| failure(format!("{}: {error}", self.name)))?);
            return Ok(());
        }
        let Some(source) = &self.columns[column] else {
            pieces.push(new_null_array(&self.types[column].arrow_type(), size));
            return Ok(());
        };
        // the rows of each row group they lie in, counted from the group's first row
        let mut wanted: Vec<(usize, Vec<Range<usize>>)> = Vec::new();
        let mut group = 0;
        for range in rows.ranges() {
            let (mut from, to) = (range.first() as u64, range.last() as u64 + 1);
            while from < to {
                while self.group_rows[group + 1] <= from {
                    group += 1;
                }
                let start = self.group_rows[group];
                let end = self.group_rows[group + 1].min(to);
                let piece = (from - start) as usize..(end - start) as usize;
                match wanted.last_mut() {
                    Some((last, ranges)) if *last == group => ranges.push(piece),
                    _ => wanted.push((group, vec![piece])),
                }
                from = end;
            }
        }
        let held: Vec<Option<ArrayRef>> = wanted
            .iter()
            .map(|(group, _)| self.cached(*group, column))
            .collect();
        let missing: Vec<usize> = (0..wanted.len()).filter(|i| held[*i].is_none()).collect();
        let mut decoded: Vec<Result<Source, TableFailure>> = Vec::new();
        if !missing.is_empty() {
            let file = Opened::open(&self.path)
                .map_err(|error| failure(format!("{}: {error}", self.name)))?;
            let alone = self.reads_rows_alone(source);
            decoded = map_pieces(missing.len(), |piece| {
                let (group, ranges) = &wanted[missing[piece]];
                let group_size = self.group_rows[group + 1] - self.group_rows[*group];
                let count: usize = ranges.iter().map(Range::len).sum();
                if alone && count as u64 * PARTIAL_READ <= group_size {
                    let values = self.decode(&file, *group, source, Some(ranges))?;
                    Ok(Source::Rows(values))
                } else {
                    Ok(Source::Group(self.group(&file, *group, column, source)?))
                }
            });
        }
        let mut decoded = decoded.into_iter();
        for ((group, ranges), held) in wanted.iter().zip(held) {
            let source = match held {
                Some(values) => Source::Group(values),
                None => decoded.next().expect("a piece for each missing group")?,
            };
            match source {
                Source::Rows(values) => pieces.push(values),
                Source::Group(values) => {
                    // in the order of the rows, whichever thread decoded them
                    cache::keep((self.id, group * self.columns.len() + column), &values);
                    let picked = pick(&values, ranges);
                    pieces
                        .push(picked.map_err(|error| failure(format!("{}: {error}", self.name)))?);
                }
            }
        }
        Ok(())
    }
}
