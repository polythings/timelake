//! A table's columns as the reader finds them in its files: by field id, as Iceberg does. Another
//! program can rename columns, swap their names, or give a new column the name of a dropped one. In
//! the files from before, a name then means another column than in the table.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, new_null_array};
use arrow_cast::{CastOptions, cast, cast_with_options};
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
use parquet::file::metadata::ParquetMetaData;
use timelake_format::columns::{Fitted, NAME_MAPPING, TableColumns};
use timelake_format::metadata::{Metadata, TimelakeMetadata};
use timelake_format::nested::{fit_column, lacks_required};
use timelake_format::rows::rewritable;

use crate::error::{Error, Result};
use crate::output::wider;

/// The columns of a table, to find in a file and to give its rows.
#[derive(Debug, Clone)]
pub struct FileColumns {
    /// The columns whose type has an Arrow form.
    schema: SchemaRef,
    columns: TableColumns,
}

impl FileColumns {
    pub(crate) fn new(metadata: &Metadata) -> Result<Self> {
        let schema = metadata.readable_schema()?;
        let properties = metadata.properties();
        let name_mapping = properties.get(NAME_MAPPING).map(String::as_str);
        let columns = TableColumns::new(&schema, &metadata.column_history()?, name_mapping);
        Ok(Self { schema, columns })
    }

    pub(crate) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// `footer` with the names that the table's columns have now, and the columns whose values in the file can't be told.
    pub(crate) fn fit(&self, footer: ParquetMetaData) -> Result<(ParquetMetaData, Vec<String>)> {
        let Fitted { footer: renamed, unclear, .. } = self.columns.fit(&footer)?;
        Ok((renamed.unwrap_or(footer), unclear))
    }
}

/// `batch`, read from a file, with exactly the columns `fields` of its table, in their order. One
/// that the file lacks is null. So every file gives the same types, unless one has a type that the
/// table's isn't a wider form of. An error if a struct lacks a field that is required.
pub(crate) fn with_fields(batch: &RecordBatch, fields: &[FieldRef]) -> Result<RecordBatch> {
    let column = |field: &FieldRef| match batch.column_by_name(field.name()) {
        Some(column) => promoted(column, field),
        None => Ok(new_null_array(field.data_type(), batch.num_rows())),
    };
    let columns = fields.iter().map(column).collect::<Result<Vec<_>>>()?;
    let fields = fields.iter().zip(&columns).map(|(f, c)| Field::new(f.name(), c.data_type().clone(), true));
    let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(schema, columns, &options)?)
}

/// A file's `column` in the type of the table's `field`, if that holds the same values, else as it is. Times always get
/// the table's unit, as in the engine: the digits that it can't hold are cut off, and a time out of its range is an
/// error.
fn promoted(column: &ArrayRef, field: &Field) -> Result<ArrayRef> {
    use DataType::{Binary, BinaryView, Dictionary, LargeBinary, LargeUtf8, Timestamp, Utf8, Utf8View};
    let (from, to) = (column.data_type(), field.data_type());
    let same_values = match (from, to) {
        _ if from == to => return Ok(column.clone()),
        // Writers name UTC differently.
        (Timestamp(_, one), Timestamp(_, other)) if one.is_some() == other.is_some() => {
            let strict = CastOptions { safe: false, ..CastOptions::default() };
            return cast_with_options(column, to, &strict)
                .map_err(|e| Error::invalid(format!("column {:?} as {to}: {e}", field.name())));
        }
        (LargeUtf8 | Utf8View | Dictionary(_, _), Utf8) => rewritable(from, to),
        (Binary | BinaryView, LargeBinary) => true,
        _ if from.is_nested() => {
            return match fit_column(column, field) {
                Err(e) if lacks_required(from, to) => Err(e.into()),
                fitted => Ok(fitted.unwrap_or_else(|_| column.clone())),
            };
        }
        _ => wider(from, to).as_ref() == Some(to),
    };
    Ok(if same_values { cast(column, to)? } else { column.clone() })
}
