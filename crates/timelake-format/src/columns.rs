//! A data file's columns under the names its table has now. Iceberg knows a column by its field
//! id, so in a file from before another program renamed, dropped, or swapped columns, a name can
//! mean another column than in the table. [`TableColumns::fit`] gives the file's footer the names
//! of today: whatever reads the file by name then reads the right columns.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::{DataType, Field, FieldRef, Fields, Schema};
use bytes::Bytes;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::{
    ARROW_SCHEMA_META_KEY, PARQUET_FIELD_ID_META_KEY, ProjectionMask, encode_arrow_schema, parquet_to_arrow_schema,
};
use parquet::errors::ParquetError;
use parquet::file::metadata::{
    ColumnChunkMetaData, FileMetaData, KeyValue, PageIndexPolicy, ParquetMetaData, ParquetMetaDataBuilder,
    ParquetMetaDataReader, ParquetMetaDataWriter,
};
use parquet::schema::types::{SchemaDescriptor, Type, TypePtr};
use serde_json::Value;

use crate::keys::ColumnHistory;
use crate::rows::rewritable;

/// Iceberg's table property with the names that files without field ids use.
pub const NAME_MAPPING: &str = "schema.name-mapping.default";

/// A table's columns, and what their names meant before.
#[derive(Clone, Debug)]
pub struct TableColumns {
    fields: FieldIndex,
    /// What a name can mean where a file has no field id: the field ids of columns, or no column.
    names: HashMap<String, Vec<Option<i32>>>,
    /// Whether a name that isn't in `names` is no column of the table. If not, it can be any of them.
    names_known: bool,
    /// Whether every file has the table's columns under their names: it has had one schema only.
    unchanged: bool,
    /// The columns that rows have a value in even if their file lacks the column.
    never_null: Vec<Option<i32>>,
}

/// The fields of a table or of a struct, to look up once per column of a file.
#[derive(Clone, Debug)]
struct FieldIndex {
    fields: Fields,
    by_id: HashMap<i32, usize>,
    by_name: HashMap<String, usize>,
}

impl FieldIndex {
    fn new(fields: &Fields) -> Self {
        let by_id = fields.iter().enumerate().filter_map(|(i, f)| Some((field_id(f)?, i))).collect();
        let by_name = fields.iter().enumerate().map(|(i, f)| (f.name().clone(), i)).collect();
        Self { fields: fields.clone(), by_id, by_name }
    }

    /// The table's field that a file's column with `id` is.
    fn find(&self, id: Option<i32>) -> Option<&FieldRef> {
        self.fields.get(*self.by_id.get(&id?)?)
    }

    /// Whether every node (its field id beside it in `ids`) has the name of its field, and none has
    /// the name of a field it isn't. Looks inside structs `if nested`.
    fn names_are_current(&self, nodes: &[TypePtr], ids: &[Option<i32>], nested: bool) -> bool {
        nodes.iter().zip(ids).all(|(node, id)| match self.find(*id) {
            Some(f) => f.name() == node.name() && (!nested || nested_names_are_current(node, f.data_type())),
            None => !self.by_name.contains_key(node.name()),
        })
    }

    /// `name` for a column that none of the fields is: changed if one of them has it.
    fn unused_name(&self, name: &str) -> String {
        let mut name = name.to_string();
        while self.by_name.contains_key(&name) {
            name.push_str(" (dropped)");
        }
        name
    }
}

/// What [`TableColumns::fit`] finds out about a file.
#[derive(Clone, Debug)]
pub struct Fitted {
    /// The footer with the names the table has now; `None` if it has them already.
    pub footer: Option<ParquetMetaData>,
    /// Whether the file's columns are certainly the table's columns of the same names. If not, a
    /// rewrite could put values into the wrong columns for good.
    pub certain: bool,
    /// The table's columns, by their names of today, whose values in this file can't be told: the
    /// file may have them, under a name that has meant several columns. In the footer, the file's
    /// column has a name that none of the table's has.
    pub unclear: Vec<String>,
}

/// The error for a query that needs `column` from `file`, where it is [unclear](Fitted::unclear).
pub fn unclear_column(file: &str, column: &str) -> String {
    format!(
        "{file} doesn't tell which of its columns is {column:?}: it lacks Iceberg field ids, and a name in it has \
         meant other columns of the table, or an earlier schema is gone from the table's metadata, or the table property \
         {NAME_MAPPING} (Iceberg's name mapping) gives the fields inside the column other names than the table does. If \
         the file has no field ids at all, that property can say which columns its names are, except for the fields \
         inside a column (issue #349). Otherwise, or if it is the reason itself, replace the file"
    )
}

/// What a column of a file can be to the table.
enum Meaning {
    /// The column with this field id, or none of the table's.
    One(Option<i32>),
    /// One of these, or none of the table's.
    Of(Vec<i32>),
    /// Any of the table's columns.
    Any,
}

/// Which columns of the table a file's columns are.
struct Matched {
    /// For each column of the file: its field id, if it is known to be a column of the table.
    ids: Vec<Option<i32>>,
    /// The columns of the table that the file's other columns may be.
    unclear: HashSet<i32>,
    /// Whether it's known of every column of the file which one it is.
    certain: bool,
}

impl Matched {
    /// Takes back that the file's column `i` is the one with `id`.
    fn retract(&mut self, i: usize, id: i32) {
        self.ids[i] = None;
        self.unclear.insert(id);
        self.certain = false;
    }
}

impl TableColumns {
    /// The columns of `schema`, whose fields have their Iceberg field ids ([`crate::metadata::FIELD_ID_KEY`]),
    /// in a table with `history` and, for files without field ids, `name_mapping` (the property
    /// [`NAME_MAPPING`]).
    pub fn new(schema: &Schema, history: &ColumnHistory, name_mapping: Option<&str>) -> Self {
        let past = history.schemas.iter().flat_map(|s| &s.columns).map(|c| (c.name.clone(), Some(c.id)));
        let mapping = name_mapping.map_or(Some(Mapping::default()), |json| Mapping::parse(json, schema.fields()));
        let names_known = mapping.is_some() && history.is_complete();
        let mapping = mapping.unwrap_or_default();
        let mut names = if names_known { meanings(past) } else { HashMap::new() };
        // Iceberg lets the mapping decide, also where a name has had several meanings.
        names.extend(meanings(mapping.names));
        for name in mapping.others_inside {
            names.entry(name).or_default().push(None); // A second meaning, so the column is unclear.
        }
        let columns = history.schemas.iter().flat_map(|s| &s.columns);
        let defaults: HashSet<i32> = columns.filter(|c| c.has_default).map(|c| c.id).collect();
        let never_null = |f: &&FieldRef| !f.is_nullable() || field_id(f).is_some_and(|id| defaults.contains(&id));
        Self {
            fields: FieldIndex::new(schema.fields()),
            names,
            names_known,
            unchanged: names_known && history.schemas.len() == 1,
            never_null: schema.fields().iter().filter(never_null).map(|f| field_id(f)).collect(),
        }
    }

    /// The columns of the file with `footer` under the names the table has now:
    /// - A column is the table's column with its field id, also inside a struct. In a file that has
    ///   no field ids at all, it is the column that has had its name, if there was only one. In one
    ///   where others have ids, it counts as none of the table's for Iceberg, and as the one with its
    ///   name for whoever reads by name: that isn't certain.
    /// - A column that isn't in the table keeps its name unless one of the table's has it; then it
    ///   gets a name that no column has. It stays in the footer, where columns go by position.
    ///
    /// A footer fitted before can be fitted again after the next change.
    pub fn fit(&self, footer: &ParquetMetaData) -> Result<Fitted, ParquetError> {
        let file = footer.file_metadata();
        let nodes = file.schema().get_fields();
        let by_id = nodes.iter().any(|n| has_ids(n));
        let mut matched = self.matched(nodes, by_id);
        let footer = if self.fields.names_are_current(nodes, &matched.ids, by_id) {
            None
        } else {
            let arrow = parquet_to_arrow_schema(file.schema_descr(), file.key_value_metadata())?;
            if by_id {
                self.match_inside(nodes, arrow.fields(), &mut matched)?;
            }
            let Some((nodes, fields)) = renamed(nodes, arrow.fields(), &matched.ids, &self.fields, by_id)? else {
                let unclear = self.fields.by_name.keys().cloned().collect();
                return Ok(Fitted { footer: None, certain: false, unclear });
            };
            let root = Type::group_type_builder(file.schema().name()).with_fields(nodes).build()?;
            Some(with_schema(footer, root, &Schema::new(fields))?)
        };
        let certain = matched.certain && self.never_null.iter().all(|id| matched.ids.contains(id));
        let is_unclear = |f: &&FieldRef| field_id(f).is_some_and(|id| matched.unclear.contains(&id));
        let unclear = self.fields.fields.iter().filter(is_unclear).map(|f| f.name().clone()).collect();
        Ok(Fitted { footer, certain, unclear })
    }

    /// Whether the table has had the same columns since it was created, so that every file has them.
    pub fn never_changed(&self) -> bool {
        self.unchanged
    }

    /// How to read the file with `footer` to write its rows again with the table's columns: under
    /// the names of today, without the columns that the table doesn't have. `None` for a file that
    /// has to stay as it is, because a value might get into the wrong column or be lost.
    pub fn for_rewrite(
        &self,
        footer: &Arc<ParquetMetaData>,
    ) -> Result<Option<(ArrowReaderMetadata, ProjectionMask)>, ParquetError> {
        let fitted = self.fit(footer)?;
        if !fitted.certain {
            return Ok(None);
        }
        let footer = fitted.footer.map_or_else(|| Arc::clone(footer), Arc::new);
        let metadata = ArrowReaderMetadata::try_new(footer, ArrowReaderOptions::new())?;
        let mut roots = vec![];
        for (i, column) in metadata.schema().fields().iter().enumerate() {
            match self.fields.by_name.get(column.name()).map(|&i| &self.fields.fields[i]) {
                Some(field) if rewritable(column.data_type(), field.data_type()) => roots.push(i),
                Some(_) => return Ok(None),
                None => {}
            }
        }
        let mask = ProjectionMask::roots(metadata.parquet_schema(), roots);
        Ok(Some((metadata, mask)))
    }

    /// Which columns of the table a file's top-level columns are.
    fn matched(&self, nodes: &[TypePtr], by_id: bool) -> Matched {
        let meanings: Vec<Meaning> = nodes.iter().map(|n| self.meaning(n, by_id)).collect();
        let mut found: HashMap<i32, usize> = HashMap::new();
        for meaning in &meanings {
            if let Meaning::One(Some(id)) = meaning {
                *found.entry(*id).or_default() += 1;
            }
        }
        let settled = |id: &i32| found.get(id) == Some(&1);
        let mut matched = Matched { ids: vec![], unclear: HashSet::new(), certain: true };
        for meaning in meanings {
            let maybe = match meaning {
                Meaning::One(id) if id.is_none_or(|id| settled(&id)) => {
                    matched.ids.push(id);
                    continue;
                }
                Meaning::One(id) => id.into_iter().collect(),
                Meaning::Of(ids) => ids,
                Meaning::Any => self.fields.by_id.keys().copied().collect(),
            };
            matched.ids.push(None);
            matched.unclear.extend(maybe.into_iter().filter(|id| !settled(id)));
            matched.certain = false;
        }
        matched
    }

    fn meaning(&self, node: &Type, by_id: bool) -> Meaning {
        match (node_id(node), self.names.get(node.name()).map(Vec::as_slice)) {
            (Some(id), _) if by_id => Meaning::One(Some(id)),
            // What the fields inside a column were called before isn't known.
            (_, Some(&[id])) if !by_id && (node.is_primitive() || self.unchanged) => Meaning::One(id),
            (_, Some(ids)) => Meaning::Of(ids.iter().flatten().copied().collect()),
            (_, None) if !self.names_known => Meaning::Any,
            (_, None) if by_id => Meaning::One(None),
            (_, None) => Meaning::Of(vec![]),
        }
    }

    /// Takes back the columns whose fields inside can't be matched with the table's.
    fn match_inside(&self, nodes: &[TypePtr], arrow: &Fields, matched: &mut Matched) -> Result<(), ParquetError> {
        for (i, (node, column)) in nodes.iter().zip(arrow).enumerate() {
            let id = matched.ids[i];
            if let (Some(id), Some(field)) = (id, self.fields.find(id))
                && renamed_type(node, column.data_type(), field.data_type())?.is_none()
            {
                matched.retract(i, id);
            }
        }
        Ok(())
    }
}

/// The field ids that each name comes with, `None` among them if it also comes without one.
fn meanings(names: impl IntoIterator<Item = (String, Option<i32>)>) -> HashMap<String, Vec<Option<i32>>> {
    let mut meanings: HashMap<String, Vec<Option<i32>>> = HashMap::new();
    for (name, id) in names {
        let ids = meanings.entry(name).or_default();
        if !ids.contains(&id) {
            ids.push(id);
        }
    }
    meanings
}

/// What a table's name mapping says about its columns.
#[derive(Default)]
struct Mapping {
    /// The names, with their field ids.
    names: Vec<(String, Option<i32>)>,
    /// The names of columns with fields inside that the mapping calls something else than the table.
    others_inside: HashSet<String>,
}

impl Mapping {
    /// `None` if it can't be read.
    fn parse(json: &str, columns: &Fields) -> Option<Self> {
        let mapping: Value = serde_json::from_str(json).ok()?;
        let mut out = Self::default();
        for column in mapping.as_array()? {
            // Without a field id, the names belong to no column.
            let id = column.get("field-id").map(|id| i32::try_from(id.as_i64()?).ok());
            let id = id.map_or(Some(None), |id| id.map(Some))?;
            let ours = columns.iter().find(|f| id.is_some() && field_id(f) == id);
            let same_inside = ours.is_none_or(|f| same_names_inside(column, f.data_type()));
            for name in column.get("names")?.as_array()? {
                let name = name.as_str()?.to_string();
                if !same_inside {
                    out.others_inside.insert(name.clone());
                }
                out.names.push((name, id));
            }
        }
        Some(out)
    }
}

/// Whether `entry`, a name mapping's entry for a column with `data_type`, says nothing about the
/// fields inside, or gives each the name that it has in the table, at every depth.
fn same_names_inside(entry: &Value, data_type: &DataType) -> bool {
    let entries = match entry.get("fields") {
        None | Some(Value::Null) => return true,
        Some(Value::Array(entries)) => entries,
        Some(_) => return false,
    };
    let names = |entry: &Value, name: &str| {
        entry.get("names").and_then(Value::as_array).is_some_and(|names| names.iter().any(|n| n == name))
    };
    let same = |field: &FieldRef| {
        let mut named = entries.iter().filter(|e| names(e, field.name()));
        let (Some(entry), None) = (named.next(), named.next()) else { return false };
        let id = entry.get("field-id").and_then(Value::as_i64);
        id.is_some() && id == field_id(field).map(i64::from) && same_names_inside(entry, field.data_type())
    };
    entries.is_empty() || fields_inside(data_type).iter().all(same)
}

/// The fields of a struct, the element of a list, or the key and value of a map.
fn fields_inside(data_type: &DataType) -> &[FieldRef] {
    match data_type {
        DataType::Struct(fields) => fields,
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => std::slice::from_ref(f),
        DataType::Map(entries, _) => fields_inside(entries.data_type()),
        _ => &[],
    }
}

fn field_id(field: &Field) -> Option<i32> {
    field.metadata().get(PARQUET_FIELD_ID_META_KEY)?.parse().ok()
}

fn node_id(node: &Type) -> Option<i32> {
    let info = node.get_basic_info();
    info.has_id().then(|| info.id())
}

fn has_ids(node: &Type) -> bool {
    node_id(node).is_some() || (node.is_group() && node.get_fields().iter().any(|n| has_ids(n)))
}

fn nested_names_are_current(node: &Type, table: &DataType) -> bool {
    match table {
        DataType::Struct(fields) if node.is_group() => {
            let ids: Vec<_> = node.get_fields().iter().map(|n| node_id(n)).collect();
            !ids.contains(&None) && FieldIndex::new(fields).names_are_current(node.get_fields(), &ids, true)
        }
        DataType::List(f) | DataType::LargeList(f) | DataType::Map(f, _) if holds_struct(f.data_type()) => {
            let (inner, types) = (inside(node), entry_types(table));
            inner.len() == types.len() && inner.iter().zip(types).all(|(n, t)| nested_names_are_current(n, t))
        }
        table => !holds_struct(table),
    }
}

/// Whether there is a struct in `data_type` whose fields have names of the table.
fn holds_struct(data_type: &DataType) -> bool {
    match data_type {
        DataType::Struct(_) => true,
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => holds_struct(f.data_type()),
        DataType::Map(_, _) => entry_types(data_type).into_iter().any(holds_struct),
        _ => false,
    }
}

/// The types in a list (its elements) or a map (its keys and values).
fn entry_types(data_type: &DataType) -> Vec<&DataType> {
    match data_type {
        DataType::Struct(_) => vec![],
        _ => fields_inside(data_type).iter().map(|f| f.data_type()).collect(),
    }
}

/// The element of a list, or the key and value of a map, below the repeated group in between
/// (the three levels that Parquet's specification asks for).
fn inside(node: &Type) -> &[TypePtr] {
    match node.is_group().then(|| node.get_fields()) {
        Some([repeated]) if repeated.is_group() => repeated.get_fields(),
        _ => &[],
    }
}

/// Columns of a file, as Parquet and as Arrow types.
type Columns = (Vec<TypePtr>, Vec<FieldRef>);

/// `nodes` and `arrow`, the same columns of a file in both type systems, under the names of
/// `fields`; `None` if the file has them in a form that can't be matched.
fn renamed(
    nodes: &[TypePtr],
    arrow: &Fields,
    ids: &[Option<i32>],
    fields: &FieldIndex,
    nested: bool,
) -> Result<Option<Columns>, ParquetError> {
    if nodes.len() != arrow.len() {
        return Ok(None);
    }
    let (mut new_nodes, mut new_fields) = (vec![], vec![]);
    for ((node, column), id) in nodes.iter().zip(arrow).zip(ids) {
        let (name, inner) = match fields.find(*id) {
            Some(field) if nested => {
                let Some(inner) = renamed_type(node, column.data_type(), field.data_type())? else { return Ok(None) };
                (field.name().clone(), inner)
            }
            Some(field) => (field.name().clone(), (Arc::clone(node), column.data_type().clone())),
            None => (fields.unused_name(node.name()), (Arc::clone(node), column.data_type().clone())),
        };
        new_nodes.push(Arc::new(with_name(&inner.0, &name, *id)?));
        new_fields.push(Arc::new(column.as_ref().clone().with_name(name).with_data_type(inner.1)));
    }
    Ok(Some((new_nodes, new_fields)))
}

/// A column's type, in both type systems, with the names inside it from `table`.
fn renamed_type(
    node: &TypePtr,
    arrow: &DataType,
    table: &DataType,
) -> Result<Option<(TypePtr, DataType)>, ParquetError> {
    if !holds_struct(table) {
        return Ok(Some((Arc::clone(node), arrow.clone())));
    }
    if let (DataType::Struct(arrow), DataType::Struct(table), true) = (arrow, table, node.is_group()) {
        let (inner, table) = (node.get_fields(), FieldIndex::new(table));
        let ids: Vec<_> = inner.iter().map(|n| node_id(n)).collect();
        // A field without an id can be any of the table's.
        if ids.contains(&None) {
            return Ok(None);
        }
        let Some((nodes, fields)) = renamed(inner, arrow, &ids, &table, true)? else { return Ok(None) };
        return Ok(Some((Arc::new(with_fields(node, nodes)?), DataType::Struct(fields.into()))));
    }
    let (inner, from, to) = (inside(node), entry_types(arrow), entry_types(table));
    if inner.is_empty() || inner.len() != from.len() || from.len() != to.len() {
        return Ok(None);
    }
    let (mut nodes, mut types) = (vec![], vec![]);
    for ((node, from), to) in inner.iter().zip(from).zip(to) {
        let Some((node, data_type)) = renamed_type(node, from, to)? else { return Ok(None) };
        nodes.push(node);
        types.push(data_type);
    }
    let repeated = Arc::new(with_fields(&node.get_fields()[0], nodes)?);
    Ok(with_entry_types(arrow, types).zip(Some(Arc::new(with_fields(node, vec![repeated])?))).map(|(t, n)| (n, t)))
}

/// A list or map type with other `types` in it.
fn with_entry_types(data_type: &DataType, types: Vec<DataType>) -> Option<DataType> {
    let with = |f: &FieldRef, t: DataType| Arc::new(f.as_ref().clone().with_data_type(t));
    let mut types = types.into_iter();
    Some(match data_type {
        DataType::List(f) => DataType::List(with(f, types.next()?)),
        DataType::LargeList(f) => DataType::LargeList(with(f, types.next()?)),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(with(f, types.next()?), *n),
        DataType::Map(entries, sorted) => {
            let DataType::Struct(fields) = entries.data_type() else { return None };
            let fields: Fields = fields.iter().zip(types).map(|(f, t)| with(f, t)).collect();
            DataType::Map(with(entries, DataType::Struct(fields)), *sorted)
        }
        _ => return None,
    })
}

/// `node` under another name, with `id` if it is known.
fn with_name(node: &Type, name: &str, id: Option<i32>) -> Result<Type, ParquetError> {
    let info = node.get_basic_info();
    match node {
        Type::PrimitiveType { physical_type, type_length, scale, precision, .. } => {
            Type::primitive_type_builder(name, *physical_type)
                .with_repetition(info.repetition())
                .with_converted_type(info.converted_type())
                .with_logical_type(info.logical_type_ref().cloned())
                .with_length(*type_length)
                .with_scale(*scale)
                .with_precision(*precision)
                .with_id(id)
                .build()
        }
        Type::GroupType { fields, .. } => group(node, name, id, fields.clone()),
    }
}

/// The group `node` with other fields.
fn with_fields(node: &Type, fields: Vec<TypePtr>) -> Result<Type, ParquetError> {
    group(node, node.name(), node_id(node), fields)
}

fn group(node: &Type, name: &str, id: Option<i32>, fields: Vec<TypePtr>) -> Result<Type, ParquetError> {
    let info = node.get_basic_info();
    Type::group_type_builder(name)
        .with_repetition(info.repetition())
        .with_converted_type(info.converted_type())
        .with_logical_type(info.logical_type_ref().cloned())
        .with_fields(fields)
        .with_id(id)
        .build()
}

/// `footer` with other names for its columns: `root` for Parquet and, if the file has an Arrow
/// schema as well, `arrow` for that. A reader refuses a file in which the two disagree.
fn with_schema(footer: &ParquetMetaData, root: Type, arrow: &Schema) -> Result<ParquetMetaData, ParquetError> {
    let file = footer.file_metadata();
    let entry = |kv: &KeyValue| match kv.key.as_str() {
        ARROW_SCHEMA_META_KEY => KeyValue::new(kv.key.clone(), encode_arrow_schema(arrow)),
        _ => kv.clone(),
    };
    let file = FileMetaData::new(
        file.version(),
        file.num_rows(),
        file.created_by().map(str::to_string),
        file.key_value_metadata().map(|kv| kv.iter().map(entry).collect()),
        Arc::new(SchemaDescriptor::new(Arc::new(root))),
        file.column_orders().cloned(),
    );
    // A column chunk has its name from the schema it was read with, and nothing else sets it. So
    // the row groups are written with the new schema and read back: columns go by position there.
    // Not with [`crate::footer::encode`], which forgets where the file's page indexes are if the
    // footer doesn't hold them.
    let bare = ParquetMetaDataBuilder::new(file.clone()).set_row_groups(footer.row_groups().to_vec()).build();
    let mut written = vec![];
    ParquetMetaDataWriter::new(&mut written, &bare).finish()?;
    let read = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Skip)
        .parse_and_finish(&Bytes::from(written))?;
    let groups = read.row_groups().iter().zip(footer.row_groups()).map(|(group, before)| {
        let columns = group.columns().iter().zip(before.columns()).map(|(c, b)| with_page_encodings(c, b));
        group.clone().into_builder().set_column_metadata(columns.collect::<Result<_, _>>()?).build()
    });
    Ok(ParquetMetaDataBuilder::new(file)
        .set_row_groups(groups.collect::<Result<_, _>>()?)
        .set_column_index(footer.column_index().cloned())
        .set_offset_index(footer.offset_index().cloned())
        .build())
}

/// `column` with the page encodings of `before`, the same column: the short form that readers keep
/// them in isn't written.
fn with_page_encodings(
    column: &ColumnChunkMetaData,
    before: &ColumnChunkMetaData,
) -> Result<ColumnChunkMetaData, ParquetError> {
    let builder = column.clone().into_builder();
    match (before.page_encoding_stats(), before.page_encoding_stats_mask()) {
        (Some(stats), _) => builder.set_page_encoding_stats(stats.clone()),
        (None, Some(mask)) => builder.set_page_encoding_stats_mask(*mask),
        (None, None) => builder,
    }
    .build()
}

#[cfg(test)]
mod tests {
    use arrow_array::builder::{Int32Builder, ListBuilder, StructBuilder};
    use arrow_array::types::Int32Type;
    use arrow_array::{
        Array, ArrayRef, Float64Array, Int32Array, ListArray, MapArray, RecordBatch, StringArray, StructArray,
    };
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::file::properties::{EnabledStatistics, WriterProperties};
    use serde_json::json;

    use super::*;
    use crate::keys::{PastColumn, PastSchema};

    /// A nullable field with an Iceberg field id, or none for 0.
    fn field(id: i32, name: &str, data_type: DataType) -> Field {
        let id = (id != 0).then(|| (PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string()));
        Field::new(name, data_type, true).with_metadata(id.into_iter().collect())
    }

    /// A table column of numbers.
    fn number(id: i32, name: &str) -> Field {
        field(id, name, DataType::Int32)
    }

    fn numbers(values: [i32; 2]) -> ArrayRef {
        Arc::new(Int32Array::from(values.to_vec()))
    }

    /// A file with these columns, and its footer.
    fn file(columns: Vec<(Field, ArrayRef)>) -> (Bytes, ParquetMetaData) {
        let (fields, arrays): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
        let properties = WriterProperties::builder().set_statistics_enabled(EnabledStatistics::Page).build();
        let mut writer = ArrowWriter::try_new(vec![], batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        let bytes = Bytes::from(writer.into_inner().unwrap());
        let footer = ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Required);
        (bytes.clone(), footer.parse_and_finish(&bytes).unwrap())
    }

    /// Columns `a` to `c` with ids 1 to 3 and values of their own.
    fn abc() -> (Bytes, ParquetMetaData) {
        let columns = [(1, "a", [10, 11]), (2, "b", [20, 21]), (3, "c", [30, 31])];
        file(columns.map(|(id, name, values)| (number(id, name), numbers(values))).to_vec())
    }

    /// Schemas with these columns, one after the other.
    fn history(schemas: &[&[(i32, &str)]]) -> ColumnHistory {
        let column = |&(id, name): &(i32, &str)| PastColumn {
            id,
            name: name.into(),
            required: false,
            has_default: false,
            inside: vec![],
        };
        let schemas = schemas.iter().zip(0..);
        let schemas: Vec<_> =
            schemas.map(|(s, id)| PastSchema { id, columns: s.iter().map(column).collect() }).collect();
        ColumnHistory { current: schemas.last().unwrap().id, schemas, ..ColumnHistory::default() }
    }

    const ABC: &[(i32, &str)] = &[(1, "a"), (2, "b"), (3, "c")];

    /// The table with `fields`, whose files were written with [`ABC`].
    fn table(fields: &[Field]) -> TableColumns {
        let now: Vec<_> = fields.iter().map(|f| (field_id(f).unwrap(), f.name().as_str())).collect();
        TableColumns::new(&Schema::new(fields.to_vec()), &history(&[ABC, &now]), None)
    }

    /// What a reader finds that takes the file's columns by name.
    fn read(bytes: &Bytes, footer: &ParquetMetaData) -> RecordBatch {
        let metadata = ArrowReaderMetadata::try_new(Arc::new(footer.clone()), ArrowReaderOptions::new()).unwrap();
        let mut reader = ParquetRecordBatchReaderBuilder::new_with_metadata(bytes.clone(), metadata).build().unwrap();
        reader.next().unwrap().unwrap()
    }

    /// The first value in each column of [`abc`] under the names of `table`.
    fn first_values(table: &TableColumns) -> Vec<(String, i32)> {
        let (bytes, footer) = abc();
        let fitted = table.fit(&footer).unwrap();
        assert!(fitted.certain);
        let batch = read(&bytes, &fitted.footer.unwrap_or(footer));
        let first = |c: &ArrayRef| c.as_any().downcast_ref::<Int32Array>().unwrap().value(0);
        batch.schema().fields().iter().zip(batch.columns()).map(|(f, c)| (f.name().clone(), first(c))).collect()
    }

    fn named(columns: [(&str, i32); 3]) -> Vec<(String, i32)> {
        columns.map(|(name, value)| (name.to_string(), value)).to_vec()
    }

    #[test]
    fn columns_get_the_names_of_today() {
        for (what, fields, expected) in [
            ("no change", vec![number(1, "a"), number(2, "b"), number(3, "c")], [("a", 10), ("b", 20), ("c", 30)]),
            ("order", vec![number(3, "c"), number(1, "a"), number(2, "b")], [("a", 10), ("b", 20), ("c", 30)]),
            ("rename", vec![number(1, "x"), number(2, "b"), number(3, "c")], [("x", 10), ("b", 20), ("c", 30)]),
            ("swap", vec![number(1, "b"), number(2, "a"), number(3, "c")], [("b", 10), ("a", 20), ("c", 30)]),
            ("cycle", vec![number(1, "b"), number(2, "c"), number(3, "a")], [("b", 10), ("c", 20), ("a", 30)]),
            (
                "add",
                vec![number(1, "a"), number(2, "b"), number(3, "c"), number(4, "d")],
                [("a", 10), ("b", 20), ("c", 30)],
            ),
            ("drop", vec![number(1, "a"), number(3, "c")], [("a", 10), ("b", 20), ("c", 30)]),
            // The old values must not come back under the new column's name.
            (
                "drop, add again",
                vec![number(1, "a"), number(3, "c"), number(4, "b")],
                [("a", 10), ("b (dropped)", 20), ("c", 30)],
            ),
            (
                "rename to a dropped one's",
                vec![number(1, "b"), number(3, "c")],
                [("b", 10), ("b (dropped)", 20), ("c", 30)],
            ),
        ] {
            assert_eq!(first_values(&table(&fields)), named(expected), "{what}");
        }
        // A wider type is the reader's matter: the footer keeps the file's.
        let wide = vec![field(1, "b", DataType::Int64), number(2, "a"), number(3, "c")];
        assert_eq!(first_values(&table(&wide)), named([("b", 10), ("a", 20), ("c", 30)]));
    }

    #[test]
    fn a_footer_with_the_right_names_is_not_copied() {
        let (_, footer) = abc();
        for fields in [
            vec![number(1, "a"), number(2, "b"), number(3, "c")],
            vec![number(3, "c"), number(1, "a")],
            vec![number(1, "a"), number(2, "b"), number(3, "c"), number(4, "d")],
        ] {
            assert!(table(&fields).fit(&footer).unwrap().footer.is_none());
        }
    }

    /// Everything that isn't a name stays as it was, so the next change can be fitted as well.
    #[test]
    fn a_fitted_footer_can_be_fitted_again() {
        let (_, footer) = abc();
        let swapped = table(&[number(1, "b"), number(2, "a"), number(4, "c")]);
        let fitted = swapped.fit(&footer).unwrap().footer.unwrap();
        assert_ne!(fitted, footer);
        for (row_group, before) in fitted.row_groups().iter().zip(footer.row_groups()) {
            for (column, before) in row_group.columns().iter().zip(before.columns()) {
                assert_eq!(column.statistics(), before.statistics());
                assert_eq!(column.byte_range(), before.byte_range());
                assert_eq!(column.offset_index_offset(), before.offset_index_offset());
            }
        }
        assert_eq!(fitted.column_index(), footer.column_index());
        assert_eq!(fitted.offset_index(), footer.offset_index());
        assert!(swapped.fit(&fitted).unwrap().footer.is_none());
        let back = table(&[number(1, "a"), number(2, "b"), number(3, "c")]);
        let again = back.fit(&fitted).unwrap().footer.unwrap();
        assert_eq!(again.file_metadata(), footer.file_metadata());
        assert_eq!(again.row_groups(), footer.row_groups());
        assert_eq!(again, footer);
    }

    #[test]
    fn fields_inside_a_column_are_found_by_id_too() {
        let inner = |names: [&str; 2]| Fields::from(vec![number(11, names[0]), number(12, names[1])]);
        let list = |names| DataType::List(Arc::new(field(21, "element", DataType::Struct(inner(names)))));
        let written = StructArray::new(inner(["x", "y"]), vec![numbers([1, 2]), numbers([3, 4])], None);
        let element = field(21, "element", DataType::Struct(inner(["x", "y"])));
        let mut items = ListBuilder::new(StructBuilder::from_fields(inner(["x", "y"]), 2)).with_field(element);
        for values in [[1, 3], [2, 4]] {
            for (i, value) in values.into_iter().enumerate() {
                items.values().field_builder::<Int32Builder>(i).unwrap().append_value(value);
            }
            items.values().append(true);
            items.append(true);
        }
        let (bytes, footer) = file(vec![
            (field(1, "s", DataType::Struct(inner(["x", "y"]))), Arc::new(written)),
            (field(2, "l", list(["x", "y"])), Arc::new(items.finish())),
        ]);
        let columns = |names| vec![field(1, "s", DataType::Struct(inner(names))), field(2, "l", list(names))];
        assert!(table(&columns(["x", "y"])).fit(&footer).unwrap().footer.is_none());

        let fitted = table(&columns(["y", "x"])).fit(&footer).unwrap();
        assert!(fitted.certain);
        let batch = read(&bytes, &fitted.footer.unwrap());
        let s = batch.column(0).as_any().downcast_ref::<StructArray>().unwrap().clone();
        let l = batch.column(1).as_any().downcast_ref::<ListArray>().unwrap().values().clone();
        for structs in [&s, l.as_any().downcast_ref::<StructArray>().unwrap()] {
            assert_eq!(structs.column_by_name("y").unwrap(), &numbers([1, 2]));
            assert_eq!(structs.column_by_name("x").unwrap(), &numbers([3, 4]));
        }
    }

    /// The names in the footer of a file without field ids, with one row group and columns `names`, fitted to the last of
    /// `schemas`; whether that is certain; and the table's columns that the file can't tell.
    fn fit_by_name(names: &[&str], schemas: &[&[(i32, &str)]], mapping: Option<&str>) -> (String, bool, String) {
        let fields: Vec<_> = schemas.last().unwrap().iter().map(|&(id, name)| number(id, name)).collect();
        fit_names(names, &TableColumns::new(&Schema::new(fields), &history(schemas), mapping))
    }

    fn fit_names(names: &[&str], table: &TableColumns) -> (String, bool, String) {
        let (_, footer) = file(names.iter().map(|n| (number(0, n), numbers([1, 2]))).collect());
        let fitted = table.fit(&footer).unwrap();
        let footer = fitted.footer.unwrap_or(footer);
        let names: Vec<_> = footer.file_metadata().schema().get_fields().iter().map(|f| f.name()).collect();
        (names.join(","), fitted.certain, fitted.unclear.join(","))
    }

    /// Another writer may leave out the field ids. A name tells the column only if it has always
    /// been that column's.
    #[test]
    fn without_field_ids_only_a_name_with_one_meaning_counts() {
        let fit = |names: [&str; 2], schemas: &[&[(i32, &str)]], mapping| {
            let (names, certain, unclear) = fit_by_name(&names, schemas, mapping);
            assert!(!certain || unclear.is_empty());
            (names, if certain { None } else { Some(unclear) })
        };
        let unclear = |names: &str, columns: &str| (names.to_string(), Some(columns.to_string()));
        let written: &[(i32, &str)] = &[(1, "a"), (2, "b")];
        assert_eq!(fit(["a", "b"], &[written], None), ("a,b".into(), None));
        assert_eq!(fit(["a", "b"], &[written, &[(1, "x"), (2, "b")]], None), ("x,b".into(), None));
        // After a swap, or with a name that was given away, the file may be from before or after.
        let swapped: &[&[_]] = &[written, &[(1, "b"), (2, "a")]];
        assert_eq!(fit(["a", "b"], swapped, None), unclear("a (dropped),b (dropped)", "b,a"));
        assert_eq!(fit(["a", "b"], &[written, &[(2, "b"), (3, "a")]], None), unclear("a (dropped),b", "a"));
        // A name that the table has never had is no column of it, but the file isn't one to rewrite.
        assert_eq!(fit(["a", "z"], &[written], None), unclear("a,z", ""));
        // Iceberg's name mapping says what the names in files like that mean, and decides.
        let mapping = r#"[{"field-id": 1, "names": ["a"]}, {"field-id": 2, "names": ["b", "z"]}]"#;
        assert_eq!(fit(["a", "z"], &[written], Some(mapping)), ("a,b".into(), None));
        assert_eq!(fit(["a", "b"], swapped, Some(mapping)), ("b,a".into(), None));
        assert_eq!(fit(["a", "b"], swapped, Some("[]")), unclear("a (dropped),b (dropped)", "b,a"));
        assert_eq!(fit(["a", "b"], &[written], Some("not JSON")), unclear("a (dropped),b (dropped)", "a,b"));
        let twice = r#"[{"field-id": 1, "names": ["a"]}, {"field-id": 2, "names": ["a", "b"]}]"#;
        assert_eq!(fit(["a", "b"], &[written], Some(twice)), unclear("a (dropped),b", "a"));
        // A name without a field id is no column of the table.
        let none = r#"[{"names": ["a"]}, {"field-id": 2, "names": ["b"]}]"#;
        assert_eq!(fit(["a", "b"], &[written], Some(none)), ("a (dropped),b".into(), None));
        // Two columns of the file that are the same one of the table.
        assert_eq!(fit(["a", "x"], &[written, &[(1, "x"), (2, "b")]], None), unclear("a,x (dropped)", "x"));
    }

    /// Two columns are swapped, one is dropped, and another one gets its name.
    #[test]
    fn a_column_that_is_known_isnt_unclear_beside_others_that_are() {
        const SCHEMAS: [&[(i32, &str)]; 2] =
            [&[(1, "a"), (2, "b"), (3, "c"), (4, "d")], &[(1, "b"), (2, "a"), (3, "d")]];
        let names = |s: &str| s.to_string();
        let before = fit_by_name(&["a", "b", "c", "d"], &SCHEMAS, None);
        assert_eq!(before, (names("a (dropped),b (dropped),d,d (dropped)"), false, names("b,a")));
        // Without `c`, `d` can be either.
        let after = fit_by_name(&["a", "b", "d"], &SCHEMAS, None);
        assert_eq!(after, (names("a (dropped),b (dropped),d (dropped)"), false, names("b,a,d")));

        // The first schema is lost: what a name meant there isn't known, so each may be any column.
        let mut lost = history(&SCHEMAS);
        lost.schemas.remove(0);
        let fields: Vec<_> = SCHEMAS[1].iter().map(|&(id, name)| number(id, name)).collect();
        let table = |mapping| TableColumns::new(&Schema::new(fields.clone()), &lost, mapping);
        assert_eq!(fit_names(&["z"], &table(None)), (names("z"), false, names("b,a,d")));
        let mapping = r#"[{"field-id": 3, "names": ["c"]}]"#;
        assert_eq!(fit_names(&["z", "c"], &table(Some(mapping))), (names("z,d"), false, names("b,a")));
    }

    /// A name mapping can also name the fields inside a column. If it gives them other names than the
    /// table does, a rewrite by the table's names would put values into the wrong fields.
    #[test]
    fn a_mapping_with_other_names_inside_a_column_makes_it_unclear() {
        let inner = |ids: [i32; 2]| Fields::from(vec![number(ids[0], "x"), number(ids[1], "y")]);
        let list = |ids: [i32; 3]| {
            DataType::List(Arc::new(field(ids[0], "element", DataType::Struct(inner([ids[1], ids[2]])))))
        };
        let map = |ids: [i32; 4]| {
            let value = field(ids[1], "value", DataType::Struct(inner([ids[2], ids[3]])));
            let key = field(ids[0], "key", DataType::Utf8).with_nullable(false);
            let entries = DataType::Struct(Fields::from(vec![key, value]));
            DataType::Map(Arc::new(Field::new("entries", entries, false)), false)
        };
        let columns = [
            field(1, "s", DataType::Struct(inner([11, 12]))),
            field(2, "l", list([20, 21, 22])),
            field(3, "m", map([30, 31, 32, 33])),
        ];
        let history = history(&[&[(1, "s"), (2, "l"), (3, "m")]]);
        let read = |s: &str, mapping: Option<&Value>| {
            let nothing = |name, data_type: DataType| {
                (field(0, name, data_type.clone()), arrow_array::new_null_array(&data_type, 2))
            };
            let file = file(vec![
                nothing(s, DataType::Struct(inner([0, 0]))),
                nothing("l", list([0, 0, 0])),
                nothing("m", map([0, 0, 0, 0])),
            ]);
            let mapping = mapping.map(ToString::to_string);
            let table = TableColumns::new(&Schema::new(columns.to_vec()), &history, mapping.as_deref());
            let fitted = table.fit(&file.1).unwrap();
            let footer = fitted.footer.as_ref().unwrap_or(&file.1);
            let names = footer.file_metadata().schema().get_fields().iter().map(|f| f.name().to_string()).collect();
            let certain = table.for_rewrite(&Arc::new(file.1.clone())).unwrap().is_some();
            assert_eq!(certain, fitted.certain);
            (certain, fitted.unclear, names)
        };
        let certain = |s: &str, mapping: Option<&Value>| read(s, mapping).0;
        assert!(certain("s", None));

        let fields = |x: i32, y: i32| json!([{"field-id": x, "names": ["x"]}, {"field-id": y, "names": ["y"]}]);
        let mapping = |s: Value, element: Value, value: Value| {
            json!([
                {"field-id": 1, "names": ["s", "old_s"], "fields": s},
                {"field-id": 2, "names": ["l"], "fields": [{"field-id": 20, "names": ["element"], "fields": element}]},
                {"field-id": 3, "names": ["m"], "fields": [
                    {"field-id": 30, "names": ["key"]},
                    {"field-id": 31, "names": ["value"], "fields": value},
                ]},
            ])
        };
        let same = mapping(fields(11, 12), fields(21, 22), fields(32, 33));
        // A program that sets a mapping when it adds files names every field.
        assert!(certain("s", Some(&same)) && certain("old_s", Some(&same)));
        // One that says nothing about them.
        let columns_only = json!([
            {"field-id": 1, "names": ["s"]}, {"field-id": 2, "names": ["l"]}, {"field-id": 3, "names": ["m"], "fields": []},
        ]);
        assert!(certain("s", Some(&columns_only)));
        let missing = json!([{"field-id": 11, "names": ["x"]}]);
        let twice = json!([{"field-id": 11, "names": ["x"]}, {"field-id": 12, "names": ["x", "y"]}]);
        for (what, unclear, other) in [
            ("swapped in a struct", "s", mapping(fields(12, 11), fields(21, 22), fields(32, 33))),
            ("swapped in a list", "l", mapping(fields(11, 12), fields(22, 21), fields(32, 33))),
            ("swapped in a map", "m", mapping(fields(11, 12), fields(21, 22), fields(33, 32))),
            ("a field without a name", "s", mapping(missing, fields(21, 22), fields(32, 33))),
            ("a name for two fields", "s", mapping(twice, fields(21, 22), fields(32, 33))),
        ] {
            // The other two columns are read under their names.
            let names = ["s", "l", "m"].map(|n| if n == unclear { format!("{n} (dropped)") } else { n.to_string() });
            let expected = (false, vec![unclear.to_string()], names.to_vec());
            assert_eq!(read("s", Some(&other)), expected, "{what}");
            assert!(!certain("old_s", Some(&other)), "{what}");
        }
    }

    /// Field ids on some of the columns only. No writer is known to leave a file like that.
    #[test]
    fn a_column_without_an_id_beside_others_is_unclear() {
        let some = |last: &str| file(vec![(number(1, "a"), numbers([10, 11])), (number(0, last), numbers([20, 21]))]).1;
        // `b` is still called so, beside a column that was renamed, or has another name now.
        for (now, names) in
            [(["a", "b"], ["a", "b (dropped)"]), (["x", "b"], ["x", "b (dropped)"]), (["x", "y"], ["x", "b"])]
        {
            let table = table(&[number(1, now[0]), number(2, now[1])]);
            let fitted = table.fit(&some("b")).unwrap();
            assert!(!fitted.certain && fitted.unclear == [now[1]], "{now:?}");
            let fields = fitted.footer.unwrap();
            let fields = fields.file_metadata().schema().get_fields();
            assert_eq!(fields.iter().map(|f| f.name()).collect::<Vec<_>>(), names);
            // A name that no column has ever had: not a column of the table.
            assert!(table.fit(&some("z")).unwrap().certain, "{now:?}");
        }
        // A name that only the mapping has, or a mapping that can't be read: the file isn't rewritten.
        let schemas: &[&[(i32, &str)]] = &[&[(1, "a"), (2, "b")]];
        let fields = Schema::new(vec![number(1, "a"), number(2, "b")]);
        let mapping = r#"[{"field-id": 1, "names": ["a"]}, {"field-id": 2, "names": ["b", "z"]}]"#;
        for mapping in [mapping, "not JSON"] {
            let table = TableColumns::new(&fields, &history(schemas), Some(mapping));
            assert_eq!(table.fit(&some("z")).unwrap().unclear, ["b"], "{mapping}");
            assert!(table.for_rewrite(&Arc::new(some("z"))).unwrap().is_none(), "{mapping}");
        }
        // A schema that the metadata has lost may have had it.
        let mut history = history(&[&[(1, "a")], &[(1, "a")]]);
        history.schemas.remove(0);
        let table = TableColumns::new(&Schema::new(vec![number(1, "a")]), &history, None);
        assert!(!table.fit(&some("z")).unwrap().certain);
    }

    /// The same inside a struct: the struct can't be told, the columns beside it can.
    #[test]
    fn a_field_without_an_id_makes_its_struct_unclear() {
        let inner = |ids: [i32; 2]| Fields::from(vec![number(ids[0], "x"), number(ids[1], "y")]);
        for ids in [[11, 0], [0, 0]] {
            let written = StructArray::new(inner(ids), vec![numbers([1, 2]), numbers([3, 4])], None);
            let s = field(1, "s", DataType::Struct(inner(ids)));
            let (_, footer) = file(vec![(s, Arc::new(written)), (number(2, "a"), numbers([5, 6]))]);
            let s = field(1, "s", DataType::Struct(inner([11, 12])));
            let fitted = table(&[s, number(2, "b")]).fit(&footer).unwrap();
            assert!(!fitted.certain && fitted.unclear == ["s"], "{ids:?}");
            let fields = fitted.footer.unwrap();
            let fields = fields.file_metadata().schema().get_fields();
            assert_eq!(fields.iter().map(|f| f.name()).collect::<Vec<_>>(), ["s (dropped)", "b"]);
        }
    }

    /// A list, a map, and a struct, whose fields have the ids `[element, key, value, x]`.
    fn nested(ids: [i32; 4]) -> Vec<(Field, ArrayRef)> {
        let one_each = ListArray::from_iter_primitive::<Int32Type, _, _>([Some([Some(0)]), Some([Some(0)])]);
        let offsets = one_each.offsets();
        let structs = StructArray::new(Fields::from(vec![number(ids[3], "x")]), vec![numbers([5, 6])], None);
        let element = field(ids[0], "element", structs.data_type().clone());
        let list = ListArray::new(Arc::new(element), offsets.clone(), Arc::new(structs.clone()), None);
        let fields = vec![number(ids[1], "key").with_nullable(false), number(ids[2], "value")];
        let entries = StructArray::new(fields.into(), vec![numbers([1, 2]), numbers([3, 4])], None);
        let entry = Arc::new(field(0, "key_value", entries.data_type().clone()).with_nullable(false));
        let map = MapArray::new(entry, offsets.clone(), entries, None, false);
        let columns: [ArrayRef; 3] = [Arc::new(list), Arc::new(map), Arc::new(structs)];
        let named = ["l", "m", "s"].into_iter().zip(1..).zip(columns);
        named.map(|((name, id), c)| (field(id, name, c.data_type().clone()), c)).collect()
    }

    /// Which fields without ids matter: a list has one element, and a map a key and a value, in
    /// this order. So only those of a struct can be mistaken.
    #[test]
    fn elements_keys_and_values_need_no_ids() {
        let mut now: Vec<Field> = nested([11, 12, 13, 14]).into_iter().map(|(f, _)| f).collect();
        now.push(number(5, "b"));
        let written = |ids| {
            let mut columns = nested(ids);
            columns.push((number(5, "a"), numbers([7, 8])));
            file(columns)
        };
        // As from a writer that gives ids to columns and the fields of structs only.
        let (bytes, footer) = written([0, 0, 0, 14]);
        let fitted = table(&now).fit(&footer).unwrap();
        assert!(fitted.certain && fitted.unclear.is_empty());
        let batch = read(&bytes, &fitted.footer.unwrap());
        for (field, column) in nested([0, 0, 0, 14]) {
            assert_eq!(&batch[field.name().as_str()], &column);
        }
        assert_eq!(&batch["b"], &numbers([7, 8]));

        // As from DuckDB's `COPY` with `FIELD_IDS` that name the columns only.
        let (bytes, footer) = written([0; 4]);
        let fitted = table(&now).fit(&footer).unwrap();
        assert!(!fitted.certain);
        assert_eq!(fitted.unclear, ["l", "s"]);
        let batch = read(&bytes, &fitted.footer.unwrap());
        assert_eq!((&batch["m"], &batch["b"]), (&nested([0; 4])[1].1, &numbers([7, 8])));
        // Nothing has to be told while the table has the columns it was created with.
        let created =
            TableColumns::new(&Schema::new(now), &history(&[&[(1, "l"), (2, "m"), (3, "s"), (5, "b")]]), None);
        assert!(created.never_changed());
    }

    /// A struct in the file where the table has a list: the column can't be told, the others can.
    #[test]
    fn a_column_of_another_shape_is_unclear() {
        let inner = Fields::from(vec![number(11, "x")]);
        let written = StructArray::new(inner.clone(), vec![numbers([1, 2])], None);
        let (_, footer) = file(vec![
            (field(1, "s", DataType::Struct(inner.clone())), Arc::new(written)),
            (number(2, "a"), numbers([3, 4])),
        ]);
        let list = DataType::List(Arc::new(field(21, "element", DataType::Struct(inner))));
        let fitted = table(&[field(1, "s", list), number(2, "b")]).fit(&footer).unwrap();
        assert!(!fitted.certain && fitted.unclear == ["s"]);
        let fields = fitted.footer.unwrap();
        let fields = fields.file_metadata().schema().get_fields();
        assert_eq!(fields.iter().map(|f| f.name()).collect::<Vec<_>>(), ["s (dropped)", "b"]);
    }

    /// An earlier schema that the metadata has lost may have given a name to another column.
    #[test]
    fn a_lost_schema_leaves_names_uncertain() {
        let (_, footer) = file(vec![(number(0, "a"), numbers([10, 11]))]);
        let mut history = history(&[&[(1, "a")], &[(1, "a")]]);
        history.schemas.remove(0);
        let columns = TableColumns::new(&Schema::new(vec![number(1, "a")]), &history, None);
        assert!(!columns.fit(&footer).unwrap().certain);
        let mapping = r#"[{"field-id": 1, "names": ["a"]}]"#;
        let mapped = TableColumns::new(&Schema::new(vec![number(1, "a")]), &history, Some(mapping));
        assert!(mapped.fit(&footer).unwrap().certain);
        // With field ids, the names don't matter.
        let (_, footer) = file(vec![(number(1, "a"), numbers([10, 11]))]);
        assert!(columns.fit(&footer).unwrap().certain);
    }

    /// Rows of a file without the column would get null, which is wrong for these.
    #[test]
    fn a_missing_column_with_a_value_is_uncertain() {
        let (_, footer) = abc();
        let with = |f: Field| table(&[number(1, "a"), number(2, "b"), number(3, "c"), f]);
        assert!(with(number(4, "d")).fit(&footer).unwrap().certain);
        assert!(!with(number(4, "d").with_nullable(false)).fit(&footer).unwrap().certain);
        let schema = Schema::new(vec![number(1, "a"), number(2, "b"), number(3, "c"), number(4, "d")]);
        let mut history = history(&[ABC, &[(1, "a"), (2, "b"), (3, "c"), (4, "d")]]);
        history.schemas[1].columns[3].has_default = true;
        assert!(!TableColumns::new(&schema, &history, None).fit(&footer).unwrap().certain);
    }

    /// A rewrite reads the columns the table has. A file whose values it can't place stays.
    #[test]
    fn a_rewrite_reads_the_columns_the_table_has() {
        let columns_read = |table: &TableColumns, footer: &ParquetMetaData| {
            let (metadata, mask) = table.for_rewrite(&Arc::new(footer.clone())).unwrap()?;
            let names = metadata.schema().fields().iter().enumerate();
            Some(names.filter(|(i, _)| mask.leaf_included(*i)).map(|(_, f)| f.name().clone()).collect::<Vec<_>>())
        };
        let (_, footer) = abc();
        let read = |fields: &[Field]| columns_read(&table(fields), &footer);
        assert_eq!(
            read(&[number(1, "a"), number(2, "b"), number(3, "c")]),
            Some(["a", "b", "c"].map(String::from).into())
        );
        assert_eq!(read(&[number(1, "b"), number(4, "a"), number(3, "c")]), Some(["b", "c"].map(String::from).into()));
        assert_eq!(read(&[field(1, "a", DataType::Int64)]), Some(vec!["a".into()]));
        assert_eq!(read(&[field(1, "a", DataType::Boolean)]), None, "no conversion");
        assert_eq!(read(&[number(1, "a"), number(4, "d").with_nullable(false)]), None, "no value for a column");

        // A cast between structs whose fields differ would go by their places.
        let inner =
            |fields: &[(i32, &str)]| DataType::Struct(fields.iter().map(|&(id, name)| number(id, name)).collect());
        let written = StructArray::from(vec![
            (Arc::new(number(11, "x")), numbers([1, 2])),
            (Arc::new(number(12, "y")), numbers([3, 4])),
        ]);
        let (_, footer) = file(vec![(field(1, "s", inner(&[(11, "x"), (12, "y")])), Arc::new(written))]);
        let read = |fields: &[(i32, &str)]| columns_read(&table(&[field(1, "s", inner(fields))]), &footer);
        assert_eq!(read(&[(11, "y"), (12, "x")]), Some(vec!["s".into()]));
        assert_eq!(read(&[(12, "y"), (13, "z")]), None, "one dropped, one added");
    }

    #[test]
    fn other_types_keep_their_values() {
        let columns: Vec<(Field, ArrayRef)> = vec![
            (field(1, "a", DataType::Float64), Arc::new(Float64Array::from(vec![1.5, 2.5]))),
            (field(2, "b", DataType::Utf8), Arc::new(StringArray::from(vec!["x", "y"]))),
        ];
        let (bytes, footer) = file(columns.clone());
        let fields = vec![field(1, "b", DataType::Float64), field(2, "a", DataType::Utf8)];
        let fitted = table(&fields).fit(&footer).unwrap().footer.unwrap();
        let batch = read(&bytes, &fitted);
        assert_eq!(batch.column_by_name("b").unwrap(), &columns[0].1);
        assert_eq!(batch.column_by_name("a").unwrap(), &columns[1].1);
    }
}
