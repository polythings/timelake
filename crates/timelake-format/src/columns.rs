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
use parquet::basic::{ConvertedType, LogicalType, Repetition};
use parquet::errors::ParquetError;
use parquet::file::metadata::{
    ColumnChunkMetaData, FileMetaData, KeyValue, PageIndexPolicy, ParquetMetaData, ParquetMetaDataBuilder,
    ParquetMetaDataReader, ParquetMetaDataWriter,
};
use parquet::schema::types::{SchemaDescriptor, Type, TypePtr};

use crate::keys::ColumnHistory;
use crate::rows::rewritable;

mod named;

use named::{Named, Naming};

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
    /// The same for the fields inside each column, by its field id.
    inside: HashMap<i32, Vec<Named>>,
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
    /// the name of a field it isn't.
    fn names_are_current(&self, nodes: &[TypePtr], ids: &[Option<i32>]) -> bool {
        nodes.iter().zip(ids).all(|(node, id)| match self.find(*id) {
            Some(f) => f.name() == node.name() && nested_names_are_current(node, f.data_type()),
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
        "{file} doesn't tell which of its columns is {column:?}, or which fields it has inside: it lacks Iceberg field \
         ids there, and a name in it has meant several fields of the table, an earlier schema is gone from the table's \
         metadata, or the table property {NAME_MAPPING} (Iceberg's name mapping) can't be read or leaves out a level. \
         If none of the file's columns has an id, or none of the fields of a struct in this one, the name mapping can \
         say what the names mean. Otherwise, replace the file"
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
        let mapping = name_mapping.map_or(Some(vec![]), Named::from_mapping);
        let names_known = mapping.is_some() && history.is_complete();
        let past: Vec<_> = history.schemas.iter().filter(|_| names_known).flat_map(|s| &s.columns).collect();
        // Iceberg lets the mapping decide, also where a name has had several meanings.
        let named = Named::with_mapping(Named::past(&past), &mapping.unwrap_or_default());
        let names = meanings(named.iter().flat_map(|c| c.names.iter().map(|name| (name.clone(), c.id))));
        let columns = history.schemas.iter().flat_map(|s| &s.columns);
        let defaults: HashSet<i32> = columns.filter(|c| c.has_default).map(|c| c.id).collect();
        let never_null = |f: &&FieldRef| !f.is_nullable() || field_id(f).is_some_and(|id| defaults.contains(&id));
        Self {
            fields: FieldIndex::new(schema.fields()),
            names,
            names_known,
            inside: named.into_iter().filter_map(|c| Some((c.id?, c.inside))).collect(),
            unchanged: names_known && history.schemas.len() == 1,
            never_null: schema.fields().iter().filter(never_null).map(|f| field_id(f)).collect(),
        }
    }

    /// The columns of the file with `footer` under the names the table has now:
    /// - A column is the table's column with its field id, also inside a struct. In a file that has
    ///   no field ids at all, it is the column that has had its name, if there was only one. In one
    ///   where others have ids, it counts as none of the table's for Iceberg, and as the one with its
    ///   name for whoever reads by name: that isn't certain. The same goes for the fields of each
    ///   struct inside a column, whatever has ids around it.
    /// - A column that isn't in the table keeps its name unless one of the table's has it; then it
    ///   gets a name that no column has. It stays in the footer, where columns go by position.
    ///
    /// Fit the file's own footer after each change, not one fitted before: in that, a field that the
    /// table didn't have then has an id that says so.
    pub fn fit(&self, footer: &ParquetMetaData) -> Result<Fitted, ParquetError> {
        let file = footer.file_metadata();
        let nodes = file.schema().get_fields();
        let by_id = nodes.iter().any(|n| has_ids(n));
        let mut matched = self.matched(nodes, by_id);
        let nodes: Vec<_> =
            nodes.iter().zip(&matched.ids).map(|(node, id)| self.with_ids(node, *id)).collect::<Result<_, _>>()?;
        let footer = if self.fields.names_are_current(&nodes, &matched.ids) {
            None
        } else {
            let arrow = parquet_to_arrow_schema(file.schema_descr(), file.key_value_metadata())?;
            self.match_inside(&nodes, arrow.fields(), &mut matched)?;
            let Some((nodes, fields)) = renamed(&nodes, arrow.fields(), &matched.ids, &self.fields)? else {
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
            (_, Some(&[id])) if !by_id => Meaning::One(id),
            (_, Some(ids)) => Meaning::Of(ids.iter().flatten().copied().collect()),
            (_, None) if !self.names_known => Meaning::Any,
            (_, None) if by_id => Meaning::One(None),
            (_, None) => Meaning::Of(vec![]),
        }
    }

    /// `node`, the column with `id` if that is known, with ids for the fields inside it that have
    /// none and whose names tell them.
    fn with_ids(&self, node: &TypePtr, id: Option<i32>) -> Result<TypePtr, ParquetError> {
        let named = id.and_then(|id| self.inside.get(&id)).zip(self.fields.find(id));
        match named {
            Some((names, field)) => Naming { names_known: self.names_known }.with_ids(node, field.data_type(), names),
            None => Ok(Arc::clone(node)),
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

fn nested_names_are_current(node: &TypePtr, table: &DataType) -> bool {
    match table {
        DataType::Struct(fields) if node.is_group() => {
            let ids: Vec<_> = node.get_fields().iter().map(|n| node_id(n)).collect();
            !ids.contains(&None) && FieldIndex::new(fields).names_are_current(node.get_fields(), &ids)
        }
        DataType::List(f) | DataType::LargeList(f) | DataType::Map(f, _) if holds_struct(f.data_type()) => {
            let (inner, types) = (inside(node, table), entry_types(table));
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

/// The fields in a list (its element) or a map (its key and value).
fn entries(data_type: &DataType) -> &[FieldRef] {
    match data_type {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => std::slice::from_ref(f),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields) => fields,
            _ => &[],
        },
        _ => &[],
    }
}

fn entry_types(data_type: &DataType) -> Vec<&DataType> {
    entries(data_type).iter().map(|f| f.data_type()).collect()
}

/// Where a file has the element of a list, or the key and value of a map.
enum Entries {
    /// In the repeated group inside the list or map: the three levels that Parquet's specification asks for.
    InRepeated,
    /// The repeated group is the element, as older writers have it.
    Repeated,
    /// The list has no group of its own. It is a repeated field, and the field is the element.
    Itself,
}

impl Entries {
    /// Those of `node`, by the rules that Arrow's reader has for the older forms; `None` if there can't be a struct in
    /// it. `table` tells a map from a list.
    fn of(node: &Type, table: &DataType) -> Option<Self> {
        let is_map = matches!(table, DataType::Map(..));
        if !is_map && node.is_group() && is_repeated(node) && !is_list(node) {
            return Some(Self::Itself);
        }
        let [repeated] = node.is_group().then(|| node.get_fields())? else { return None };
        if !repeated.is_group() {
            return None;
        }
        let is_element = match repeated.get_fields() {
            [one] => {
                let is_named_so = repeated.name() == "array" || repeated.name() == format!("{}_tuple", node.name());
                is_named_so && !is_list(repeated) && !is_repeated(one)
            }
            _ => true,
        };
        Some(if is_element && !is_map { Self::Repeated } else { Self::InRepeated })
    }
}

fn is_repeated(node: &Type) -> bool {
    let info = node.get_basic_info();
    info.has_repetition() && info.repetition() == Repetition::REPEATED
}

fn is_list(node: &Type) -> bool {
    let info = node.get_basic_info();
    info.logical_type_ref().map_or(info.converted_type() == ConvertedType::LIST, |t| *t == LogicalType::List)
}

/// The element of a list, or the key and value of a map, which the column is in `table`.
fn inside<'a>(node: &'a TypePtr, table: &DataType) -> &'a [TypePtr] {
    match Entries::of(node, table) {
        Some(Entries::InRepeated) => node.get_fields()[0].get_fields(),
        Some(Entries::Repeated) => node.get_fields(),
        Some(Entries::Itself) => std::slice::from_ref(node),
        None => &[],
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
) -> Result<Option<Columns>, ParquetError> {
    if nodes.len() != arrow.len() {
        return Ok(None);
    }
    let (mut new_nodes, mut new_fields) = (vec![], vec![]);
    for ((node, column), id) in nodes.iter().zip(arrow).zip(ids) {
        let (name, inner) = match fields.find(*id) {
            Some(field) => {
                let Some(inner) = renamed_type(node, column.data_type(), field.data_type())? else { return Ok(None) };
                (field.name().clone(), inner)
            }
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
        // A field without an id can be any of the table's, and of two with the same one, either can be it.
        let mut found = HashSet::new();
        if ids.iter().any(|id| id.is_none() || (table.find(*id).is_some() && !found.insert(*id))) {
            return Ok(None);
        }
        let Some((nodes, fields)) = renamed(inner, arrow, &ids, &table)? else { return Ok(None) };
        return Ok(Some((Arc::new(with_fields(node, nodes)?), DataType::Struct(fields.into()))));
    }
    let (inner, from, to) = (inside(node, table), entry_types(arrow), entry_types(table));
    if inner.is_empty() || inner.len() != from.len() || from.len() != to.len() {
        return Ok(None);
    }
    let (mut nodes, mut types) = (vec![], vec![]);
    for ((node, from), to) in inner.iter().zip(from).zip(to) {
        let Some((node, data_type)) = renamed_type(node, from, to)? else { return Ok(None) };
        nodes.push(node);
        types.push(data_type);
    }
    Ok(Some(Arc::new(with_entries(node, table, nodes)?)).zip(with_entry_types(arrow, types)))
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

/// The list or map `node`, which has its entries where [`inside`] finds them, with others.
fn with_entries(node: &Type, table: &DataType, mut entries: Vec<TypePtr>) -> Result<Type, ParquetError> {
    match (Entries::of(node, table), entries.as_mut_slice()) {
        (Some(Entries::Itself), [element]) => Ok(element.as_ref().clone()),
        (Some(Entries::Repeated), [element]) => {
            // The other name that makes a group the element has the list's name in it, which can change.
            let element = with_name(element, "array", node_id(element))?;
            with_fields(node, vec![Arc::new(element)])
        }
        _ => {
            let repeated = with_fields(&node.get_fields()[0], entries)?;
            with_fields(node, vec![Arc::new(repeated)])
        }
    }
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
        .set_page_index(footer.page_index().cloned())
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
    use arrow_schema::Metadata;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::file::properties::{EnabledStatistics, WriterProperties};
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;
    use serde_json::{Value, json};

    use super::*;
    use crate::keys::{PastColumn, PastSchema};

    /// A nullable field with an Iceberg field id, or none for 0.
    fn field(id: i32, name: &str, data_type: DataType) -> Field {
        let id = (id != 0).then(|| (PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string()));
        Field::new(name, data_type, true).with_metadata(id.into_iter().collect::<Metadata>())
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

    const ABC: [(i32, &str); 3] = [(1, "a"), (2, "b"), (3, "c")];

    /// The table with `fields`, whose files were written with [`ABC`].
    fn table(fields: &[Field]) -> TableColumns {
        changed(&[&ABC.map(|(id, name)| number(id, name)), fields], None)
    }

    /// A table that has had these schemas, the last one of them now.
    fn changed(schemas: &[&[Field]], mapping: Option<&str>) -> TableColumns {
        fn past(field: &Field) -> PastColumn {
            let inside = match field.data_type() {
                DataType::Struct(fields) => fields,
                other => entries(other),
            };
            let inside = inside.iter().map(|f| past(f)).collect();
            let (id, name) = (field_id(field).unwrap(), field.name().clone());
            PastColumn { id, name, required: !field.is_nullable(), has_default: false, inside }
        }
        let schema = |(fields, id): (&&[Field], i32)| PastSchema { id, columns: fields.iter().map(past).collect() };
        let past: Vec<_> = schemas.iter().zip(0..).map(schema).collect();
        let history = ColumnHistory { current: past.last().unwrap().id, schemas: past, ..ColumnHistory::default() };
        TableColumns::new(&Schema::new(schemas.last().unwrap().to_vec()), &history, mapping)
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
        for column in 0..3 {
            let (index, before) = (fitted.page_index_for_row_group(0), footer.page_index_for_row_group(0));
            assert!(index.column_index(column).is_some() && index.offset_index(column).is_some());
            assert_eq!(index.column_index(column), before.column_index(column));
            assert_eq!(index.offset_index(column), before.offset_index(column));
        }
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
        // One that the mapping lists without a name is in no file.
        let nowhere = r#"[{"field-id": 2, "names": []}]"#;
        assert_eq!(fit(["a", "b"], &[written], Some(nowhere)), unclear("a,b (dropped)", ""));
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

    /// A name mapping can also name the fields inside a column, by other names than the table's.
    #[test]
    fn a_mapping_names_the_fields_inside_a_column() {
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
        // What the fields are, which columns can't be told, and whether the file can be written again.
        let fit = |s: &str, mapping: Option<&Value>| {
            let nothing = |name, data_type: DataType| {
                (field(0, name, data_type.clone()), arrow_array::new_null_array(&data_type, 2))
            };
            let file = file(vec![
                nothing(s, DataType::Struct(inner([0, 0]))),
                nothing("l", list([0, 0, 0])),
                nothing("m", map([0, 0, 0, 0])),
            ]);
            let table = changed(&[&columns], mapping.map(ToString::to_string).as_deref());
            let footer = Arc::new(file.1);
            let rewritten = table.for_rewrite(&footer).unwrap().is_some();
            let fitted = table.fit(&footer).unwrap();
            let footer = fitted.footer.as_ref().unwrap_or(&footer);
            let fields: Vec<_> = footer.file_metadata().schema_descr().columns().iter().map(|c| c.name()).collect();
            (fields.join(" "), fitted.unclear.join(" "), rewritten)
        };
        let is = |fields: &str, unclear: &str, rewritten| (fields.to_string(), unclear.to_string(), rewritten);
        let as_in_the_table = is("x y x y key x y", "", true);
        assert_eq!(fit("s", None), as_in_the_table);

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
        assert_eq!(
            (fit("s", Some(&same)), fit("old_s", Some(&same))),
            (as_in_the_table.clone(), as_in_the_table.clone())
        );
        // Where a mapping says nothing about them, the table's schemas do.
        let columns_only = json!([
            {"field-id": 1, "names": ["s"]}, {"field-id": 2, "names": ["l"], "fields": null}, {"field-id": 3, "names": ["m"], "fields": []},
        ]);
        assert_eq!(fit("s", Some(&columns_only)), as_in_the_table);
        let missing = json!([{"field-id": 11, "names": ["x"]}]);
        let twice = json!([{"field-id": 11, "names": ["x"]}, {"field-id": 12, "names": ["x", "y"]}]);
        let nowhere = json!([{"field-id": 12, "names": []}]);
        let with = |column: usize, inside: Value| {
            let mut mapping = same.clone();
            mapping[column]["fields"] = inside;
            mapping
        };
        let no_id = json!([{"names": ["element"], "fields": fields(22, 21)}]);
        for (what, other, expected) in [
            ("a field that is in no file", with(0, nowhere), is("x y (dropped) x y key x y", "", false)),
            // Its names would have to be a level further down.
            ("a list without its element", with(1, fields(22, 21)), is("x y x y key x y", "l", false)),
            ("a list whose element has no id", with(1, no_id), is("x y x y key x y", "l", false)),
            ("a map without key and value", with(2, fields(33, 32)), is("x y x y key x y", "m", false)),
            (
                "swapped in a struct",
                mapping(fields(12, 11), fields(21, 22), fields(32, 33)),
                is("y x x y key x y", "", false),
            ),
            (
                "swapped in a list",
                mapping(fields(11, 12), fields(22, 21), fields(32, 33)),
                is("x y y x key x y", "", false),
            ),
            (
                "swapped in a map",
                mapping(fields(11, 12), fields(21, 22), fields(33, 32)),
                is("x y x y key y x", "", false),
            ),
            ("a field without a name", mapping(missing, fields(21, 22), fields(32, 33)), as_in_the_table),
            (
                "a name for two fields",
                mapping(twice, fields(21, 22), fields(32, 33)),
                is("x y x y key x y", "s", false),
            ),
        ] {
            for s in ["s", "old_s"] {
                assert_eq!(fit(s, Some(&other)), expected, "{what}");
            }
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
    fn a_field_without_an_id_beside_others_makes_its_struct_unclear() {
        let inner = |ids: [i32; 2]| Fields::from(vec![number(ids[0], "x"), number(ids[1], "y")]);
        let written = StructArray::new(inner([11, 0]), vec![numbers([1, 2]), numbers([3, 4])], None);
        let s = field(1, "s", DataType::Struct(inner([11, 0])));
        let (_, footer) = file(vec![(s, Arc::new(written)), (number(2, "a"), numbers([5, 6]))]);
        let s = field(1, "s", DataType::Struct(inner([11, 12])));
        let fitted = table(&[s, number(2, "b")]).fit(&footer).unwrap();
        assert!(!fitted.certain && fitted.unclear == ["s"]);
        let fields = fitted.footer.unwrap();
        let fields = fields.file_metadata().schema().get_fields();
        assert_eq!(fields.iter().map(|f| f.name()).collect::<Vec<_>>(), ["s (dropped)", "b"]);
    }

    /// Each struct goes by the ids of its own fields, or by their names if none of them has one.
    #[test]
    fn a_struct_without_ids_goes_by_names_whatever_is_around_it() {
        fn structs(id: i32, name: &str, inner: Vec<Field>) -> Field {
            field(id, name, DataType::Struct(inner.into()))
        }
        let columns = |ids: [i32; 7], x: &str| {
            let in_struct = structs(ids[1], "t", vec![number(ids[2], x), number(ids[3], "y")]);
            let element = structs(ids[5], "element", vec![number(ids[6], x)]);
            [structs(ids[0], "s", vec![in_struct]), field(ids[4], "l", DataType::List(Arc::new(element)))]
        };
        let ids = [1, 11, 12, 13, 2, 21, 22];
        let (before, now) = (columns(ids, "x"), columns(ids, "z"));
        let fit = |ids: [i32; 7], mapping: Option<&str>| {
            let written = columns(ids, "x").map(|f| (f.clone(), arrow_array::new_null_array(f.data_type(), 2)));
            let fitted = changed(&[&before, &now], mapping).fit(&file(written.to_vec()).1).unwrap();
            assert_eq!(fitted.certain, fitted.unclear.is_empty());
            let footer = fitted.footer.unwrap();
            let names: Vec<_> = footer.file_metadata().schema_descr().columns().iter().map(|c| c.name()).collect();
            (names.join(" "), fitted.unclear.join(" "))
        };
        let is = |names: &str, unclear: &str| (names.to_string(), unclear.to_string());
        // Those of the columns, and of `t` or the element, but none below.
        assert_eq!(fit([1, 11, 0, 0, 2, 21, 0], None), is("z y z", ""));
        // None for `t` and the element.
        assert_eq!(fit([1, 0, 12, 13, 2, 0, 22], None), is("z y z", ""));
        // On some of the fields of `t`. A mapping doesn't help, and one without the element's level does no harm here.
        let mapping = r#"[
            {"field-id": 1, "names": ["s"], "fields": [
                {"field-id": 11, "names": ["t"], "fields": [
                    {"field-id": 12, "names": ["x"]}, {"field-id": 13, "names": ["y"]}
                ]}
            ]},
            {"field-id": 2, "names": ["l"], "fields": [{"field-id": 22, "names": ["x"]}]}
        ]"#;
        for mapping in [None, Some(mapping)] {
            assert_eq!(fit([1, 11, 0, 13, 2, 21, 22], mapping), is("x y z", "s"));
        }
    }

    /// The forms that lists had before Parquet's specification asked for three levels, and that writers still leave:
    /// the repeated group is the element, or there is no group around it.
    #[test]
    fn a_list_in_an_older_form_has_its_fields() {
        // Two rows with one element each, whose fields have the values 1 and 2, and 3 and 4.
        let written = |list: &str| {
            let root = parse_message_type(&format!("message m {{ {list} }}")).unwrap();
            let mut writer = SerializedFileWriter::new(vec![], Arc::new(root), Arc::default()).unwrap();
            let mut group = writer.next_row_group().unwrap();
            let mut values = [[1, 2], [3, 4]].iter();
            while let Some(mut column) = group.next_column().unwrap() {
                let numbers = column.typed::<parquet::data_type::Int32Type>();
                let defined = numbers.get_descriptor().max_def_level();
                numbers.write_batch(values.next().unwrap(), Some(&[defined; 2]), Some(&[0, 0])).unwrap();
                column.close().unwrap();
            }
            group.close().unwrap();
            let bytes = Bytes::from(writer.into_inner().unwrap());
            (bytes.clone(), ParquetMetaDataReader::new().parse_and_finish(&bytes).unwrap())
        };
        let lists = |name: &str, fields: &[&str], depth: i32| {
            let inner = fields.iter().zip(100..).map(|(name, id)| number(id, name)).collect();
            let list = |t, id| DataType::List(Arc::new(field(id, "element", t)));
            field(1, name, (10..10 + depth).fold(DataType::Struct(inner), list))
        };
        let xy = "optional int32 x; optional int32 y;";
        for (form, fields, depth) in [
            (format!("optional group l (LIST) {{ repeated group array {{ {xy} }} }}"), 2, 1),
            (format!("required group l (LIST) {{ repeated group element {{ {xy} }} }}"), 2, 1),
            (format!("repeated group l {{ {xy} }}"), 2, 1),
            ("optional group l (LIST) { repeated group array { optional int32 x; } }".into(), 1, 1),
            ("optional group l (LIST) { repeated group l_tuple { optional int32 x; } }".into(), 1, 1),
            // The usual form.
            ("optional group l (LIST) { repeated group list { optional group x { optional int32 x; } } }".into(), 1, 1),
            (
                format!(
                    "optional group l (LIST) {{ repeated group array (LIST) {{ repeated group array {{ {xy} }} }} }}"
                ),
                2,
                2,
            ),
        ] {
            let (bytes, footer) = written(&form);
            let then = lists("l", &["x", "y"][..fields], depth);
            for (now, names) in [
                (then.clone(), ["x", "y"]),
                (lists("l", &["z", "y"][..fields], depth), ["z", "y"]),
                (lists("k", &["z", "y"][..fields], depth), ["z", "y"]),
            ] {
                let name = now.name().clone();
                let schemas: [&[Field]; 2] = [std::slice::from_ref(&then), &[now]];
                let schemas = if name == "l" && names == ["x", "y"] { &schemas[..1] } else { &schemas[..] };
                let fitted = changed(schemas, None).fit(&footer).unwrap();
                assert!(fitted.certain && fitted.unclear.is_empty(), "{form} as {name}, {names:?}");
                let mut column = read(&bytes, &fitted.footer.unwrap_or_else(|| footer.clone()))[name.as_str()].clone();
                while let Some(list) = column.as_any().downcast_ref::<ListArray>() {
                    column = Arc::clone(list.values());
                }
                let element = column.as_any().downcast_ref::<StructArray>().unwrap();
                assert_eq!(element.column_names(), names[..fields], "{form}");
                let values = [numbers([1, 2]), numbers([3, 4])];
                assert_eq!(element.columns(), &values[..fields], "{form}");
            }
        }
    }

    /// The names inside a column count as those of columns do: if each has meant one field only, or
    /// the name mapping says which. It makes no difference whether the columns have ids.
    #[test]
    fn names_inside_a_column_tell_its_fields() {
        fn structs(id: i32, name: &str, inner: &[(i32, &str)]) -> Field {
            field(id, name, DataType::Struct(inner.iter().map(|&(id, name)| number(id, name)).collect()))
        }
        let schemas = |then: &[(i32, &str)], now: &[(i32, &str)]| {
            [vec![structs(1, "s", then), number(2, "a")], vec![structs(1, "s", now), number(2, "b")]]
        };
        let xy: &[(i32, &str)] = &[(11, "x"), (12, "y")];
        // `None` if the column can't be told.
        let mapped = |inner: &str| format!(r#"[{{"field-id": 1, "names": ["s"], "fields": [{inner}]}}]"#);
        let swapped = r#"{"field-id": 11, "names": ["y"]}, {"field-id": 12, "names": ["x"]}"#;
        for (what, then, now, mapping, expected) in [
            ("a change elsewhere", xy, xy, None, Some(["x", "y"])),
            ("another order", xy, &[(12, "y"), (11, "x")], None, Some(["x", "y"])),
            ("a new field", xy, &[(11, "x"), (12, "y"), (13, "z")], None, Some(["x", "y"])),
            ("a dropped field", xy, &[(12, "y")], None, Some(["x", "y"])),
            ("a new name", xy, &[(11, "x"), (12, "z")], None, Some(["x", "z"])),
            // The file may be from before or after.
            ("dropped and added again", xy, &[(11, "x"), (13, "y")], None, None),
            ("swapped names", xy, &[(11, "y"), (12, "x")], None, None),
            ("swapped names, mapped", xy, &[(11, "y"), (12, "x")], Some(mapped(swapped)), Some(["x", "y"])),
            ("mapped to nothing", xy, xy, Some(mapped(r#"{"names": ["y"]}"#)), Some(["x", "y (dropped)"])),
            ("a mapping of the columns only", xy, xy, Some(mapped("")), Some(["x", "y"])),
            ("a mapping that can't be read", xy, xy, Some(mapped("1")), None),
        ] {
            let [then, now] = schemas(then, now);
            let table = changed(&[&then, &now], mapping.as_deref());
            for ids in [[1, 2], [0, 0]] {
                let written = structs(ids[0], "s", &[(0, "x"), (0, "y")]);
                let DataType::Struct(fields) = written.data_type().clone() else { unreachable!() };
                let s = StructArray::new(fields, vec![numbers([1, 2]), numbers([3, 4])], None);
                let (bytes, footer) = file(vec![(written, Arc::new(s)), (number(ids[1], "a"), numbers([5, 6]))]);
                let fitted = table.fit(&footer).unwrap();
                let told = !fitted.unclear.contains(&"s".to_string());
                assert_eq!(told, fitted.certain, "{what}, {ids:?}");
                let batch = read(&bytes, &fitted.footer.unwrap_or(footer));
                let s = batch.column(0).as_any().downcast_ref::<StructArray>().unwrap();
                assert_eq!(told.then(|| s.column_names()), expected.map(|names| names.to_vec()), "{what}, {ids:?}");
                assert_eq!(s.column(1), &numbers([3, 4]));
            }
        }
    }

    /// A name mapping can give a field several names, as it can a column.
    #[test]
    fn every_name_that_the_mapping_gives_a_field_finds_it() {
        let with = |ids: [i32; 3], names: [&str; 2]| {
            field(ids[0], "s", DataType::Struct(vec![number(ids[1], names[0]), number(ids[2], names[1])].into()))
        };
        let mapping = r#"[{"field-id": 1, "names": ["s"], "fields": [{"field-id": 11, "names": ["x", "old_x"]}]}]"#;
        let table = changed(&[&[with([1, 11, 12], ["x", "y"])]], Some(mapping));
        for id in [1, 0] {
            for (names, expected) in [
                (["x", "y"], Some(["x", "y"])),
                (["old_x", "y"], Some(["x", "y"])),
                (["y", "old_x"], Some(["y", "x"])),
                // Either can be the field.
                (["x", "old_x"], None),
            ] {
                let written = with([id, 0, 0], names);
                let nulls = arrow_array::new_null_array(written.data_type(), 2);
                let footer = file(vec![(written, nulls)]).1;
                let fitted = table.fit(&footer).unwrap();
                assert_eq!((fitted.certain, fitted.unclear.is_empty()), (expected.is_some(), expected.is_some()));
                if let Some(expected) = expected {
                    let footer = fitted.footer.unwrap_or(footer);
                    let columns = footer.file_metadata().schema_descr().columns();
                    assert_eq!(columns.iter().map(|c| c.name()).collect::<Vec<_>>(), expected, "{names:?}, {id}");
                }
            }
        }
    }

    /// A struct in a list, and one in the values of a map, whose own names differ between writers.
    #[test]
    fn names_inside_lists_and_maps_tell_their_fields() {
        let inner = |id: i32, name: &str| Fields::from(vec![number(id, name)]);
        let columns = |ids: [i32; 7], names: [&str; 4]| {
            let offsets = ListArray::from_iter_primitive::<Int32Type, _, _>([Some([Some(0)]), Some([Some(0)])]);
            let structs = |id, values| StructArray::new(inner(id, names[0]), vec![numbers(values)], None);
            let (in_list, in_map) = (structs(ids[2], [1, 2]), structs(ids[6], [3, 4]));
            let element = Arc::new(field(ids[1], names[1], in_list.data_type().clone()));
            let list = ListArray::new(element, offsets.offsets().clone(), Arc::new(in_list), None);
            let key = number(ids[4], names[2]).with_nullable(false);
            let fields = Fields::from(vec![key, field(ids[5], names[3], in_map.data_type().clone())]);
            let entries = StructArray::new(fields, vec![numbers([7, 8]), Arc::new(in_map)], None);
            let entry = Arc::new(field(0, "entries", entries.data_type().clone()).with_nullable(false));
            let map = MapArray::new(entry, offsets.offsets().clone(), entries, None, false);
            let columns: [(i32, &str, ArrayRef); 2] = [(ids[0], "l", Arc::new(list)), (ids[3], "m", Arc::new(map))];
            columns.map(|(id, name, c)| (field(id, name, c.data_type().clone()), c)).to_vec()
        };
        let schema = |name| {
            let columns = columns([1, 11, 12, 2, 21, 22, 23], [name, "element", "key", "value"]);
            columns.into_iter().map(|(field, _)| field).collect::<Vec<_>>()
        };
        let table = changed(&[&schema("x"), &schema("z")], None);
        for names in [["x", "element", "key", "value"], ["x", "item", "keys", "values"]] {
            for ids in [[1, 0, 0, 2, 0, 0, 0], [0; 7]] {
                let (bytes, footer) = file(columns(ids, names));
                let fitted = table.fit(&footer).unwrap();
                assert!(fitted.certain && fitted.unclear.is_empty(), "{names:?}, {ids:?}");
                let batch = read(&bytes, &fitted.footer.unwrap());
                let list = batch["l"].as_any().downcast_ref::<ListArray>().unwrap().values().clone();
                let map = batch["m"].as_any().downcast_ref::<MapArray>().unwrap().values().clone();
                for (structs, values) in [(list, [1, 2]), (map, [3, 4])] {
                    let structs = structs.as_any().downcast_ref::<StructArray>().unwrap();
                    assert_eq!(structs.column_by_name("z").unwrap(), &numbers(values), "{names:?}, {ids:?}");
                }
            }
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
        let mut history = history(&[&ABC, &[(1, "a"), (2, "b"), (3, "c"), (4, "d")]]);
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
