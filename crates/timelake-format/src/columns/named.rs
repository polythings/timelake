//! What names mean in a data file without field ids, and the ids that the fields inside its columns
//! get by them.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_schema::{DataType, FieldRef};
use parquet::errors::ParquetError;
use parquet::schema::types::TypePtr;
use serde_json::Value;

use super::{FieldIndex, entries, field_id, holds_struct, inside, node_id, with_entries, with_fields, with_name};
use crate::keys::PastColumn;

/// The id of a field that isn't in the table: Iceberg's count up from 1.
const NOT_IN_TABLE: i32 = -1;

/// A column, or a field inside one, and the names it goes by in files.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Named {
    /// `None` for names that belong to nothing in the table.
    pub id: Option<i32>,
    pub names: Vec<String>,
    /// The fields inside it: those of a struct, the element of a list, or the key and value of a map.
    pub inside: Vec<Self>,
}

impl Named {
    /// The columns in a name mapping ([`super::NAME_MAPPING`]); `None` if it can't be read.
    pub(super) fn from_mapping(json: &str) -> Option<Vec<Self>> {
        Self::read_all(&serde_json::from_str(json).ok()?)
    }

    fn read_all(mapping: &Value) -> Option<Vec<Self>> {
        mapping.as_array()?.iter().map(Self::read).collect()
    }

    fn read(field: &Value) -> Option<Self> {
        let id = match field.get("field-id") {
            Some(id) => Some(i32::try_from(id.as_i64()?).ok()?),
            None => None,
        };
        let names = field.get("names")?.as_array()?.iter().map(|n| Some(n.as_str()?.to_string()));
        let inside = field.get("fields").filter(|f| !f.is_null()).map_or(Some(vec![]), Self::read_all)?;
        Some(Self { id, names: names.collect::<Option<_>>()?, inside })
    }

    /// The names that `columns` have had, which are those of several schemas.
    pub(super) fn past(columns: &[&PastColumn]) -> Vec<Self> {
        let mut by_id: BTreeMap<i32, Vec<&PastColumn>> = BTreeMap::new();
        for column in columns {
            by_id.entry(column.id).or_default().push(*column);
        }
        let named = |(id, then): (i32, Vec<&PastColumn>)| {
            let names: BTreeSet<_> = then.iter().map(|c| c.name.clone()).collect();
            let inside: Vec<_> = then.into_iter().flat_map(|c| &c.inside).collect();
            Self { id: Some(id), names: names.into_iter().collect(), inside: Self::past(&inside) }
        };
        by_id.into_iter().map(named).collect()
    }

    /// `columns` with a name `mapping`, which decides about the names it has. A field that it lists without a name is
    /// in no file, so it loses those it had.
    pub(super) fn with_mapping(mut columns: Vec<Self>, mapping: &[Self]) -> Vec<Self> {
        for column in &mut columns {
            column.names.retain(|name| !mapping.iter().any(|m| m.names.contains(name)));
        }
        for mapped in mapping {
            match columns.iter_mut().find(|c| c.id.is_some() && c.id == mapped.id) {
                Some(column) => {
                    if mapped.names.is_empty() {
                        column.names.clear();
                    }
                    column.names.extend_from_slice(&mapped.names);
                    column.inside = Self::with_mapping(std::mem::take(&mut column.inside), &mapped.inside);
                }
                None => columns.push(mapped.clone()),
            }
        }
        columns
    }
}

/// Gives the fields inside the columns of a file the ids that their names stand for.
#[derive(Clone, Copy, Debug)]
pub(super) struct Naming {
    /// Whether a name that no field has had is no field of the table. If not, it can be any of them.
    pub names_known: bool,
}

impl Naming {
    /// `node`, which is `table`'s column in a file, with ids for the fields inside it whose names tell them. Each struct
    /// goes by its own fields: if one of them has an id, the names don't count. Unchanged where the file has another
    /// shape than the table.
    pub(super) fn with_ids(self, node: &TypePtr, table: &DataType, names: &[Named]) -> Result<TypePtr, ParquetError> {
        if !holds_struct(table) || !node.is_group() {
            return Ok(Arc::clone(node));
        }
        if let DataType::Struct(fields) = table {
            let (nodes, fields) = (node.get_fields(), FieldIndex::new(fields));
            let by_id = nodes.iter().any(|n| node_id(n).is_some());
            let with_id = |n: &TypePtr| if by_id { Ok(Arc::clone(n)) } else { self.named(n, names) };
            let with_ids = |n: &TypePtr| self.inside(&with_id(n)?, &fields, names);
            let new: Vec<_> = nodes.iter().map(with_ids).collect::<Result<_, ParquetError>>()?;
            return if same(nodes, &new) { Ok(Arc::clone(node)) } else { with_fields(node, new).map(Arc::new) };
        }
        // The element of a list, or the key and value of a map, are known by their place in the file.
        let (nodes, fields) = (inside(node, table), entries(table));
        if nodes.len() != fields.len() {
            return Ok(Arc::clone(node));
        }
        // A mapping that names anything else here has left out a level, so it doesn't tell what is below.
        let is_entry = |n: &Named| n.id.is_some() && fields.iter().any(|f| field_id(f) == n.id);
        let (naming, names) =
            if names.iter().all(is_entry) { (self, names) } else { (Self { names_known: false }, &[][..]) };
        let with_ids = |(node, field): (&TypePtr, &FieldRef)| {
            naming.with_ids(node, field.data_type(), inside_of(names, field_id(field)))
        };
        let new: Vec<_> = nodes.iter().zip(fields).map(with_ids).collect::<Result<_, _>>()?;
        if same(nodes, &new) { Ok(Arc::clone(node)) } else { with_entries(node, table, new).map(Arc::new) }
    }

    /// `node`, a field of a struct in a file, with the id that its name stands for. Without one if that can be several.
    fn named(self, node: &TypePtr, names: &[Named]) -> Result<TypePtr, ParquetError> {
        let mut found = names.iter().filter(|n| n.names.iter().any(|name| name == node.name()));
        let (named, another) = (found.next(), found.next());
        if another.is_some() || (named.is_none() && !self.names_known) {
            return Ok(Arc::clone(node));
        }
        let id = named.and_then(|n| n.id).unwrap_or(NOT_IN_TABLE);
        with_name(node, node.name(), Some(id)).map(Arc::new)
    }

    /// `node`, a field of a struct in a file, with ids inside it if it is one of `fields`.
    fn inside(self, node: &TypePtr, fields: &FieldIndex, names: &[Named]) -> Result<TypePtr, ParquetError> {
        let id = node_id(node);
        match fields.find(id) {
            Some(field) => self.with_ids(node, field.data_type(), inside_of(names, id)),
            None => Ok(Arc::clone(node)),
        }
    }
}

/// What `names` say about the fields inside the one with `id`.
fn inside_of(names: &[Named], id: Option<i32>) -> &[Named] {
    names.iter().find(|n| n.id.is_some() && n.id == id).map_or(&[], |n| &n.inside)
}

fn same(nodes: &[TypePtr], new: &[TypePtr]) -> bool {
    nodes.iter().zip(new).all(|(a, b)| Arc::ptr_eq(a, b))
}
