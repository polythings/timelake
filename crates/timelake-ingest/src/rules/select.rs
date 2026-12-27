//! Which of many selectors match a series or group. Those with exact values are looked up, so ten thousand of them cost
//! as much as one.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use serde_json::{Map, Value};
use timelake::arrow::datatypes::SchemaRef;
use timelake::arrow::error::ArrowError;
use timelake::arrow::record_batch::RecordBatch;

use super::located::{named, values_of};
use crate::config::{Match, Selector};

/// Selectors, each with the position of what it is for.
#[derive(Debug, Default)]
pub(super) struct Index {
    /// By the columns that are compared with exact values.
    buckets: HashMap<Vec<String>, HashMap<String, Vec<Entry>>>,
}

#[derive(Debug)]
struct Entry {
    of: usize,
    /// Columns with patterns.
    likes: Vec<(String, String)>,
    rank: Rank,
}

/// The greater one counts if two match.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Rank {
    is_exact: bool,
    columns: usize,
    pattern: usize,
}

/// Rows with the values of `objects` in the columns `keys` of the series key.
pub(super) fn rows_with(objects: &[&Map<String, Value>], keys: &SchemaRef) -> Result<RecordBatch, ArrowError> {
    let lines: Vec<String> = objects.iter().map(|object| Value::Object((*object).clone()).to_string()).collect();
    let columns = values_of(lines.iter().map(String::as_str), keys)?;
    RecordBatch::try_new(keys.clone(), columns)
}

/// The names of what has the values of `objects`, as [`named`] makes them of rows. For each that has no such name the
/// reason.
pub(super) fn names_with(objects: &[&Map<String, Value>], keys: &SchemaRef) -> Vec<Result<Arc<str>, String>> {
    let of = |objects: &[&Map<String, Value>]| -> Result<Vec<Arc<str>>, ArrowError> {
        let columns: Vec<usize> = (0..keys.fields().len()).collect();
        let (of_rows, names) = named(&[rows_with(objects, keys)?], &columns)?;
        Ok(of_rows.into_iter().map(|name| names[name].clone()).collect())
    };
    let unknown = |object: &Map<String, Value>| {
        let unknown = object.keys().find(|column| keys.index_of(column).is_err())?;
        let all: Vec<&str> = keys.fields().iter().map(|key| key.name().as_str()).collect();
        Some(format!("{unknown:?} isn't one of the columns that name it ({})", all.join(", ")))
    };
    let known: Vec<&Map<String, Value>> = objects.iter().filter(|o| unknown(o).is_none()).copied().collect();
    // All at once, unless one of them is wrong.
    let mut names = of(&known).ok().map(Vec::into_iter);
    let mut name = |object: &Map<String, Value>| match (unknown(object), &mut names) {
        (Some(why), _) => Err(why),
        (None, Some(names)) => names.next().ok_or_else(|| "it has no name".to_string()),
        (None, None) => {
            let one = of(&[object]).map_err(|e| e.to_string())?;
            one.into_iter().next().ok_or_else(|| "it has no name".to_string())
        }
    };
    objects.iter().map(|object| name(object)).collect()
}

/// What a name says, by column.
pub(super) fn parsed(name: &str) -> Map<String, Value> {
    serde_json::from_str(name).unwrap_or_default()
}

/// The values of `columns` in `name`, if it has all of them.
fn key(name: &Map<String, Value>, columns: &[String]) -> Option<String> {
    let mut key = String::new();
    for column in columns {
        key.push_str(&name.get(column)?.to_string());
        key.push('\n');
    }
    Some(key)
}

impl Index {
    /// Those of `selectors`, each with the position of what it is for, that can match. Also returns those that can't,
    /// with the reason.
    pub(super) fn new<'a>(
        selectors: impl IntoIterator<Item = (usize, &'a Selector)>,
        keys: &SchemaRef,
    ) -> (Self, Vec<(usize, String)>) {
        let (mut index, mut wrong, mut parts) = (Self::default(), vec![], vec![]);
        for (of, Selector(columns)) in selectors {
            let (mut exact, mut likes) = (Map::new(), vec![]);
            for (column, is) in columns {
                match is {
                    Match::Is(value) => _ = exact.insert(column.clone(), value.clone()),
                    Match::Like { like } => likes.push((column.clone(), like.clone())),
                }
            }
            if columns.is_empty() {
                wrong.push((of, "a selector without columns would match everything".into()));
            } else if let Some(Value::Null | Value::Array(_) | Value::Object(_)) =
                exact.values().find(|value| value.is_null() || value.is_array() || value.is_object())
            {
                wrong.push((of, "a column is compared with a text, a number, true, false, or {\"like\": …}".into()));
            } else if let Some((column, _)) = likes.iter().find(|(column, _)| keys.index_of(column).is_err()) {
                wrong.push((of, format!("{column:?} isn't one of the columns that name it")));
            } else {
                parts.push((of, exact, likes));
            }
        }
        let names = names_with(&parts.iter().map(|(_, exact, _)| exact).collect::<Vec<_>>(), keys);
        for ((of, exact, likes), name) in parts.iter().zip(names) {
            let columns: Vec<String> = exact.keys().cloned().collect::<BTreeSet<_>>().into_iter().collect();
            let key = name.and_then(|name| key(&parsed(&name), &columns).ok_or_else(|| "it has no name".into()));
            match key {
                Ok(key) => {
                    let pattern = likes.iter().map(|(_, like)| like.chars().count()).sum();
                    let rank = Rank { is_exact: likes.is_empty(), columns: columns.len() + likes.len(), pattern };
                    let entry = Entry { of: *of, likes: likes.clone(), rank };
                    index.buckets.entry(columns).or_default().entry(key).or_default().push(entry);
                }
                Err(why) => wrong.push((*of, why)),
            }
        }
        (index, wrong)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.buckets.is_empty()
    }

    /// What the selectors are for that match the series or group with this [`parsed`] name.
    pub(super) fn find<'a>(&'a self, name: &'a Map<String, Value>) -> impl Iterator<Item = (usize, Rank)> + 'a {
        let entries = self.buckets.iter().filter_map(|(columns, by_key)| by_key.get(&key(name, columns)?)).flatten();
        entries
            .filter(|entry| {
                entry.likes.iter().all(|(column, pattern)| match name.get(column) {
                    Some(Value::String(text)) => like(text, pattern),
                    Some(value) => like(&value.to_string(), pattern),
                    None => false,
                })
            })
            .map(|entry| (entry.of, entry.rank))
    }
}

/// Whether `text` is like `pattern`, in which `%` stands for any text, `_` for one character, and `\` takes the meaning
/// of the character after it away.
fn like(text: &str, pattern: &str) -> bool {
    enum Part {
        Any,
        One,
        Is(char),
    }
    let mut parts = vec![];
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        parts.push(match c {
            '%' => Part::Any,
            '_' => Part::One,
            '\\' => Part::Is(chars.next().unwrap_or('\\')),
            c => Part::Is(c),
        });
    }
    let text: Vec<char> = text.chars().collect();
    let (mut t, mut p) = (0, 0);
    // Where to go on if the text doesn't match: after the last `%`, with one more character for it.
    let mut again = None;
    while t < text.len() {
        match parts.get(p) {
            Some(Part::Any) => {
                again = Some((p + 1, t));
                p += 1;
                continue;
            }
            Some(Part::One) => {}
            Some(Part::Is(c)) if *c == text[t] => {}
            _ => {
                let Some((after, from)) = again else { return false };
                again = Some((after, from + 1));
                (p, t) = (after, from + 1);
                continue;
            }
        }
        (t, p) = (t + 1, p + 1);
    }
    parts[p..].iter().all(|part| matches!(part, Part::Any))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn patterns_are_those_of_sql() {
        for (text, pattern, expected) in [
            ("t-17", "t-%", true),
            ("t-17", "%17", true),
            ("t-17", "t_17", true),
            ("t-17", "t-_", false),
            ("t-17", "%-%7", true),
            ("aab", "%ab", true),
            ("abab", "%ab_", false),
            ("", "%", true),
            ("", "_", false),
            ("a", "", false),
            ("50%", "50\\%", true),
            ("500", "50\\%", false),
            ("ß-1", "_-1", true),
        ] {
            assert_eq!(like(text, pattern), expected, "{text} like {pattern}");
        }
    }

    fn found(selectors: &str, keys: &str, name: &str) -> (Vec<usize>, Vec<(usize, String)>) {
        let selectors: Vec<Selector> = serde_json::from_str(selectors).unwrap();
        let (index, wrong) = Index::new(selectors.iter().enumerate(), &timelake::parse_schema(keys).unwrap());
        let name = parsed(name);
        let mut found: Vec<_> = index.find(&name).map(|(of, rank)| (rank, of)).collect();
        found.sort_unstable_by(|a, b| b.cmp(a));
        (found.into_iter().map(|(_, of)| of).collect(), wrong)
    }

    #[test]
    fn exact_values_come_before_patterns() {
        let selectors = r#"[{"device": {"like": "%"}}, {"device": {"like": "p-1%"}}, {"device": "p-17"},
            {"site": "a", "device": "p-17"}, {"site": "b", "device": "p-17"}, {"site": "a"},
            {"site": "a", "device": {"like": "p%"}}]"#;
        let (found, wrong) = found(selectors, "site:string, device:string", r#"{"site":"a","device":"p-17"}"#);
        assert_eq!((found, wrong), (vec![3, 5, 2, 6, 1, 0], vec![]));
    }

    /// The name of a group has only the columns that its series have in common.
    #[test]
    fn a_column_that_a_name_does_not_have_matches_nothing() {
        let selectors = r#"[{"site": "a"}, {"site": "a", "device": "p"}, {"device": {"like": "%"}}]"#;
        assert_eq!(found(selectors, "site:string, device:string", r#"{"site":"a"}"#).0, [0]);
    }

    /// A value is what the column makes of it, and one that can't be in it is wrong by itself.
    #[test]
    fn values_have_the_types_of_the_columns() {
        let selectors = r#"[{"n": 17}, {"n": "x"}, {"n": null}, {"m": 1}, {}, {"n": {"like": "1%"}}, {"at": "2026-01-01T00:00:00Z"}]"#;
        let (found, wrong) = found(selectors, "n:int, at:timestamptz", r#"{"n":17,"at":"2026-01-01T00:00:00Z"}"#);
        assert_eq!(wrong.iter().map(|(of, _)| *of).collect::<Vec<_>>(), [2, 4, 1, 3], "{wrong:?}");
        assert_eq!(found.len(), 3, "{found:?}");
    }
}
