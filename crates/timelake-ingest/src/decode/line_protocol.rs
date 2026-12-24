//! `InfluxDB` line protocol: `measurement,tag=v field=1i,other="text" 1767225600000000000`.
//!
//! Tags are read as text and fields as their type, each into the column of its name. The
//! measurement goes to the column `measurement`, if there is one, and the time to `time`.
//! Written from `InfluxDB`'s public description of the format.

use std::borrow::Cow;

use super::rows::{Value, quoted};
use crate::config::EpochUnit;

/// The field that holds the measurement.
pub(super) const MEASUREMENT: &str = "measurement";

/// The lines of `body` with their numbers, without empty ones and comments. A line ends at a
/// newline outside a quoted field value.
pub(super) fn lines(body: &[u8]) -> impl Iterator<Item = (usize, &[u8])> {
    let (mut at, mut number) = (0, 0);
    std::iter::from_fn(move || {
        while at < body.len() {
            let (start, first) = (at, number);
            let end = line_end(&body[start..]).map_or(body.len(), |n| start + n);
            number += body[start..end].split(|b| *b == b'\n').count();
            at = end + 1;
            let line = body[start..end].trim_ascii();
            if !line.is_empty() && !line.starts_with(b"#") {
                return Some((first, line));
            }
        }
        None
    })
}

/// Where the first line of `rest` ends. Quotes only mean something in the fields, after the first
/// space that isn't escaped; a tag may hold one as it is.
fn line_end(rest: &[u8]) -> Option<usize> {
    let (mut escaped, mut quoted, mut in_fields) = (false, false, false);
    for (i, b) in rest.iter().enumerate() {
        match b {
            _ if escaped => escaped = false,
            b'\\' => escaped = true,
            b'"' if in_fields => quoted = !quoted,
            b' ' => in_fields = true,
            b'\n' if !quoted => return Some(i),
            _ => {}
        }
    }
    None
}

/// Calls `each` with the fields of one line, as they are read: a line can have millions. `now` (µs)
/// is the time of a line without one.
pub(super) fn fields<'a>(
    line: &'a [u8],
    unit: EpochUnit,
    now: i64,
    mut each: impl FnMut(Cow<'a, str>, Value<'a>),
) -> Result<(), String> {
    let line = std::str::from_utf8(line).map_err(|_| "not UTF-8 text")?;
    let (series, rest) = split(line, ' ', false).ok_or("not line protocol: it has no fields")?;
    let (fields, time) = split(rest.trim_start(), ' ', true).unwrap_or((rest.trim_start(), ""));
    let (measurement, tags) = split(series, ',', false).unwrap_or((series, ""));
    if measurement.is_empty() {
        return Err("not line protocol: it has no measurement".into());
    }
    each(MEASUREMENT.into(), Value::Text(unescape(measurement)));
    for tag in pieces(tags, false) {
        let (key, value) = pair(tag)?;
        each(key, Value::Text(unescape(value)));
    }
    if fields.is_empty() {
        return Err("not line protocol: it has no fields".into());
    }
    for field in pieces(fields, true) {
        let (key, value) = pair(field)?;
        each(key, typed(value).ok_or_else(|| format!("not line protocol: bad field value {:?}", quoted(value)))?);
    }
    let time = match time.trim() {
        "" => Value::Time(now.to_string().into(), EpochUnit::Micros),
        t if t.parse::<i64>().is_ok() => Value::Time(t.into(), unit),
        t => return Err(format!("not line protocol: bad time {:?}", quoted(t))),
    };
    each("time".into(), time);
    Ok(())
}

/// `text` at the first `separator` that isn't escaped, nor in quotes if `quotes` mean something.
fn split(text: &str, separator: char, quotes: bool) -> Option<(&str, &str)> {
    let (mut escaped, mut quoted) = (false, false);
    for (i, c) in text.char_indices() {
        match c {
            _ if escaped => escaped = false,
            '\\' => escaped = true,
            '"' if quotes => quoted = !quoted,
            c if c == separator && !quoted => return Some((&text[..i], &text[i + c.len_utf8()..])),
            _ => {}
        }
    }
    None
}

/// The parts of a tag set or field set.
fn pieces(mut text: &str, quotes: bool) -> impl Iterator<Item = &str> {
    std::iter::from_fn(move || {
        if text.is_empty() {
            return None;
        }
        let (piece, rest) = split(text, ',', quotes).unwrap_or((text, ""));
        text = rest;
        Some(piece)
    })
}

fn pair(text: &str) -> Result<(Cow<'_, str>, &str), String> {
    match split(text, '=', false) {
        Some((key, value)) if !key.is_empty() && !value.is_empty() => Ok((unescape(key), value)),
        _ => Err(format!("not line protocol: expected key=value, got {:?}", quoted(text))),
    }
}

/// A field value: `1.5`, `1i`, `1u`, `t`, `false` or `"text"`.
fn typed(value: &str) -> Option<Value<'_>> {
    if let Some(text) = value.strip_prefix('"') {
        return Some(Value::Text(unquote(text.strip_suffix('"')?)?));
    }
    match value {
        "t" | "T" | "true" | "True" | "TRUE" => return Some(Value::Bool(true)),
        "f" | "F" | "false" | "False" | "FALSE" => return Some(Value::Bool(false)),
        _ => {}
    }
    if let Some(integer) = value.strip_suffix(['i', 'u']) {
        integer.parse::<i128>().ok()?;
        return Some(Value::Number(integer.into()));
    }
    value.parse::<f64>().ok().filter(|n| n.is_finite())?;
    Some(Value::Number(value.into()))
}

/// Text in names and tags: a backslash escapes a comma, an equals sign or a space, and is itself
/// before anything else.
fn unescape(text: &str) -> Cow<'_, str> {
    if !text.contains('\\') {
        return text.into();
    }
    without_escapes(text, |c| matches!(c, ',' | '=' | ' ')).into()
}

/// Text between quotes, where a backslash escapes a quote or a backslash. `None` if it has a quote
/// that isn't escaped.
fn unquote(text: &str) -> Option<Cow<'_, str>> {
    if !text.contains(['\\', '"']) {
        return Some(text.into());
    }
    let mut escaped = false;
    for c in text.chars() {
        match c {
            _ if escaped => escaped = false,
            '\\' => escaped = true,
            '"' => return None,
            _ => {}
        }
    }
    (!escaped).then(|| without_escapes(text, |c| matches!(c, '"' | '\\')).into())
}

fn without_escapes(text: &str, escapes: impl Fn(char) -> bool) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        match chars.peek() {
            Some(&next) if c == '\\' && escapes(next) => {
                out.push(next);
                chars.next();
            }
            _ => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(line: &str) -> Result<Vec<(String, String)>, String> {
        let mut read = vec![];
        fields(line.as_bytes(), EpochUnit::Nanos, 5, |k, v| read.push((k.into_owned(), format!("{v:?}"))))?;
        Ok(read)
    }

    #[test]
    fn reads_tags_fields_and_time() {
        let line = r#"my\ room,site=a\,b,k\=ey=c\x t=1.5,n=3i,u=4u,ok=t,s="say \"a, b=c\" \\ d" 1767225600000000001"#;
        let expected = [
            ("measurement", r#"Text("my room")"#),
            ("site", r#"Text("a,b")"#),
            ("k=ey", r#"Text("c\\x")"#),
            ("t", r#"Number("1.5")"#),
            ("n", r#"Number("3")"#),
            ("u", r#"Number("4")"#),
            ("ok", "Bool(true)"),
            ("s", r#"Text("say \"a, b=c\" \\ d")"#),
            ("time", r#"Time("1767225600000000001", Nanos)"#),
        ];
        assert_eq!(read(line).unwrap(), expected.map(|(k, v)| (k.to_string(), v.to_string())));
        assert_eq!(read("m v=1").unwrap()[2].1, r#"Time("5", Micros)"#);
    }

    #[test]
    fn says_what_is_wrong() {
        for (line, why) in [
            ("m", "no fields"),
            (",a=b v=1", "no measurement"),
            ("m,a v=1", "expected key=value"),
            ("m v=", "expected key=value"),
            ("m v=abc", "bad field value"),
            ("m v=1.5i", "bad field value"),
            ("m v=NaN", "bad field value"),
            ("m v=\"a\"b\"", "bad field value"),
            ("m v=1 soon", "bad time"),
        ] {
            let error = read(line).unwrap_err();
            assert!(error.contains(why), "{line:?}: {error}");
        }
    }

    #[test]
    fn lines_end_outside_quotes() {
        let body = b"m v=1\n\n# comment\nm s=\"a\nb\",t=\"x\" 1\nm,tag=5\" v=2\r\nm v=3";
        let found: Vec<_> = lines(body).map(|(n, l)| (n, std::str::from_utf8(l).unwrap())).collect();
        assert_eq!(found, [(0, "m v=1"), (3, "m s=\"a\nb\",t=\"x\" 1"), (5, "m,tag=5\" v=2"), (6, "m v=3")]);
    }
}
