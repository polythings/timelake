//! `InfluxDB` line protocol: `measurement,tag=v field=1i,other="text" 1767225600000000000`.
//!
//! Tags are read as text and fields as their type, each into the column of its name. The
//! measurement goes to the column `measurement`, and the time to `time`. Lines of one point are
//! joined in [`points`](super::points).
//! Written from `InfluxDB`'s public description of the format.

use std::borrow::Cow;

use super::rows::{Value, quoted};
use crate::config::EpochUnit;

/// The lines of `body` with their numbers, without empty ones and comments. A line ends at a
/// newline outside a quoted field value, a comment at any.
pub(super) fn lines(body: &[u8]) -> impl Iterator<Item = (usize, &[u8])> {
    let (mut rest, mut number) = (body, 0);
    let newlines = |text: &[u8]| text.split(|b| *b == b'\n').count() - 1;
    std::iter::from_fn(move || {
        loop {
            // Also the newline of the line before.
            let blank = rest.len() - rest.trim_ascii_start().len();
            number += newlines(&rest[..blank]);
            rest = &rest[blank..];
            let end = match rest.first()? {
                b'#' => newline(rest),
                _ => line_end(rest),
            };
            let (first, line) = (number, &rest[..end]);
            number += newlines(line);
            rest = &rest[end..];
            if !line.starts_with(b"#") {
                return Some((first, line.trim_ascii_end()));
            }
        }
    })
}

/// Where the first newline of `text` is, or its end.
fn newline(text: &[u8]) -> usize {
    text.iter().position(|b| *b == b'\n').unwrap_or(text.len())
}

/// Where the first line of `rest` ends. Only a text among the fields can have a newline. Quotes mean
/// nothing before the fields: a tag may hold one as it is.
fn line_end(rest: &[u8]) -> usize {
    let first = newline(rest);
    let mut escaped = false;
    let space = rest[..first].iter().position(|b| {
        let ends = *b == b' ' && !escaped;
        escaped = *b == b'\\' && !escaped;
        ends
    });
    let Some(fields) = space else { return first };
    let (mut escaped, mut at, mut begun) = (false, At::Name, false);
    for (i, b) in rest.iter().enumerate().skip(fields) {
        let c = if escaped { ESCAPED } else { char::from(*b) };
        escaped = c == '\\';
        match b {
            _ if at == At::Text => {}
            b'\n' => return i,
            // The time follows, if anything.
            b' ' if begun && c == ' ' => return i + newline(&rest[i..]),
            _ => {}
        }
        begun |= !matches!(b, b' ' | b'\t');
        at = at.after(c);
    }
    rest.len()
}

/// A place in a set of fields. A quote begins a text only where a value begins: elsewhere it is a part of
/// a name, or a mistake that belongs to this line alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum At {
    Name,
    ValueStart,
    Value,
    Text,
}

/// What an escaped character is to [`At::after`]: one without a meaning.
const ESCAPED: char = 'x';

impl At {
    fn after(self, c: char) -> Self {
        match (self, c) {
            (Self::Text, '"') => Self::Value,
            (Self::Text, _) | (Self::ValueStart, '"') => Self::Text,
            (Self::Name, '=') => Self::ValueStart,
            (Self::Name, _) | (_, ',') => Self::Name,
            _ => Self::Value,
        }
    }
}

/// What a value is in its line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Part {
    Tag,
    Field,
    Time,
}

/// Calls `each` with the tags, the fields, and the time of one line, as they are read: a line can have
/// millions. Returns the measurement. `now` (µs) is the time of a line without one.
pub(super) fn fields<'a>(
    line: &'a [u8],
    unit: EpochUnit,
    now: i64,
    mut each: impl FnMut(Part, Cow<'a, str>, Value<'a>),
) -> Result<Cow<'a, str>, String> {
    let line = std::str::from_utf8(line).map_err(|_| "not UTF-8 text")?;
    let (series, rest) = split(line, ' ', false).ok_or("not line protocol: it has no fields")?;
    let rest = rest.trim_start_matches([' ', '\t']);
    let (fields, time) = split(rest, ' ', true).unwrap_or((rest, ""));
    let (measurement, tags) = split(series, ',', false).unwrap_or((series, ""));
    if measurement.is_empty() {
        return Err("not line protocol: it has no measurement".into());
    }
    for tag in pieces(tags, false) {
        let (key, value) = pair(tag)?;
        each(Part::Tag, key, Value::Text(unescape(value)));
    }
    if fields.is_empty() {
        return Err("not line protocol: it has no fields".into());
    }
    for field in pieces(fields, true) {
        let (key, value) = pair(field)?;
        each(Part::Field, key, typed(value).ok_or_else(|| bad_value(value))?);
    }
    let time = match time.trim() {
        "" => Value::Time(now.to_string().into(), EpochUnit::Micros),
        t if t.parse::<i64>().is_ok() => Value::Time(t.into(), unit),
        t => return Err(format!("not line protocol: bad time {:?}", quoted(t))),
    };
    each(Part::Time, "time".into(), time);
    Ok(unescape(measurement))
}

fn bad_value(value: &str) -> String {
    let why = format!("not line protocol: bad field value {:?}", quoted(value));
    if !value.contains('"') {
        return why;
    }
    // Such a text can have taken all lines after it.
    format!("{why}: the quote at the end of a text is missing, or one inside has no backslash")
}

/// `text` at the first `separator` that isn't escaped, nor in a text if these are `fields`.
fn split(text: &str, separator: char, fields: bool) -> Option<(&str, &str)> {
    let (mut escaped, mut at) = (false, At::Name);
    for (i, c) in text.char_indices() {
        let c = if escaped { ESCAPED } else { c };
        escaped = c == '\\';
        if c == separator && !(fields && at == At::Text) {
            return Some((&text[..i], &text[i + c.len_utf8()..]));
        }
        at = at.after(c);
    }
    None
}

/// The parts of a tag set or field set.
fn pieces(mut text: &str, fields: bool) -> impl Iterator<Item = &str> {
    std::iter::from_fn(move || {
        if text.is_empty() {
            return None;
        }
        let (piece, rest) = split(text, ',', fields).unwrap_or((text, ""));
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
    use std::fmt::Write as _;

    use rand::rngs::StdRng;
    use rand::seq::IndexedRandom;
    use rand::{RngExt, SeedableRng};

    use super::*;

    fn read(line: &str) -> Result<Vec<(String, String)>, String> {
        let mut read = vec![];
        let each = |_, k: Cow<'_, str>, v| read.push((k.into(), format!("{v:?}")));
        let measurement = fields(line.as_bytes(), EpochUnit::Nanos, 5, each)?;
        read.push(("measurement".into(), measurement.into()));
        Ok(read)
    }

    #[test]
    fn reads_tags_fields_and_time() {
        let line = r#"my\ room,site=a\,b,k\=ey=c\x t=1.5,n=3i,u=4u,ok=t,s="say \"a, b=c\" \\ d" 1767225600000000001"#;
        let expected = [
            ("site", r#"Text("a,b")"#),
            ("k=ey", r#"Text("c\\x")"#),
            ("t", r#"Number("1.5")"#),
            ("n", r#"Number("3")"#),
            ("u", r#"Number("4")"#),
            ("ok", "Bool(true)"),
            ("s", r#"Text("say \"a, b=c\" \\ d")"#),
            ("time", r#"Time("1767225600000000001", Nanos)"#),
            ("measurement", "my room"),
        ];
        assert_eq!(read(line).unwrap(), expected.map(|(k, v)| (k.to_string(), v.to_string())));
        assert_eq!(read("m v=1").unwrap()[1].1, r#"Time("5", Micros)"#);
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
            ("m v=\"a\"b\"", "one inside has no backslash"),
            ("m v=\"a\nm v=1", "the quote at the end of a text is missing"),
            ("m v=1 soon", "bad time"),
        ] {
            let error = read(line).unwrap_err();
            assert!(error.contains(why), "{line:?}: {error}");
        }
    }

    fn found(body: &str) -> Vec<(usize, &str)> {
        lines(body.as_bytes()).map(|(n, line)| (n, std::str::from_utf8(line).unwrap())).collect()
    }

    #[test]
    fn lines_end_outside_quotes() {
        let body = "m v=1\n\n# comment\nm s=\"a\nb\",t=\"x\" 1\nm,tag=5\" v=2\r\nm v=3";
        assert_eq!(found(body), [(0, "m v=1"), (3, "m s=\"a\nb\",t=\"x\" 1"), (5, "m,tag=5\" v=2"), (6, "m v=3")]);
    }

    /// What a line has in it may be wrong, but the next one is still a line.
    #[test]
    fn a_line_does_not_take_the_next_one_with_it() {
        for first in [
            "# the 5\" pipe",
            "# size=\"5 inch",
            "  # a \"b c",
            "# from C:\\data\\",
            "\t#",
            " m,size=5\" v=1",
            "m,dir=C:\\data\\",
            "m v=1,dir=C:\\",
            "m v=1 5\"",
            "m  v=1 \"",
            "m v=5\"",
            "m v=1,5\"=2",
            "m v=\"a\"b\"",
            "m v=a=\"b",
            "\"",
            "m",
            "\\",
        ] {
            let body = format!("{first}\nm v=2\r\n m v=3 \n");
            let mut expected = vec![(0, first.trim()), (1, "m v=2"), (2, "m v=3")];
            expected.retain(|(_, line)| !line.starts_with('#'));
            assert_eq!(found(&body), expected);
        }
        // This can't be told from a text with newlines in it.
        assert_eq!(found("m s=\"abc\nm v=2"), [(0, "m s=\"abc\nm v=2")]);
    }

    /// A name, or the value of a tag, and how it is written. No backslash is before a character that it
    /// would escape, since nothing tells the two apart.
    fn name(rng: &mut StdRng) -> (String, String) {
        let mut text = String::from("a");
        for _ in 0..rng.random_range(0..6) {
            text.push_str(["\"", "\\n", "\\\\t", ",", "=", " ", "#", "é", "b"].choose(rng).unwrap());
        }
        let written = text.replace(',', "\\,").replace('=', "\\=").replace(' ', "\\ ");
        (text, written)
    }

    /// A text of a field, and how it is written.
    fn text(rng: &mut StdRng) -> (String, String) {
        let parts = ["\"", "\\", ",", "=", " ", "#", "\n", "\nm v=1", "\r\n# ", "é"];
        let text: String = (0..rng.random_range(0..8)).map(|_| *parts.choose(rng).unwrap()).collect();
        let written = format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""));
        (text, written)
    }

    /// Whatever is in the lines and between them, each comes out once, and with what was put in.
    #[test]
    fn every_line_comes_back() {
        let mut rng = StdRng::seed_from_u64(54);
        let blanks = ["", " ", "\t", "\r", "# 5\" pipe", "# size=\"5", " # C:\\", "#\"\\\"", "# m v=1"];
        for _ in 0..3_000 {
            let (mut body, mut expected, mut number) = (String::new(), vec![], 0);
            for _ in 0..rng.random_range(1..8) {
                if rng.random_bool(0.4) {
                    body.push_str(blanks.choose(&mut rng).unwrap());
                } else {
                    let (measurement, mut line) = name(&mut rng);
                    let mut pairs = vec![];
                    for i in 0..rng.random_range(0..3) {
                        let ((key, written_key), (value, written)) = (name(&mut rng), name(&mut rng));
                        write!(line, ",{i}{written_key}={written}").unwrap();
                        pairs.push((format!("{i}{key}"), format!("{:?}", Value::Text(value.into()))));
                    }
                    line += [" ", "  "].choose(&mut rng).unwrap();
                    for i in 0..rng.random_range(1..3) {
                        let ((key, written_key), (value, written)) = (name(&mut rng), text(&mut rng));
                        let comma = if i == 0 { "" } else { "," };
                        write!(line, "{comma}{i}{written_key}={written}").unwrap();
                        pairs.push((format!("{i}{key}"), format!("{:?}", Value::Text(value.into()))));
                    }
                    line += " 7";
                    pairs.push(("time".into(), format!("{:?}", Value::Time("7".into(), EpochUnit::Nanos))));
                    pairs.push(("measurement".into(), measurement));
                    body.push_str(["", " "].choose(&mut rng).unwrap());
                    body.push_str(&line);
                    expected.push((number, line, pairs));
                }
                body.push_str(["\n", "\r\n", " \n"].choose(&mut rng).unwrap());
                number = body.matches('\n').count();
            }
            let found: Vec<_> =
                found(&body).into_iter().map(|(n, line)| (n, line.to_string(), read(line).unwrap())).collect();
            assert_eq!(found, expected, "{body}");
        }
    }
}
