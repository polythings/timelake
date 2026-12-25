//! JSON messages whose records are inside: in an envelope that another service put around them, or in an
//! array, next to the fields that all of them share.

use std::borrow::Cow;
use std::fmt;
use std::io::Read as _;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::de::{Deserializer as _, MapAccess, Visitor};
use serde_json::value::RawValue;

use super::original::{items, lines};
use super::rows::{Layout, Text, Value, quoted};
use crate::compression;
use crate::config::{Compression, ContentEncoding, DecodeConfig, EnvelopeConfig};
use crate::error::{Error, Result};
use crate::memory::{Budget, Limited};
use crate::payload::Payload;

/// Where the records of a JSON message are.
#[derive(Clone, Debug)]
pub(super) struct Nesting {
    envelope: Option<EnvelopeConfig>,
    /// `decode.records`.
    records: Option<String>,
    /// Bytes the message in an envelope may have.
    limit: usize,
}

/// A record that was found in a message.
pub(super) struct Found<'f> {
    /// The record, or where none was found, what was looked through.
    pub text: &'f [u8],
    /// How to read it, or why it can't be.
    pub layout: Result<&'f Layout, String>,
    /// The objects it is in, the outermost first.
    around: &'f [Around<'f>],
}

/// An object that has a record in one of its fields.
#[derive(Clone)]
struct Around<'a> {
    field: &'a str,
    /// Whether the record is in an array there.
    listed: bool,
    others: Vec<Other<'a>>,
}

/// A field that belongs to the records next to it.
type Other<'a> = (Cow<'a, str>, &'a RawValue);

impl Found<'_> {
    /// The record as if it had come alone, with everything that is around it: read again, it makes the
    /// same row.
    pub(super) fn alone(&self) -> Vec<u8> {
        let mut text = vec![];
        for Around { field, listed, others } in self.around {
            text.push(b'{');
            for (name, value) in others {
                push_name(&mut text, name);
                text.extend_from_slice(value.get().as_bytes());
                text.push(b',');
            }
            push_name(&mut text, field);
            text.extend_from_slice(if *listed { b"[" } else { b"" });
        }
        text.extend_from_slice(self.text);
        for Around { listed, .. } in self.around.iter().rev() {
            text.extend_from_slice(if *listed { b"]}" } else { b"}" });
        }
        text
    }
}

fn push_name(text: &mut Vec<u8>, name: &str) {
    text.extend_from_slice(serde_json::Value::from(name).to_string().as_bytes());
    text.push(b':');
}

impl Nesting {
    pub(super) fn new(input: &str, config: &DecodeConfig, limit: usize) -> Result<Self> {
        let DecodeConfig { envelope, records, .. } = config;
        for (key, field) in [("envelope.field", envelope.as_ref().map(|e| &e.field)), ("records", records.as_ref())] {
            if field.is_some_and(String::is_empty) {
                return Err(Error::config(format!("input {input:?}: decode.{key}: must not be empty")));
            }
        }
        Ok(Self { envelope: envelope.clone(), records: records.clone(), limit })
    }

    /// Calls `each` with the records of a JSON message and their positions. Errs if it is an array that
    /// can't be read to its end, maybe after some of its records.
    pub(super) fn records(
        &self,
        message: &Payload,
        layout: &Layout,
        each: &mut dyn FnMut(usize, Found<'_>),
    ) -> Result<(), String> {
        let mut position = 0;
        let mut item = |n: usize, text: &[u8]| {
            if self.envelope.is_none() && self.records.is_none() {
                return each(n, Found { text, layout: Ok(layout), around: &[] });
            }
            // An item can have several records, so its own position isn't theirs.
            self.open(text, layout, &mut |found| {
                each(position, found);
                position += 1;
            });
        };
        match message {
            Payload::Json(body) => items(body, item)?,
            Payload::Ndjson(body) => lines(body).for_each(|(n, line)| item(n, line)),
            _ => {}
        }
        Ok(())
    }

    /// Calls `each` with the records in the JSON object `text`.
    fn open(&self, text: &[u8], layout: &Layout, each: &mut dyn FnMut(Found<'_>)) {
        let Some(envelope) = &self.envelope else { return self.list(text, layout, None, each) };
        let field = &envelope.field;
        let opened = taken_apart(text, field).and_then(|(message, others)| {
            let message = message.ok_or_else(|| format!("the envelope has no field {field:?}"))?;
            let message = self.unpacked(envelope, message);
            Ok((message.map_err(|why| format!("the envelope's field {field:?} {why}"))?, others))
        });
        let (message, others) = match opened {
            Ok(opened) => opened,
            Err(reason) => return each(Found { text, layout: Err(reason), around: &[] }),
        };
        let read = layout.with(others.iter().map(|(name, value)| (&**name, Value::read(value))));
        let around = Around { field, listed: false, others };
        // It was looked through once already, so the array can be read to its end.
        let _ = items(&message, |_, item| match &read {
            Ok(layout) => self.list(item, layout, Some(&around), each),
            Err(reason) => {
                each(Found { text: item, layout: Err(reason.clone()), around: std::slice::from_ref(&around) })
            }
        });
    }

    /// Calls `each` with the records in the JSON object `text`, which is in `envelope`.
    fn list(&self, text: &[u8], layout: &Layout, envelope: Option<&Around<'_>>, each: &mut dyn FnMut(Found<'_>)) {
        let mut around: Vec<_> = envelope.cloned().into_iter().collect();
        let alone = |layout| Found { text, layout, around: envelope.map_or(&[], std::slice::from_ref) };
        let Some(field) = &self.records else { return each(alone(Ok(layout))) };
        let (records, others) = match taken_apart(text, field) {
            Ok((Some(records), others)) => (records.get(), others),
            Ok((None, _)) => return each(alone(Ok(layout))),
            Err(reason) => return each(alone(Err(reason))),
        };
        if records == "null" {
            // How some programs write an empty list.
            return;
        }
        if !records.starts_with('[') {
            return each(alone(Err(format!("field {field:?} isn't an array of records"))));
        }
        let read = layout.with(others.iter().map(|(name, value)| (&**name, Value::read(value))));
        around.push(Around { field, listed: true, others });
        // It was looked through with the object it is in.
        let _ = items(records.as_bytes(), |_, text| {
            each(Found { text, layout: read.as_ref().map_err(String::clone), around: &around });
        });
    }

    /// The message in an envelope, which is a JSON text.
    fn unpacked<'a>(&self, envelope: &EnvelopeConfig, message: &'a RawValue) -> Result<Cow<'a, [u8]>, String> {
        let text = match message.get().as_bytes().first() {
            Some(b'"') => {
                serde_json::from_str::<Text<'a>>(message.get()).map_err(|e| format!("isn't JSON text: {e}"))?.0
            }
            Some(b'{' | b'[') => return Ok(message.get().as_bytes().into()),
            _ => return Err("isn't a text or an object".into()),
        };
        let packed = match envelope.encoding {
            ContentEncoding::Base64 => BASE64.decode(&*text).map_err(|e| format!("isn't base64: {e}"))?,
            ContentEncoding::Text => text.into_owned().into_bytes(),
        };
        let message = if envelope.compression == Compression::None {
            packed
        } else {
            let mut budget = Budget::new(self.limit);
            let mut out = Limited::new(&mut budget);
            let read =
                compression::reader(envelope.compression, &packed).and_then(|mut r| std::io::copy(&mut r, &mut out));
            match (read, out.over) {
                (Ok(_), _) => out.text,
                (Err(_), Some(why)) => return Err(format!("can't be decompressed: {why}")),
                (Err(e), None) => return Err(format!("can't be decompressed: {e}")),
            }
        };
        serde_json::from_slice::<&RawValue>(&message).map_err(|e| format!("doesn't have JSON in it: {e}"))?;
        Ok(message.into())
    }
}

/// The value of `field` in the JSON object `text`, and the other fields.
fn taken_apart<'a>(text: &'a [u8], field: &str) -> Result<(Option<&'a RawValue>, Vec<Other<'a>>), String> {
    struct Parts<'f>(&'f str);

    impl<'de> Visitor<'de> for Parts<'_> {
        type Value = (Vec<&'de RawValue>, Vec<Other<'de>>);

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a JSON object")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let (mut found, mut others) = (vec![], vec![]);
            while let Some((Text(name), value)) = map.next_entry::<Text<'de>, &'de RawValue>()? {
                if name == self.0 { found.push(value) } else { others.push((name, value)) }
            }
            Ok((found, others))
        }
    }

    let text = std::str::from_utf8(text).map_err(|_| "not UTF-8 text")?;
    let mut json = serde_json::Deserializer::from_str(text);
    let parts = json.deserialize_map(Parts(field)).and_then(|parts| json.end().map(|()| parts));
    let (found, others) = parts.map_err(|e| format!("not a JSON object: {e}"))?;
    match found[..] {
        [] => Ok((None, others)),
        [value] => Ok((Some(value), others)),
        _ => Err(format!("field {:?} is given twice", quoted(field))),
    }
}
