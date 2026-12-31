//! Messages whose records are inside: compressed as a whole, in an envelope that another service put around them, or in
//! an array, next to the fields that all of them share.

use std::borrow::Cow;
use std::cell::OnceCell;
use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::de::{Deserializer as _, MapAccess, Visitor};
use serde_json::value::RawValue;

use super::original::{items, lines};
use super::rows::{Layout, Text, Value, quoted};
use crate::compression;
use crate::config::{Compression, ContentEncoding, DecodeConfig, EnvelopeConfig};
use crate::error::{Error, Result};
use crate::memory::Budget;
use crate::payload::Payload;

/// Where the records of a message are.
#[derive(Clone, Debug)]
pub(super) struct Nesting {
    /// `decode.compression`.
    compression: Compression,
    envelope: Option<EnvelopeConfig>,
    /// `decode.records`.
    records: Option<String>,
}

/// A record that was found in a message.
pub(super) struct Found<'f> {
    /// The record, or where none was found, what was looked through.
    pub text: &'f [u8],
    /// How to read it, or why it can't be. That is a copy of all values around it, so it is made for the first
    /// record that needs it.
    layout: &'f dyn Fn() -> Result<&'f Layout, String>,
    /// The objects it is in, the outermost first.
    around: &'f [&'f Around<'f>],
}

/// An object that has a record in one of its fields.
struct Around<'a> {
    field: &'a str,
    /// Whether the record is in an array there.
    listed: bool,
    others: Vec<Other<'a>>,
}

/// A field that belongs to the records next to it.
type Other<'a> = (Cow<'a, str>, &'a RawValue);

impl<'f> Found<'f> {
    pub(super) fn layout(&self) -> Result<&'f Layout, String> {
        (self.layout)()
    }

    /// The record as if it had come alone, with everything that is around it: read again, it makes the
    /// same row.
    pub(super) fn alone(&self) -> Vec<u8> {
        // Nearly: names can take a few bytes more or less than they did.
        let others = self.around.iter().flat_map(|around| &around.others);
        let size: usize = others.map(|(name, value)| name.len() + value.get().len() + 4).sum();
        let mut text = Vec::with_capacity(size + self.text.len() + 64);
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
    pub(super) fn new(input: &str, config: &DecodeConfig) -> Result<Self> {
        let DecodeConfig { compression, envelope, records, .. } = config;
        for (key, field) in [("envelope.field", envelope.as_ref().map(|e| &e.field)), ("records", records.as_ref())] {
            if field.is_some_and(String::is_empty) {
                return Err(Error::config(format!("input {input:?}: decode.{key}: must not be empty")));
            }
        }
        Ok(Self { compression: *compression, envelope: envelope.clone(), records: records.clone() })
    }

    /// `payload` as it was before it was compressed as a whole. Its text is there only while it is read, so `budget` says
    /// how large it may be, and doesn't count it.
    pub(super) fn opened<'p>(&self, payload: &'p Payload, budget: &Budget) -> Result<Cow<'p, Payload>, String> {
        let body = match payload {
            Payload::Arrow(_) => return Ok(Cow::Borrowed(payload)),
            // Its bytes can mean anything, also where they begin as compressed ones do.
            Payload::Raw(_) if self.compression == Compression::Auto => return Ok(Cow::Borrowed(payload)),
            Payload::Json(body)
            | Payload::Ndjson(body)
            | Payload::ArrowIpc(body)
            | Payload::LineProtocol { lines: body, .. }
            | Payload::Raw(body) => body,
        };
        let opened = compression::unpacked(self.compression, body, &mut budget.anew())?;
        Ok(opened.map_or(Cow::Borrowed(payload), |body| Cow::Owned(payload.with_body(body.into()))))
    }

    /// Calls `each` with the records of a JSON message and their positions. Errs if it is an array that
    /// can't be read to its end, maybe after some of its records.
    pub(super) fn records(
        &self,
        message: &Payload,
        layout: &Layout,
        budget: &Budget,
        mut each: impl FnMut(usize, Found<'_>),
    ) -> Result<(), String> {
        let mut position = 0;
        let mut item = |n: usize, text: &[u8]| {
            if self.envelope.is_none() && self.records.is_none() {
                return each(n, Found { text, layout: &|| Ok(layout), around: &[] });
            }
            // An item can have several records, so its own position isn't theirs.
            self.open(text, layout, budget.clone(), &mut |found| {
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

    /// Calls `each` with the records in the JSON object `text`. What is kept of it meanwhile counts in `budget`.
    fn open(&self, text: &[u8], layout: &Layout, mut budget: Budget, each: &mut dyn FnMut(Found<'_>)) {
        let Some(envelope) = &self.envelope else { return self.list(text, layout, None, budget, each) };
        let field = &envelope.field;
        let opened = taken_apart(text, field, &mut budget).and_then(|(message, others)| {
            let message = message.ok_or_else(|| format!("the envelope has no field {field:?}"))?;
            let message = unpacked(envelope, message, &mut budget);
            Ok((message.map_err(|why| format!("the envelope's field {field:?} {why}"))?, others))
        });
        let (message, others) = match opened {
            Ok(opened) => opened,
            Err(reason) => return each(Found { text, layout: &|| Err(reason.clone()), around: &[] }),
        };
        let read = layout.with(others.iter().map(|(name, value)| (&**name, Value::read(value))));
        let around = &Around { field, listed: false, others };
        // It was looked through once already, so the array can be read to its end.
        let _ = items(&message, |_, item| match &read {
            Ok(layout) => self.list(item, layout, Some(around), budget.clone(), each),
            Err(reason) => each(Found { text: item, layout: &|| Err(reason.clone()), around: &[around] }),
        });
    }

    /// Calls `each` with the records in the JSON object `text`, which is in `envelope`.
    fn list(
        &self,
        text: &[u8],
        layout: &Layout,
        envelope: Option<&Around<'_>>,
        mut budget: Budget,
        each: &mut dyn FnMut(Found<'_>),
    ) {
        let mut alone = |layout: Result<&Layout, String>| {
            each(Found { text, layout: &|| layout.clone(), around: envelope.as_slice() });
        };
        let Some(field) = &self.records else { return alone(Ok(layout)) };
        let (records, others) = match taken_apart(text, field, &mut budget) {
            Ok((Some(records), others)) => (records.get(), others),
            Ok((None, _)) => return alone(Ok(layout)),
            Err(reason) => return alone(Err(reason)),
        };
        if records == "null" {
            // How some programs write an empty list.
            return;
        }
        if !records.starts_with('[') {
            return alone(Err(format!("field {field:?} isn't an array of records")));
        }
        let inner = &Around { field, listed: true, others };
        let both = [envelope.unwrap_or(inner), inner];
        let around = if envelope.is_some() { &both[..] } else { &both[1..] };
        let read = OnceCell::new();
        let fields = || inner.others.iter().map(|(name, value)| (&**name, Value::read(value)));
        let layout = || read.get_or_init(|| layout.with(fields())).as_ref().map_err(String::clone);
        // It was looked through with the object it is in.
        let _ = items(records.as_bytes(), |_, text| each(Found { text, layout: &layout, around }));
    }
}

/// The message in an envelope, which is a JSON text.
fn unpacked<'a>(
    envelope: &EnvelopeConfig,
    message: &'a RawValue,
    budget: &mut Budget,
) -> Result<Cow<'a, [u8]>, String> {
    let text = match message.get().as_bytes().first() {
        Some(b'"') => serde_json::from_str::<Text<'a>>(message.get()).map_err(|e| format!("isn't JSON text: {e}"))?.0,
        Some(b'{' | b'[') => return Ok(message.get().as_bytes().into()),
        _ => return Err("isn't a text or an object".into()),
    };
    let packed = match envelope.encoding {
        ContentEncoding::Base64 => BASE64.decode(&*text).map_err(|e| format!("isn't base64: {e}"))?,
        ContentEncoding::Text => text.into_owned().into_bytes(),
    };
    let message = compression::unpacked(envelope.compression, &packed, budget)?.unwrap_or(packed);
    serde_json::from_slice::<&RawValue>(&message).map_err(|e| format!("doesn't have JSON in it: {e}"))?;
    Ok(message.into())
}

/// The value of `field` in the JSON object `text`, and the other fields, which count in `budget`: a field with an
/// empty name takes 8 times its text.
fn taken_apart<'a>(
    text: &'a [u8],
    field: &str,
    budget: &mut Budget,
) -> Result<(Option<&'a RawValue>, Vec<Other<'a>>), String> {
    struct Parts<'f, 'b>(&'f str, &'b mut Budget);

    impl<'de> Visitor<'de> for Parts<'_, '_> {
        type Value = Result<(Option<&'de RawValue>, Vec<Other<'de>>), String>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a JSON object")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let (mut found, mut others, mut wrong) = (None, vec![], None);
            while let Some((Text(name), value)) = map.next_entry::<Text<'de>, &'de RawValue>()? {
                if wrong.is_some() {
                    // Whether it is JSON at all matters more.
                } else if name == self.0 {
                    wrong = found.replace(value).map(|_| format!("field {:?} is given twice", quoted(self.0)));
                } else {
                    let other = (name, value);
                    wrong = self.1.take(size(&other)).err();
                    others.push(other);
                }
            }
            Ok(wrong.map_or(Ok((found, others)), Err))
        }
    }

    let text = std::str::from_utf8(text).map_err(|_| "not UTF-8 text")?;
    let mut json = serde_json::Deserializer::from_str(text);
    let parts = json.deserialize_map(Parts(field, budget)).and_then(|parts| json.end().map(|()| parts));
    parts.map_err(|e| format!("not a JSON object: {e}"))?
}

/// Bytes that a field takes besides the message. A name with escapes is a copy.
fn size((name, _): &Other<'_>) -> usize {
    /// The least that an allocation takes.
    const ALLOCATION: usize = 32;
    let copied = if let Cow::Owned(name) = name { ALLOCATION + name.capacity() } else { 0 };
    size_of::<Other<'_>>() + copied
}
