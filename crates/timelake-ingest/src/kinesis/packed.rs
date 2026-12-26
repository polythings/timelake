//! Records that Amazon's producer library has packed, many in one record of the stream: four bytes that
//! say so, a protobuf message, and its MD5.
//!
//! The [format](https://github.com/awslabs/amazon-kinesis-producer/blob/master/aggregation-format.md) is
//! public. The message has the partition keys once, and each packed record has the position of its own.

use std::sync::Arc;

use bytes::Bytes;
use md5::{Digest, Md5};

const MAGIC: [u8; 4] = [0xf3, 0x89, 0x9a, 0xc2];
const DIGEST: usize = 16;
const LONGEST_KEY: usize = 256;

/// A record that was packed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Packed {
    /// Shared by all that have it.
    pub partition_key: Arc<str>,
    /// Where it belongs, if that isn't the hash of its key.
    hash: Option<u128>,
    pub data: Bytes,
}

impl Packed {
    /// Whether it belongs to the shard with these hashes. When a stream is split, a producer can still
    /// pack records for both halves together. The library sends all of them again then, so that readers can
    /// leave out those of the other half.
    pub(super) fn belongs_to(&self, hashes: Option<(u128, u128)>) -> bool {
        let hash = self.hash.unwrap_or_else(|| hash(&self.partition_key));
        hashes.is_none_or(|(first, last)| (first..=last).contains(&hash))
    }
}

/// Where the records with `key` belong: each shard has a range of these.
pub(super) fn hash(key: &str) -> u128 {
    u128::from_be_bytes(Md5::digest(key).into())
}

/// The records that are packed in `data`, or how many there are if that is more than `most`. `None` if it isn't in that
/// format, although it can begin alike.
pub(super) fn unpack(data: &Bytes, most: usize) -> Option<Result<Vec<Packed>, usize>> {
    let packed = data.strip_prefix(&MAGIC)?;
    let (message, digest) = packed.split_at_checked(packed.len().checked_sub(DIGEST)?)?;
    if Md5::digest(message)[..] != *digest {
        return None;
    }
    let (mut keys, mut hashes, mut records) = (Vec::<Arc<str>>::new(), vec![], vec![]);
    let (mut fields, mut counts) = (Fields(message), [0; 3]);
    while let Some(field) = fields.next()? {
        let (field @ 1..=3, Value::Bytes(bytes)) = field else { continue };
        // Two bytes are enough for each of them, and take far more here. So those that are too many are only counted.
        let count = counts.get_mut(usize::try_from(field - 1).ok()?)?;
        *count += 1;
        if *count > most {
            continue;
        }
        match field {
            1 => {
                let key = std::str::from_utf8(bytes).ok()?;
                // No stream takes a longer one.
                keys.push((key.chars().count() <= LONGEST_KEY).then(|| key.into())?);
            }
            2 => hashes.push(std::str::from_utf8(bytes).ok()?.parse().ok()?),
            _ => records.push(bytes),
        }
    }
    if let Some(count) = counts.into_iter().max().filter(|count| *count > most) {
        return Some(Err(count));
    }
    let record = |record: &[u8]| {
        let (mut key, mut hash, mut content) = (None, None, None);
        let mut fields = Fields(record);
        while let Some(field) = fields.next()? {
            match field {
                (1, Value::Number(n)) => key = Some(keys.get(usize::try_from(n).ok()?)?),
                (2, Value::Number(n)) => hash = Some(*hashes.get(usize::try_from(n).ok()?)?),
                (3, Value::Bytes(bytes)) => content = Some(data.slice_ref(bytes)),
                _ => {}
            }
        }
        Some(Packed { partition_key: key?.clone(), hash, data: content? })
    };
    records.into_iter().map(record).collect::<Option<_>>().map(Ok)
}

enum Value<'a> {
    Number(u64),
    Bytes(&'a [u8]),
}

/// What is left of a protobuf message.
struct Fields<'a>(&'a [u8]);

impl<'a> Fields<'a> {
    /// The next field, with its number. The outer `None` says that the message is broken.
    #[expect(clippy::option_option, reason = "an end isn't a broken message")]
    fn next(&mut self) -> Option<Option<(u64, Value<'a>)>> {
        if self.0.is_empty() {
            return Some(None);
        }
        let tag = self.number()?;
        let value = match tag & 7 {
            0 => Value::Number(self.number()?),
            1 => Value::Bytes(self.bytes(8)?),
            2 => {
                let length = usize::try_from(self.number()?).ok()?;
                Value::Bytes(self.bytes(length)?)
            }
            5 => Value::Bytes(self.bytes(4)?),
            _ => return None,
        };
        Some(Some((tag >> 3, value)))
    }

    fn number(&mut self) -> Option<u64> {
        let mut number = 0;
        for shift in (0..64).step_by(7) {
            let (byte, rest) = self.0.split_first()?;
            self.0 = rest;
            number |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Some(number);
            }
        }
        None
    }

    fn bytes(&mut self, length: usize) -> Option<&'a [u8]> {
        let (bytes, rest) = self.0.split_at_checked(length)?;
        self.0 = rest;
        Some(bytes)
    }
}

/// Packs records as the producer library does, each with its key, its hash if it has one, and its data.
#[cfg(test)]
pub(super) fn pack(records: &[(&str, Option<u128>, &[u8])]) -> Bytes {
    fn field(out: &mut Vec<u8>, number: u8, bytes: &[u8]) {
        out.push(number << 3 | 2);
        varint(out, bytes.len());
        out.extend(bytes);
    }
    fn varint(out: &mut Vec<u8>, mut n: usize) {
        while n >= 0x80 {
            out.push(u8::try_from(n & 0x7f).unwrap() | 0x80);
            n >>= 7;
        }
        out.push(u8::try_from(n).unwrap());
    }
    let mut keys: Vec<&str> = records.iter().map(|r| r.0).collect();
    keys.sort_unstable();
    keys.dedup();
    let hashes: Vec<_> = records.iter().filter_map(|r| r.1).collect();
    let mut message = vec![];
    for key in &keys {
        field(&mut message, 1, key.as_bytes());
    }
    for hash in &hashes {
        field(&mut message, 2, hash.to_string().as_bytes());
    }
    for (key, hash, data) in records {
        let mut record = vec![1 << 3];
        varint(&mut record, keys.iter().position(|other| other == key).unwrap());
        if let Some(hash) = hash {
            record.push(2 << 3);
            varint(&mut record, hashes.iter().position(|other| other == hash).unwrap());
        }
        field(&mut record, 3, data);
        // A tag, which the format defines and nobody uses.
        field(&mut record, 4, &[1 << 3 | 2, 1, b't']);
        field(&mut message, 3, &record);
    }
    let digest = Md5::digest(&message);
    [&MAGIC[..], &message, &digest].concat().into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_the_records_in_a_packed_one() {
        let long = "x".repeat(300);
        let packed = pack(&[("a", None, b"1"), ("b", Some(7), long.as_bytes()), ("a", None, b"")]);
        let records = unpack(&packed, 3).unwrap().unwrap();
        let found: Vec<_> = records.iter().map(|r| (&*r.partition_key, &r.data[..])).collect();
        assert_eq!(found, [("a", &b"1"[..]), ("b", long.as_bytes()), ("a", b"")]);
        let there = |hashes| records.iter().map(|r| r.belongs_to(hashes)).collect::<Vec<_>>();
        assert_eq!(there(None), [true; 3]);
        assert_eq!(there(Some((0, 7))), [false, true, false]);
        assert_eq!(there(Some((8, u128::MAX))), [true, false, true]);
        assert_eq!(unpack(&pack(&[]), 0), Some(Ok(vec![])));
        // Too many records, or as many keys that nobody has.
        assert_eq!(unpack(&packed, 2), Some(Err(3)));
        let message = [0x0a, 0].repeat(5);
        let keys = Bytes::from([&MAGIC[..], &message, &Md5::digest(&message)].concat());
        assert_eq!((unpack(&keys, 4), unpack(&keys, 5)), (Some(Err(5)), Some(Ok(vec![]))));
        // The MD5 of the key as a number.
        assert_eq!(hash("a"), 0x0cc1_75b9_c0f1_b6a8_31c3_99e2_6977_2661);
    }

    #[test]
    fn other_records_stay_as_they_are() {
        let packed = pack(&[("a", None, b"1"), ("b", None, b"2")]);
        // Any byte that is wrong or missing.
        for i in 0..packed.len() {
            assert_eq!(unpack(&packed.slice(..i), 9), None, "{i}");
            let mut wrong = packed.to_vec();
            wrong[i] ^= 1;
            assert_eq!(unpack(&wrong.into(), 9), None, "{i}");
        }
        // A message that is broken, or refers to a key that isn't there, with a right MD5.
        for message in [&[0x1a, 2, 0x08, 0][..], &[0x1a, 4, 0x08, 0, 0x1a, 0], &[0x0a, 9, b'a'], &[0x0b], &[0xff; 12]] {
            let whole = [&MAGIC[..], message, &Md5::digest(message)].concat();
            assert_eq!(unpack(&whole.into(), 9), None, "{message:?}");
        }
        assert_eq!(unpack(&Bytes::from_static(b"{}"), 9), None);
        let key = |length| "é".repeat(length);
        assert!(unpack(&pack(&[(&key(256), None, b"1")]), 9).is_some());
        assert_eq!(unpack(&pack(&[(&key(257), None, b"1")]), 9), None);
    }
}
