//! Which lines of line protocol are one point: those with the same measurement, tags, and time. As in
//! `InfluxDB`, the point has the fields of all of them.

use std::hash::{BuildHasher as _, Hash, RandomState};

use super::line_protocol::{self, Part};
use super::number::scaled;
use super::rows::{Layout, Value};
use crate::config::{EpochUnit, UnknownFields};

/// A record as it was sent.
#[derive(Clone, Copy, Debug)]
pub(super) struct Record<'a> {
    /// Its position in the batch.
    pub position: usize,
    pub text: &'a [u8],
    /// The point it is a line of. `None` if it is a row of its own, whatever the others are.
    pub point: Option<PointId>,
}

impl<'a> Record<'a> {
    pub(super) fn new(position: usize, text: &'a [u8]) -> Self {
        Self { position, text, point: None }
    }
}

/// Stands for a point's measurement, tags, and time, which can be long, among the lines of one body. Two
/// points have the same one about as rarely as two random UUIDs are equal, whatever a sender does:
/// the keys of the hashes are random.
pub(super) type PointId = [u64; 2];

/// Finds the points of one body.
#[derive(Debug)]
pub(super) struct Points<'l> {
    layout: &'l Layout,
    unit: EpochUnit,
    now: i64,
    keys: [RandomState; 2],
}

impl<'l> Points<'l> {
    /// `now` (µs) is the time of a line without one.
    pub(super) fn new(layout: &'l Layout, unit: EpochUnit, now: i64) -> Self {
        Self { layout, unit, now, keys: [RandomState::new(), RandomState::new()] }
    }

    /// The point of `line`. `None` for a line that can't be read, or that has nothing for its point.
    pub(super) fn of(&self, line: &[u8]) -> Option<PointId> {
        let mut stored = self.layout.unknown_fields == UnknownFields::Reject;
        // A sum, since the order of the tags makes no difference, and a line can have millions of them.
        let (mut id, mut nanos): (PointId, _) = ([0; 2], None);
        let mut add = |part: (u8, &str, &str, i128)| {
            for (sum, more) in id.iter_mut().zip(self.hash(part)) {
                *sum = sum.wrapping_add(more);
            }
        };
        let measurement = line_protocol::fields(line, self.unit, self.now, |part, name, value| match (part, &value) {
            (Part::Tag, Value::Text(value)) => add((1, name.as_ref(), value.as_ref(), 0)),
            // The time of a line without one has another unit.
            (Part::Time, Value::Time(time, unit)) => nanos = scaled(time, 9 - unit.digits()),
            _ => stored |= self.layout.fields.contains_key(name.as_ref()),
        });
        add((2, "", "", nanos?.value));
        add((3, &measurement.ok()?, "", 0));
        stored.then_some(id)
    }

    fn hash(&self, part: impl Hash) -> PointId {
        self.keys.each_ref().map(|key| key.hash_one(&part))
    }
}

/// The lines of each point, in their order, and the points in the order of their last lines: that is
/// when each was last written.
pub(super) fn grouped<'l, 'a>(lines: &'l mut [Record<'a>]) -> Vec<&'l [Record<'a>]> {
    lines.sort_unstable_by_key(|line| (line.point, line.position));
    let mut points: Vec<_> = lines.chunk_by(|a, b| a.point.is_some() && a.point == b.point).collect();
    points.sort_unstable_by_key(|lines| lines.last().map(|line| line.position));
    points
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DecodeConfig;
    use crate::decode::Decoder;

    #[test]
    fn a_point_is_its_measurement_tags_and_time() {
        let schema = timelake::parse_schema("time:timestamptz, m:string, v:double").unwrap();
        let config = |yaml: &str| yaml_serde::from_str::<DecodeConfig>(yaml).unwrap();
        let id = |yaml: &str, lines: [&str; 2]| {
            let decoder = Decoder::new("i", &config(yaml), schema.clone(), 0).unwrap();
            let points = Points::new(&decoder.layout, EpochUnit::Millis, 5_000);
            lines.map(|line| points.of(line.as_bytes()))
        };
        for (same, a, b) in [
            (true, "m v=1 5", "m w=\"x\" 5"),
            (true, "m,a=1,b=2 v=1 5", "m,b=2,a=1 v=1 5"),
            // Written in another way, and at the time the body came.
            (true, r"m\ n,a\=b=c\,d v=1 5", r"m\ n,a\=b=c\,d v=1 05"),
            (true, "m v=1 5", "m v=1"),
            (false, "m v=1 5", "m v=1 6"),
            (false, "m v=1 5", "n v=1 5"),
            (false, "m,a=1 v=1 5", "m v=1 5"),
            (false, "m,a=1 v=1 5", "m,a=2 v=1 5"),
            (false, "m,a=1,b=2 v=1 5", "m,a=2,b=1 v=1 5"),
            (false, "m,a=bc v=1 5", "m,ab=c v=1 5"),
            (false, "m,a=1 v=1 5", "m,a=1,a=1 v=1 5"),
        ] {
            let [one, other] = id("{}", [a, b]);
            assert_eq!(one == other, same, "{a} and {b}");
            assert!(one.is_some() && other.is_some());
        }
        assert_eq!(id("{}", ["m v=x 5", "m"]), [None, None]);
        // Only an error, which its point is to share.
        assert!(id("{}", ["m w=1 5", "m v=1 5"]).iter().all(Option::is_some));
        assert!(matches!(id("{unknown_fields: ignore}", ["m w=1 5", "m w=1,v=1 5"]), [None, Some(_)]));
    }

    #[test]
    fn points_come_when_their_last_line_does() {
        let points = [Some([1, 1]), None, Some([0, 7]), None, Some([1, 1]), Some([0, 8]), Some([1, 1])];
        let line = |(position, point)| Record { point, ..Record::new(position, b"") };
        let mut lines: Vec<_> = points.into_iter().enumerate().map(line).collect();
        let positions = |lines: &[Record<'_>]| lines.iter().map(|l| l.position).collect::<Vec<_>>();
        let found: Vec<_> = grouped(&mut lines).into_iter().map(positions).collect();
        assert_eq!(found, [vec![1], vec![2], vec![3], vec![5], vec![0, 4, 6]]);
    }
}
