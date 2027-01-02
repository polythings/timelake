//! How a group's values are distributed, in little memory (spec 49): their weights in at most [`MOST_BINS`] bins, whose
//! width is a power of two. The bins are as narrow as that allows, and all start at multiples of their width. So the same
//! values give the same bins in whatever parts and order they are added up, and a rollup gives the same answer as the raw
//! rows. As many distinct values are kept as they are.

/// The most bins, and the most distinct values that are kept as they are, both without zeros. Halving the bins' width costs
/// up to twice the space.
const MOST_BINS: usize = 128;
/// A bin is at least the largest value's power of two divided by 2 to this power: a billionth. So one value that is far
/// away, but less than some million times as large as the others, doesn't widen their bins.
const PRECISION: u32 = 30;
/// How many values and bins are kept before they are brought together.
const LOOSE: usize = 3 * MOST_BINS;
/// Values nearer to 0 count as 0: a bin's width is always a normal double.
const SMALLEST: f64 = 1e-290;

/// Values with weights: 1 for each row, or the time in µs that a value held. Both numbers are whole, so their sums don't
/// depend on an order.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Bins {
    /// The bins are 2 to this power wide. `None`: each has one value, its start.
    pub(super) exponent: Option<i32>,
    /// The zeros, whose `start` is 0.
    pub(super) zeros: Bin,
    /// In order, and of one width, only in [`Self::settled`].
    pub(super) rest: Vec<Bin>,
}

/// The values from `start` to the width of the bins above it.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(super) struct Bin {
    pub(super) start: f64,
    pub(super) rows: i64,
    pub(super) weight: i64,
}

/// A part of the values: all are from `low` to `high`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Part {
    pub(super) low: f64,
    pub(super) high: f64,
    pub(super) rows: f64,
    pub(super) weight: f64,
}

/// A bin while its width is looked for: its start as a multiple of the width, its rows, and their weight.
type Numbered = (i64, i64, i64);

impl Bins {
    /// Adds a row with its weight, unless its value isn't finite.
    pub(super) fn add(&mut self, value: f64, weight: i64) {
        if !value.is_finite() {
            return;
        }
        if value.abs() < SMALLEST {
            self.zeros.rows += 1;
            self.zeros.weight += weight;
        } else {
            self.rest.push(Bin { start: value, rows: 1, weight });
            self.fit_if_many();
        }
    }

    pub(super) fn merge(&mut self, other: &Self) {
        self.zeros.rows += other.zeros.rows;
        self.zeros.weight += other.zeros.weight;
        self.exponent = self.exponent.max(other.exponent);
        self.rest.extend(&other.rest);
        self.fit_if_many();
    }

    pub(super) fn is_empty(&self) -> bool {
        self.zeros.rows == 0 && self.rest.is_empty()
    }

    /// The bins of all values so far.
    pub(super) fn settled(&self) -> Self {
        let mut settled = self.clone();
        settled.fit();
        settled
    }

    fn fit_if_many(&mut self) {
        if self.rest.len() >= LOOSE {
            self.fit();
        }
    }

    /// Brings values and bins of several widths into bins of one: the narrowest that is allowed.
    fn fit(&mut self) {
        self.rest.sort_by(|a, b| a.start.total_cmp(&b.start));
        self.rest.dedup_by(|next, bin| {
            let same = next.start.to_bits() == bin.start.to_bits();
            if same {
                bin.rows += next.rows;
                bin.weight += next.weight;
            }
            same
        });
        if self.exponent.is_none() && self.rest.len() <= MOST_BINS {
            return;
        }
        let largest = self.rest.iter().fold(0.0_f64, |largest, bin| largest.max(bin.start.abs()));
        // Narrower than allowed, so that every step widens them.
        let mut exponent = power(largest) - PRECISION.cast_signed() - 1;
        exponent = self.exponent.map_or(exponent, |e| e.max(exponent));
        #[expect(clippy::cast_possible_truncation, reason = "a whole number below 2^33")]
        let whole = |start: f64| (start / width(exponent)).floor() as i64;
        // A negative value can be so small beside the width that it is divided to -0, but its bin is still that below 0.
        let number = |start: f64| if start < 0.0 { whole(start).min(-1) } else { whole(start) };
        let mut bins: Vec<Numbered> = self.rest.iter().map(|bin| (number(bin.start), bin.rows, bin.weight)).collect();
        loop {
            bins.dedup_by(|next, bin| {
                let same = next.0 == bin.0;
                if same {
                    bin.1 += next.1;
                    bin.2 += next.2;
                }
                same
            });
            let shift = too_narrow(&bins);
            if shift == 0 {
                break;
            }
            for bin in &mut bins {
                bin.0 >>= shift;
            }
            exponent += shift.cast_signed();
        }
        self.exponent = Some(exponent);
        #[expect(clippy::cast_precision_loss, reason = "a whole number below 2^31")]
        let start = |number: i64| (number as f64 * width(exponent)).max(f64::MIN);
        self.rest = bins.into_iter().map(|(number, rows, weight)| Bin { start: start(number), rows, weight }).collect();
    }

    /// The parts of [settled](Self::settled) values in order: single values, and bins, in which nothing tells where the
    /// values are.
    pub(super) fn parts(&self) -> Vec<Part> {
        let width = self.exponent.map_or(0.0, width);
        let part = |bin: &Bin, width: f64| Part {
            low: bin.start,
            // The largest doubles are in a bin that ends above all of them.
            high: (bin.start + width).min(f64::MAX),
            rows: as_f64(bin.rows),
            weight: as_f64(bin.weight),
        };
        let mut parts: Vec<Part> = self.rest.iter().map(|bin| part(bin, width)).collect();
        if self.zeros.rows > 0 {
            let at = parts.partition_point(|p| p.low < 0.0);
            parts.insert(at, part(&self.zeros, 0.0));
        }
        parts
    }
}

/// By how many powers of two the bins are too narrow.
fn too_narrow(bins: &[Numbered]) -> u32 {
    let largest = bins.iter().map(|bin| bin.0.unsigned_abs().bit_width()).max().unwrap_or(0);
    let precise = largest.saturating_sub(PRECISION);
    if bins.len() <= MOST_BINS {
        return precise;
    }
    // Two neighbours become one bin once they are this much wider.
    let mut joined: Vec<u32> =
        bins.windows(2).map(|pair| (pair[0].0 ^ pair[1].0).cast_unsigned().bit_width()).collect();
    let (_, enough, _) = joined.select_nth_unstable_by(MOST_BINS - 1, |a, b| b.cmp(a));
    precise.max(*enough)
}

/// The power of two above `x`, which is a normal double.
fn power(x: f64) -> i32 {
    let biased = (x.to_bits() >> 52 & 0x7ff) as i32;
    if x == 0.0 { 0 } else { biased - 1022 }
}

fn width(exponent: i32) -> f64 {
    2.0_f64.powi(exponent)
}

#[expect(clippy::cast_precision_loss, reason = "a weight: rows or microseconds, exact up to 285 years")]
pub(super) fn as_f64(weight: i64) -> f64 {
    weight as f64
}
