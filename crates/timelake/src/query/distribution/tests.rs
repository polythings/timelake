use std::f64::consts::TAU;

use timelake_format::rollup::Weight;

use super::bins::Bins;
use super::shape::Shape;
use super::{Distribution, of_states, to_states};

/// Made-up values, the same in each run.
struct Random(u64);

impl Random {
    /// From 0 to 1.
    fn even(&mut self) -> f64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        #[expect(clippy::cast_precision_loss, reason = "53 bits")]
        let whole = (self.0 >> 11) as f64;
        whole / 9_007_199_254_740_992.0
    }

    fn normal(&mut self, mean: f64, stddev: f64) -> f64 {
        mean + stddev * (-2.0 * (1.0 - self.even()).ln()).sqrt() * (TAU * self.even()).cos()
    }

    #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss, reason = "small and not negative")]
    fn below(&mut self, n: usize) -> usize {
        (self.even() * f64::from(u32::try_from(n).unwrap())) as usize
    }
}

fn bins(values: impl IntoIterator<Item = f64>) -> Bins {
    let mut bins = Bins::default();
    for value in values {
        bins.add(value, 1);
    }
    bins
}

fn groups(values: impl IntoIterator<Item = f64>) -> Option<Vec<(f64, f64)>> {
    let groups = Shape::of(&bins(values)).groups(120.0)?;
    Some(groups.iter().map(|group| (group.mean, group.share)).collect())
}

/// Whether the groups have these means and shares, about.
fn near(found: &[(f64, f64)], expected: &[(f64, f64)], tolerance: f64) -> bool {
    found.len() == expected.len()
        && found.iter().zip(expected).all(|(f, e)| (f.0 - e.0).abs() < tolerance && (f.1 - e.1).abs() < 0.03)
}

#[test]
fn any_parts_in_any_order_give_the_same_bins() {
    let mut r = Random(632);
    for case in 0..1200 {
        let n = [3, 9, 40, 300, 2000][case % 5];
        let scale = 10_f64.powi(i32::try_from(r.below(40)).unwrap() - 20);
        let mut values: Vec<(f64, i64)> = (0..n)
            .map(|_| {
                let value = match case / 5 % 6 {
                    0 => r.normal(0.0, 1.0),
                    1 => r.normal(1000.0, 0.5),
                    2 => r.normal(0.0, 2.0).exp(),
                    3 => (r.even() * 12.0).floor() - 3.0,
                    4 if r.even() < 0.5 => 0.0,
                    4 => -r.even(),
                    _ => 10_f64.powf(r.even() * 60.0 - 30.0) * if r.even() < 0.5 { -1.0 } else { 1.0 },
                };
                (value * scale, 1 + i64::try_from(r.below(9)).unwrap())
            })
            .collect();
        let of = |values: &[(f64, i64)]| {
            let mut bins = Bins::default();
            for &(value, weight) in values {
                bins.add(value, weight);
            }
            bins
        };
        let whole = of(&values).settled();
        let mut parts = vec![];
        while !values.is_empty() {
            let len = 1 + r.below(values.len().min(700));
            let at = r.below(values.len() - len + 1);
            let part = of(&values.drain(at..at + len).collect::<Vec<_>>());
            // As it is, or as a rollup stores it.
            parts.push(if r.even() < 0.5 { part } else { part.settled() });
        }
        while parts.len() > 1 {
            let part = parts.swap_remove(r.below(parts.len()));
            let into = r.below(parts.len());
            parts[into].merge(&part);
        }
        assert_eq!(parts[0].settled(), whole, "case {case}");
        assert!(
            whole.rest.len() <= 128 && whole.rest.windows(2).all(|pair| pair[0].start < pair[1].start),
            "case {case}"
        );
    }
}

#[test]
fn groups_of_each_shape() {
    let mut r = Random(125);
    let r = &mut r;
    // A fan that runs at 1,200 rpm for 40 minutes of an hour.
    let fan: Vec<f64> = (0..360).map(|i| if i < 240 { r.normal(1200.0, 8.0) } else { 0.0 }).collect();
    assert!(near(&groups(fan).unwrap(), &[(0.0, 0.333), (1200.0, 0.667)], 2.0));
    // One that is off, but whose sensor isn't at 0.
    let noisy: Vec<f64> = (0..360).map(|i| if i < 240 { r.normal(1200.0, 8.0) } else { r.normal(3.0, 1.0) }).collect();
    assert!(near(&groups(noisy).unwrap(), &[(3.0, 0.333), (1200.0, 0.667)], 2.0));
    let three: Vec<f64> = (0..900).map(|i| r.normal([-40.0, 0.0, 40.0][i % 3], 3.0)).collect();
    assert!(near(&groups(three).unwrap(), &[(-40.0, 0.333), (0.0, 0.333), (40.0, 0.333)], 1.0));
    let levels: Vec<f64> = (0..12).map(|i| [1.0, 2.0, 2.0, 5.0][i % 4]).collect();
    assert!(near(&groups(levels).unwrap(), &[(1.0, 0.25), (2.0, 0.5), (5.0, 0.25)], 1e-9));
    // One group: even, a ramp, a bell, skewed, a long tail, always the same.
    let even: Vec<f64> = (0..1000).map(|_| r.even()).collect();
    let ramp: Vec<f64> = (0..1000).map(f64::from).collect();
    let bell: Vec<f64> = (0..1000).map(|_| r.normal(50.0, 5.0)).collect();
    let skewed: Vec<f64> = (0..1000).map(|_| -(1.0 - r.even()).ln()).collect();
    let tail: Vec<f64> = (0..1000).map(|_| r.normal(3.0, 1.0).exp()).collect();
    for (name, values) in
        [("even", even), ("ramp", ramp), ("bell", bell), ("skewed", skewed), ("tail", tail), ("same", vec![7.0; 1000])]
    {
        assert_eq!(groups(values).unwrap().len(), 1, "{name}");
    }
}

/// A reading a minute, for half an hour and an hour.
#[test]
fn groups_of_few_rows() {
    let mut r = Random(596);
    let mut fan = |rows: u32, noise: f64| -> Vec<f64> {
        (0..rows).map(|i| if i % 3 == 0 { r.normal(0.0, noise) } else { r.normal(1200.0, 60.0) }).collect()
    };
    for rows in [30, 60] {
        for noise in [0.0, 1.0] {
            let found = groups(fan(rows, noise)).unwrap();
            assert!(near(&found, &[(0.0, 0.333), (1200.0, 0.667)], 60.0), "{rows} rows: {found:?}");
        }
    }
    // Several gaps, of which no single one is wider than all values on a side of it.
    // By chance, a few values can fall into two groups.
    let mut speeds = || {
        let running: Vec<f64> = (0..60).map(|i| r.normal([30.0, 45.0, 45.0, 60.0, 60.0][i % 5], 0.5)).collect();
        groups(running.into_iter().chain([0.0; 12])).unwrap().len()
    };
    let right = (0..200).filter(|_| speeds() == 4).count();
    assert!(right >= 195, "{right} of 200");
    // Steps of rounded values aren't gaps.
    let rounded = |x: f64| (x * 2.0).round() / 2.0;
    for rows in [240, 3600] {
        let fan = (0..rows).map(|i| rounded(if i % 2 == 0 { r.normal(0.0, 0.2) } else { r.normal(48.0, 1.5) }));
        assert_eq!(groups(fan).unwrap().len(), 2, "{rows} rows");
    }
    // One group isn't sure with so few: a rare one could be missing.
    let mut bell = || (0..60).map(|_| r.normal(50.0, 5.0)).collect::<Vec<_>>();
    assert_eq!(groups(bell()), None);
    assert_eq!(Shape::of(&bins(bell())).groups(60.0).unwrap().len(), 1);
    assert_eq!(groups([]), None);
}

/// A fan that sends a row a second while it runs, but one in a minute, or in five, while it is off for a third of the time.
#[test]
fn rows_with_much_weight_are_few_rows() {
    let mut r = Random(1);
    let mut fan = |off: u32| {
        let mut bins = Bins::default();
        (0..off).for_each(|_| bins.add(r.normal(0.0, 1.0), i64::from(1200 / off)));
        (0..2400).for_each(|_| bins.add(r.normal(1200.0, 8.0), 1));
        Shape::of(&bins).groups(120.0)
    };
    let groups = fan(20).unwrap();
    assert_eq!(groups.len(), 2);
    assert!((groups[0].share - 1.0 / 3.0).abs() < 1e-9);
    assert_eq!(fan(4), None, "four rows are too few for a group, but too much of the time to leave out");
}

#[test]
fn values_that_are_not_numbers_and_outliers() {
    let odd = bins([f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.0, 0.0, 1e-300, -1.0]);
    assert_eq!((odd.zeros.rows, odd.rest.len()), (3, 1));
    let mut r = Random(9);
    let values: Vec<f64> = (0..3600).map(|_| r.normal(20.0, 1.0)).collect();
    let median = |outlier: f64| Shape::of(&bins(values.iter().copied().chain([outlier]))).quantile(0.5).unwrap();
    for outlier in [-9999.0, 65535.0, 1e7, -1e8] {
        assert!((median(outlier) - 20.0).abs() < 0.1, "{outlier}: {}", median(outlier));
    }
    // What the docs warn of: this one is more than a billion times as large.
    assert!((median(3.4e38) - 20.0).abs() > 1.0);
}

#[test]
fn quantiles_shares_and_means() {
    let shape = Shape::of(&bins((1..=1000).map(f64::from)));
    // A bin is 8 wide here, and a quantile is in the bin that holds it.
    assert!((shape.quantile(0.5).unwrap() - 500.0).abs() <= 8.0);
    assert!((shape.share(250.0, f64::INFINITY).unwrap() - 0.75).abs() <= 0.008);
    assert!((shape.range(500.0, 1000.0).unwrap().mean - 750.5).abs() <= 8.0);
    // Up to 128 different values are exact, however many rows they have.
    let counts = Shape::of(&bins((0..100_000).map(|i| f64::from(i % 129))));
    assert_eq!((counts.quantile(0.5), counts.share(63.0, 64.0)), (Some(64.0), Some(775.0 / 100_000.0)));
    // Above `low`, and up to `high`.
    let few = Shape::of(&bins([0.0, 1.0, 1.0, 2.0]));
    assert_eq!(few.share(0.0, 1.0), Some(0.5));
    assert_eq!(few.share(f64::NEG_INFINITY, 0.0), Some(0.25));
    assert_eq!(few.quantile(0.0), Some(0.0));
    assert_eq!(few.quantile(1.0), Some(2.0));
    assert_eq!(few.range(5.0, 9.0), None);
    let hundred = Shape::of(&bins((1..=100).map(f64::from)));
    for percent in 1..=100 {
        assert_eq!(hundred.quantile(f64::from(percent) / 100.0), Some(f64::from(percent)));
    }
    // A fan that never ran: 0% of the time above the limit, no mean while running, and the mean of all.
    let off = Shape::of(&bins((0..=100).map(|i| f64::from(i) / 50.0)));
    assert_eq!((off.share(50.0, f64::INFINITY), off.range(50.0, f64::INFINITY)), (Some(0.0), None));
    assert!((off.range(f64::NEG_INFINITY, f64::INFINITY).unwrap().mean - 1.0).abs() < 1e-9);
    let none = Shape::of(&bins([f64::NAN]));
    assert_eq!((none.quantile(0.5), none.share(0.0, 1.0)), (None, None));
}

/// Several readings at one time, in runs that begin and end there: the largest counts, however the readings are divided.
#[test]
fn readings_at_the_same_time_in_several_runs() {
    let of = |readings: &[(i64, f64)]| {
        let mut held = Distribution::default();
        for &(time, value) in readings {
            held.hold(time, value);
        }
        held
    };
    let state = |parts: &[Distribution]| {
        let mut all = Distribution::default();
        for part in parts {
            all.merge(part);
        }
        to_states(Weight::Time, [all.joined().unwrap()].iter())
    };
    let readings = [(0, 5.0), (1, 100.0), (1, 1.0), (2, 2.0)];
    let whole = state(&[of(&readings)]);
    assert_eq!(&state(&[of(&readings[2..]), of(&readings[..2])]), &whole);
    let held = of_states(&whole).unwrap().next().unwrap().unwrap().shape();
    assert_eq!((held.share(4.0, 6.0), held.share(99.0, 101.0)), (Some(0.5), Some(0.5)));

    let mut r = Random(779);
    for case in 0..500 {
        let mut time = 0;
        let readings: Vec<(i64, f64)> = (0..=r.below(600))
            .map(|_| {
                time += i64::try_from(r.below(3)).unwrap();
                let value = [r.normal(0.0, 9.0), 0.0, -0.0, f64::NAN, f64::INFINITY][r.below(20).saturating_sub(15)];
                (time, value)
            })
            .collect();
        let whole = state(&[of(&readings)]);
        let (mut parts, mut rest) = (vec![], readings.as_slice());
        while !rest.is_empty() {
            let (part, others) = rest.split_at(1 + r.below(rest.len().min(90)));
            // As it is, or as a rollup stores it.
            let part = of(part);
            let stored = || of_states(&state(std::slice::from_ref(&part))).unwrap().next().unwrap().unwrap();
            parts.insert(r.below(parts.len() + 1), if r.even() < 0.5 { stored() } else { part.clone() });
            rest = others;
        }
        assert_eq!(&state(&parts), &whole, "case {case}");
    }
}

#[test]
fn the_largest_numbers() {
    let wide = |sign: f64| Shape::of(&bins((0..=128).map(|i| sign * f64::MAX * (0.5 + f64::from(i) / 256.0))));
    for (sign, end) in [(1.0, 1.0), (-1.0, 0.0)] {
        let shape = wide(sign);
        assert_eq!(shape.quantile(end), Some(sign * f64::MAX));
        assert!(shape.bins().iter().flatten().all(|x| x.is_finite()));
        assert!((shape.range(f64::NEG_INFINITY, f64::INFINITY).unwrap().mean / f64::MAX - sign * 0.75).abs() < 0.01);
    }
    let two = Shape::of(&bins([1e308, 1e308])).range(f64::NEG_INFINITY, f64::INFINITY).unwrap();
    assert_eq!((two.mean, two.stddev), (1e308, 0.0));
}

/// Each gap that is found is searched on both sides again, which can give more groups than there may be.
#[test]
fn too_many_groups_are_no_answer() {
    let powers = |n: i32| groups((0..n).flat_map(|i| [3.0_f64.powi(i); 5]));
    assert_eq!(powers(32), None);
    assert_eq!(powers(8).unwrap().len(), 8);
}

/// A value that is divided to -0 by the width of the bins is still below 0.
#[test]
fn a_small_negative_value_beside_a_large_one() {
    let values: Vec<f64> = [-1e-290].into_iter().chain((1..=128).map(f64::from)).collect();
    let whole = bins(values.iter().copied().chain([f64::MAX])).settled();
    for at in [1, 64, 129] {
        let mut parts = bins(values[..at].iter().copied()).settled();
        parts.merge(&bins(values[at..].iter().copied()).settled());
        parts = parts.settled();
        parts.merge(&bins([f64::MAX]));
        assert_eq!(parts.settled(), whole, "{at}");
    }
    assert!(Shape::of(&whole).quantile(0.0).unwrap() < 0.0);
}

/// Large values don't change what is said of others.
#[test]
fn a_range_without_the_large_values() {
    let two = Shape::of(&bins([1e-200, 1e308]));
    assert_eq!(two.range(0.0, 2.0).unwrap().mean, 1e-200);
    let ordinary = (0..200).map(|i| f64::from(i % 10 + 1));
    let found = Shape::of(&bins(ordinary.chain([f64::MAX; 20]))).groups(120.0).unwrap();
    assert_eq!(found.len(), 2);
    assert!((found[0].stddev - 8.25_f64.sqrt()).abs() < 1e-9, "{found:?}");
}

/// Values that vary have at least 5 rows in each group, also if valleys and gaps together cut out fewer.
#[test]
fn no_group_has_too_few_rows() {
    let least = |values: &[f64]| {
        let distinct = values.iter().map(|v| v.to_bits()).collect::<std::collections::HashSet<_>>().len();
        let found = Shape::of(&bins(values.iter().copied())).groups(1.0).unwrap_or_default();
        #[expect(clippy::cast_precision_loss, reason = "a small number")]
        let rows = values.len() as f64;
        // A few fixed levels can have 3.
        (distinct > 8).then(|| found.iter().map(|g| g.share * rows).fold(f64::INFINITY, f64::min))
    };
    let example = [
        14.45, 14.5, 15.2, 15.22, 15.4, 15.5, 15.7, 15.83, 15.95, 70.65, 70.65, 70.89, 71.2, 71.27, 71.3, 71.4, 71.4,
        71.9, 72.03, 72.13, 72.2, 72.3, 72.61, 72.78, 73.2, 73.38, 73.53, 73.53, 73.59, 73.66, 73.9, 73.97, 73.97,
        81.06, 81.49, 82.14, 82.18, 82.21, 82.69, 83.3, 83.4, 83.6, 92.2, 92.2, 92.2, 92.2, 92.2, 92.25, 92.28, 92.28,
        92.3, 92.3, 92.3, 92.3, 92.31, 92.31, 92.32, 92.32, 92.33, 92.36, 92.4,
    ];
    let counts: Vec<f64> = groups(example).unwrap().iter().map(|group| (group.1 * 61.0).round()).collect();
    assert_eq!(counts, [9.0, 24.0, 9.0, 19.0]);
    let mut r = Random(61);
    for case in 0..20_000 {
        let levels: Vec<(f64, f64)> = (0..=r.below(5)).map(|_| (100.0 * r.even(), 2.0 * r.even())).collect();
        let values: Vec<f64> = (0..12 + r.below(139))
            .map(|_| {
                let (mean, stddev) = levels[r.below(levels.len())];
                r.normal(mean, stddev)
            })
            .collect();
        assert!(least(&values).is_none_or(|rows| rows > 4.999), "case {case}: {values:?}");
    }
}
