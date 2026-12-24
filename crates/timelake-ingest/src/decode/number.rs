//! Numbers from their text, without going through a float: `16777217`, `12.30` and
//! `1767225600.123456` keep every digit.

/// A number scaled to an integer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Scaled {
    /// The integer part of the scaled number.
    pub value: i128,
    /// Whether the scaled number was a whole one, so nothing was cut off.
    pub exact: bool,
}

/// The number written as `text` (digits, a point, an exponent) times `10^scale`. `None` if it
/// isn't a number or has more digits than fit.
pub(super) fn scaled(text: &str, scale: i32) -> Option<Scaled> {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (mantissa, exponent) = match digits.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i32>().ok()?),
        None => (digits, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if whole.is_empty() && fraction.is_empty() {
        return None;
    }
    // Zeros at the end of a fraction change nothing but would count towards the digits that fit.
    let fraction = fraction.trim_end_matches('0');
    let mut value: i128 = 0;
    for c in whole.bytes().chain(fraction.bytes()) {
        let digit = c.is_ascii_digit().then(|| i128::from(c - b'0'))?;
        value = value.checked_mul(10)?.checked_add(digit)?;
    }
    if negative {
        value = -value;
    }
    let shift = exponent.checked_add(scale)?.checked_sub(i32::try_from(fraction.len()).ok()?)?;
    if value == 0 {
        return Some(Scaled { value: 0, exact: true });
    }
    if let Ok(up) = u32::try_from(shift) {
        return Some(Scaled { value: value.checked_mul(10_i128.checked_pow(up)?)?, exact: true });
    }
    // More digits after the point than a number has here: nothing is left of it.
    let Some(divisor) = 10_i128.checked_pow(shift.unsigned_abs()) else {
        return Some(Scaled { value: 0, exact: false });
    };
    Some(Scaled { value: value / divisor, exact: value % divisor == 0 })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scales_without_rounding() {
        let exact = |text, scale| scaled(text, scale).filter(|s| s.exact).map(|s| s.value);
        assert_eq!(exact("9007199254740993", 0), Some(9_007_199_254_740_993));
        assert_eq!(exact("3.0", 0), Some(3));
        assert_eq!(exact("-1.5e3", 0), Some(-1500));
        assert_eq!(exact("12.30", 2), Some(1230));
        assert_eq!(exact("1767225600.123456", 6), Some(1_767_225_600_123_456));
        assert_eq!(exact("0e999999999", 0), Some(0));
        assert_eq!(scaled("3.7", 0), Some(Scaled { value: 3, exact: false }));
        assert_eq!(scaled("1767225600123456789", -3), Some(Scaled { value: 1_767_225_600_123_456, exact: false }));
        assert_eq!(scaled("1e-60", 0), Some(Scaled { value: 0, exact: false }));
        for bad in ["", "-", ".", "1e", "1e400", "abc", "1.2.3", "0x10", " 1", "1e99999999999"] {
            assert_eq!(scaled(bad, 0), None, "{bad:?}");
        }
    }
}
