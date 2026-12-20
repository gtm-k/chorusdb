//! Typed values, comparison, and the rule for skipping a chunk.

use alloc::string::String;
use core::cmp::Ordering;

/// The three column types.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ColumnType {
    /// 64-bit signed integer.
    I64,
    /// 64-bit IEEE-754 float. NaN is never stored.
    F64,
    /// UTF-8 string, ordered bytewise.
    Str,
}

impl ColumnType {
    /// The one-byte tag used on the wire.
    pub fn tag(self) -> u8 {
        match self {
            ColumnType::I64 => 0,
            ColumnType::F64 => 1,
            ColumnType::Str => 2,
        }
    }

    /// Inverse of [`ColumnType::tag`].
    ///
    /// * **Ensures:** `from_tag(t.tag()) == Some(t)`; any other byte gives `None`.
    pub fn from_tag(tag: u8) -> Option<ColumnType> {
        match tag {
            0 => Some(ColumnType::I64),
            1 => Some(ColumnType::F64),
            2 => Some(ColumnType::Str),
            _ => None,
        }
    }
}

/// One value of one of the three column types.
#[derive(Clone, Debug, PartialEq)]
pub enum Scalar {
    /// An integer.
    I64(i64),
    /// A float.
    F64(f64),
    /// A string.
    Str(String),
}

impl Scalar {
    /// The type of this value.
    pub fn ty(&self) -> ColumnType {
        match self {
            Scalar::I64(_) => ColumnType::I64,
            Scalar::F64(_) => ColumnType::F64,
            Scalar::Str(_) => ColumnType::Str,
        }
    }

    /// True only for a float NaN.
    pub fn is_nan(&self) -> bool {
        matches!(self, Scalar::F64(v) if v.is_nan())
    }

    /// Order two values.
    ///
    /// * **Requires:** nothing.
    /// * **Ensures:** `Some(o)` iff both values have the same type and neither
    ///   is NaN; then `o` is the usual numeric order for numbers and bytewise
    ///   order for strings. Otherwise `None`.
    pub fn compare(&self, other: &Scalar) -> Option<Ordering> {
        match (self, other) {
            (Scalar::I64(a), Scalar::I64(b)) => Some(a.cmp(b)),
            (Scalar::F64(a), Scalar::F64(b)) => a.partial_cmp(b),
            (Scalar::Str(a), Scalar::Str(b)) => Some(a.as_bytes().cmp(b.as_bytes())),
            _ => None,
        }
    }
}

/// A comparison operator, read as `column <op> value`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CmpOp {
    /// `==`
    Eq,
    /// `!=`
    Ne,
    /// `<`
    Lt,
    /// `<=`
    Le,
    /// `>`
    Gt,
    /// `>=`
    Ge,
}

impl CmpOp {
    /// Does `x <op> v` hold, given `ord = x.compare(v)`?
    pub fn holds(self, ord: Ordering) -> bool {
        match self {
            CmpOp::Eq => ord == Ordering::Equal,
            CmpOp::Ne => ord != Ordering::Equal,
            CmpOp::Lt => ord == Ordering::Less,
            CmpOp::Le => ord != Ordering::Greater,
            CmpOp::Gt => ord == Ordering::Greater,
            CmpOp::Ge => ord != Ordering::Less,
        }
    }
}

/// The skip rule: can any value in `[min, max]` satisfy `x <op> value`?
///
/// A query uses this on a chunk's manifest entry to decide whether the chunk's
/// row group has to be read at all.
///
/// * **Requires:** nothing. (`min <= max` is expected; it is what a valid
///   manifest guarantees.)
/// * **Ensures (soundness):** if there exists `x` with `min <= x <= max` and
///   `x <op> value`, the result is `true`. Equivalently: `false` is returned
///   only when skipping is safe.
/// * **Ensures (conservative on bad input):** if the three values do not all
///   have the same type, or any is NaN, the result is `true` (never skip).
/// * **Ensures (exactness for integers and strings):** when `min <= max` and
///   both bounds are attained by actual values, `true` implies a matching
///   value exists.
pub fn range_may_match(min: &Scalar, max: &Scalar, op: CmpOp, value: &Scalar) -> bool {
    let (lo, hi) = match (min.compare(value), max.compare(value)) {
        (Some(lo), Some(hi)) => (lo, hi),
        _ => return true,
    };
    // lo = min vs value, hi = max vs value.
    match op {
        // value lies inside [min, max]
        CmpOp::Eq => lo != Ordering::Greater && hi != Ordering::Less,
        // only an all-equal range (min == max == value) has no mismatch
        CmpOp::Ne => !(lo == Ordering::Equal && hi == Ordering::Equal),
        // the smallest value is below `value`
        CmpOp::Lt => lo == Ordering::Less,
        CmpOp::Le => lo != Ordering::Greater,
        // the largest value is above `value`
        CmpOp::Gt => hi == Ordering::Greater,
        CmpOp::Ge => hi != Ordering::Less,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::string::ToString;

    const OPS: [CmpOp; 6] = [CmpOp::Eq, CmpOp::Ne, CmpOp::Lt, CmpOp::Le, CmpOp::Gt, CmpOp::Ge];

    #[test]
    fn tags_round_trip() {
        for t in [ColumnType::I64, ColumnType::F64, ColumnType::Str] {
            assert_eq!(ColumnType::from_tag(t.tag()), Some(t));
        }
        assert_eq!(ColumnType::from_tag(3), None);
    }

    #[test]
    fn compare_rules() {
        assert_eq!(Scalar::I64(1).compare(&Scalar::I64(2)), Some(Ordering::Less));
        assert_eq!(Scalar::F64(-0.0).compare(&Scalar::F64(0.0)), Some(Ordering::Equal));
        assert_eq!(Scalar::F64(f64::NAN).compare(&Scalar::F64(0.0)), None);
        assert_eq!(Scalar::I64(1).compare(&Scalar::F64(1.0)), None);
        assert_eq!(Scalar::Str("a".to_string()).compare(&Scalar::Str("b".to_string())), Some(Ordering::Less));
    }

    /// Exhaustive check on a small integer domain: the skip rule is sound
    /// (never skips a range that contains a match) and exact.
    #[test]
    fn skip_rule_is_sound_and_exact_on_integers() {
        for min in -3i64..=3 {
            for max in min..=3 {
                for v in -4i64..=4 {
                    for op in OPS {
                        let exists = (min..=max).any(|x| op.holds(x.cmp(&v)));
                        let got = range_may_match(&Scalar::I64(min), &Scalar::I64(max), op, &Scalar::I64(v));
                        assert_eq!(got, exists, "min={min} max={max} v={v} op={op:?}");
                    }
                }
            }
        }
    }

    /// Soundness on floats, sampling the range including its end points.
    #[test]
    fn skip_rule_is_sound_on_floats() {
        let grid = [-2.0f64, -1.0, -0.5, 0.0, 0.25, 1.0, 2.0];
        for &min in &grid {
            for &max in grid.iter().filter(|m| **m >= min) {
                for &v in &grid {
                    for op in OPS {
                        let got = range_may_match(&Scalar::F64(min), &Scalar::F64(max), op, &Scalar::F64(v));
                        for &x in grid.iter().filter(|x| **x >= min && **x <= max) {
                            if op.holds(x.partial_cmp(&v).unwrap()) {
                                assert!(got, "unsound: min={min} max={max} v={v} op={op:?} x={x}");
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn skip_rule_on_strings() {
        let s = |x: &str| Scalar::Str(x.to_string());
        assert!(range_may_match(&s("b"), &s("d"), CmpOp::Eq, &s("c")));
        assert!(!range_may_match(&s("b"), &s("d"), CmpOp::Eq, &s("e")));
        assert!(!range_may_match(&s("b"), &s("d"), CmpOp::Lt, &s("b")));
        assert!(range_may_match(&s("b"), &s("d"), CmpOp::Le, &s("b")));
        assert!(!range_may_match(&s("b"), &s("b"), CmpOp::Ne, &s("b")));
    }

    #[test]
    fn never_skips_on_type_mismatch_or_nan() {
        let i = Scalar::I64(5);
        let f = Scalar::F64(5.0);
        let nan = Scalar::F64(f64::NAN);
        for op in OPS {
            assert!(range_may_match(&i, &i, op, &f));
            assert!(range_may_match(&f, &f, op, &nan));
            assert!(range_may_match(&nan, &f, op, &f));
        }
    }
}
