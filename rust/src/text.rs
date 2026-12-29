//! Canonical text of one value: the same bytes as the SQL that `lakesift.engine.dialects`
//! generates for DuckDB (and, by the same rules, for the databases). Every function appends to
//! `out`. `tests/test_rust_core.py` compares the two on random and awkward values.

/// Appends the decimal digits of `v`.
pub fn unsigned(out: &mut Vec<u8>, mut v: u128) {
    let mut buf = [0u8; 39];
    let mut at = buf.len();
    // 64-bit division is many times faster than 128-bit
    while v > u64::MAX as u128 {
        at -= 1;
        buf[at] = b'0' + (v % 10) as u8;
        v /= 10;
    }
    let mut w = v as u64;
    loop {
        at -= 1;
        buf[at] = b'0' + (w % 10) as u8;
        w /= 10;
        if w == 0 {
            break;
        }
    }
    out.extend_from_slice(&buf[at..]);
}

pub fn integer(out: &mut Vec<u8>, v: i128) {
    if v < 0 {
        out.push(b'-');
    }
    unsigned(out, v.unsigned_abs());
}

/// `v * 10^zeros`, with the zeros appended as digits, so that nothing can overflow.
pub fn integer_times_ten(out: &mut Vec<u8>, v: i128, zeros: usize) {
    integer(out, v);
    if v != 0 {
        out.resize(out.len() + zeros, b'0');
    }
}

/// The decimal `v * 10^-scale`, plain notation, without trailing zeros.
pub fn decimal(out: &mut Vec<u8>, v: i128, scale: u32) {
    if v < 0 {
        out.push(b'-');
    }
    let mut v = v.unsigned_abs();
    let mut scale = scale;
    if v == 0 {
        scale = 0;
    }
    if v <= u64::MAX as u128 {
        let mut w = v as u64;
        while scale > 0 && w.is_multiple_of(10) {
            w /= 10;
            scale -= 1;
        }
        v = w as u128;
    } else {
        while scale > 0 && v.is_multiple_of(10) {
            v /= 10;
            scale -= 1;
        }
    }
    let start = out.len();
    unsigned(out, v);
    if scale > 0 {
        let scale = scale as usize;
        let digits = out.len() - start;
        if digits <= scale {
            // 0.00123: a zero before the point and the missing zeros after it
            out.splice(start..start, std::iter::repeat_n(b'0', scale + 1 - digits));
        }
        let point = out.len() - scale;
        out.insert(point, b'.');
    }
}

fn exp2(n: i64) -> f64 {
    debug_assert!((-1022..=1023).contains(&n));
    f64::from_bits(((n + 1023) as u64) << 52)
}

/// `Dialect.float_fp`: `[-]MpE` with `|x| = M * 2^(E-52)`, or `0`, `NaN`, `Inf`, `-Inf`.
/// The same double arithmetic as the SQL, so both choose the same `E`.
pub fn float(out: &mut Vec<u8>, x: f64) {
    if x.is_nan() {
        return out.extend_from_slice(b"NaN");
    }
    if x.is_infinite() {
        return out.extend_from_slice(if x > 0.0 { b"Inf" } else { b"-Inf" });
    }
    if x == 0.0 {
        return out.push(b'0');
    }
    if x < 0.0 {
        out.push(b'-');
    }
    let a = x.abs();
    let e = (a.ln() / 2f64.ln() - 0.5).floor() as i64;
    let m = if a < 1e-290 {
        a * exp2(600) * exp2(-548 - e)
    } else {
        a * exp2(52 - e)
    };
    unsigned(out, m as u128);
    out.push(b'p');
    integer(out, e as i128);
}

const POW10: [u128; 39] = {
    let mut t = [1u128; 39];
    let mut i = 1;
    while i < 39 {
        t[i] = t[i - 1] * 10;
        i += 1;
    }
    t
};

/// Whether the finite double `f`, rounded half away from zero to `scale` decimals, is
/// `v * 10^-scale`. Exact: compares integers of up to 191 bits.
fn rounds_to(f: f64, v: i128, scale: u32) -> bool {
    if f == 0.0 {
        return v == 0;
    }
    if v != 0 && (f < 0.0) != (v < 0) {
        return false;
    }
    let bits = f.to_bits();
    let exp = ((bits >> 52) & 0x7ff) as i64;
    let frac = bits & ((1 << 52) - 1);
    let (m, e) = if exp == 0 {
        (frac, -1074)
    } else {
        (frac | 1 << 52, exp - 1075)
    };
    // |f| * 10^scale = m * 10^scale * 2^e = (hi * 2^128 + lo) * 2^e
    let p = POW10[scale as usize];
    let low = (p & u64::MAX as u128) * m as u128;
    let high = (p >> 64) * m as u128 + (low >> 64);
    let (hi, lo) = (high >> 64, (high << 64) | (low & u64::MAX as u128));
    let want = v.unsigned_abs();
    if e >= 0 {
        // f is a whole number; anything that does not fit 128 bits is beyond every DECIMAL
        return hi == 0 && lo.leading_zeros() as i64 >= e && lo << e == want;
    }
    let k = (-e) as u32;
    // add one half and drop k bits
    let (lo, carry, hi) = if k <= 128 {
        let (lo, c) = lo.overflowing_add(1u128 << (k - 1));
        (lo, c, hi)
    } else if k <= 192 {
        (lo, false, hi + (1u128 << (k - 129)))
    } else {
        return want == 0; // less than half a unit
    };
    let hi = hi + carry as u128;
    let got = match k {
        128 => hi,
        129.. => hi >> (k - 128),
        _ if hi >> k != 0 => return false,
        _ => (hi << (128 - k)) | (lo >> k),
    };
    got == want
}

/// The double nearest to `v * 10^-scale`, when rounding it back to `scale` decimals gives the
/// same number (`exact_round_trips` in `lakesift._sql`).
pub fn exact_as_f64(v: i128, scale: u32) -> Option<f64> {
    let a = v.unsigned_abs();
    if a < 1 << 53 && scale <= 22 {
        // both operands are exact doubles, so the division rounds correctly
        let f = v as f64 / POW10[scale as usize] as f64;
        if a < 1 << 51 || rounds_to(f, v, scale) {
            return Some(f);
        }
        return None;
    }
    let f: f64 = format!("{v}e-{scale}").parse().ok()?;
    (f.is_finite() && rounds_to(f, v, scale)).then_some(f)
}

/// The same with the nearest 32-bit float, as a double.
pub fn exact_as_f32(v: i128, scale: u32) -> Option<f64> {
    let a = v.unsigned_abs();
    let f: f32 = if a < 1 << 24 && scale <= 10 {
        v as f32 / POW10[scale as usize] as f32
    } else {
        format!("{v}e-{scale}").parse().ok()?
    };
    let f = f as f64;
    (f.is_finite() && rounds_to(f, v, scale)).then_some(f)
}

/// An exact number compared with a float: the float's text, or `x` and the exact digits when no
/// float equals it.
pub fn exact_as_float(out: &mut Vec<u8>, v: i128, scale: u32, single: bool) {
    let f = if single {
        exact_as_f32(v, scale)
    } else {
        exact_as_f64(v, scale)
    };
    match f {
        Some(f) => float(out, f),
        None => {
            out.push(b'x');
            decimal(out, v, scale);
        }
    }
}

const HEX: &[u8; 16] = b"0123456789abcdef";

pub fn hex(out: &mut Vec<u8>, bytes: &[u8]) {
    out.reserve(bytes.len() * 2);
    for b in bytes {
        out.push(HEX[(b >> 4) as usize]);
        out.push(HEX[(b & 15) as usize]);
    }
}

/// Text with its single quotes doubled.
pub fn quoted(out: &mut Vec<u8>, text: &[u8]) {
    let mut rest = text;
    while let Some(i) = rest.iter().position(|&b| b == b'\'') {
        out.extend_from_slice(&rest[..=i]);
        out.push(b'\'');
        rest = &rest[i + 1..];
    }
    out.extend_from_slice(rest);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(f: impl Fn(&mut Vec<u8>)) -> String {
        let mut v = Vec::new();
        f(&mut v);
        String::from_utf8(v).unwrap()
    }

    #[test]
    fn decimals() {
        for (v, s, want) in [
            (0, 5, "0"),
            (10, 1, "1"),
            (-1, 1, "-0.1"),
            (-10, 2, "-0.1"),
            (123, 5, "0.00123"),
            (100, 0, "100"),
            (12345, 2, "123.45"),
            (i128::MAX, 0, "170141183460469231731687303715884105727"),
            (i128::MIN, 0, "-170141183460469231731687303715884105728"),
            (10i128.pow(37), 38, "0.1"),
            (1, 38, "0.00000000000000000000000000000000000001"),
        ] {
            assert_eq!(text(|o| decimal(o, v, s)), want);
        }
    }

    #[test]
    fn floats() {
        assert_eq!(text(|o| float(o, 1.0)), "9007199254740992p-1");
        assert_eq!(text(|o| float(o, -0.0)), "0");
        assert_eq!(text(|o| float(o, f64::NEG_INFINITY)), "-Inf");
        assert_eq!(text(|o| float(o, 5e-324)), "9007199254740992p-1075");
    }

    #[test]
    fn rounding_back() {
        assert!(rounds_to(0.5, 1, 0) && rounds_to(-0.5, -1, 0) && rounds_to(2.5, 3, 0));
        assert!(!rounds_to(0.5, 0, 0) && !rounds_to(0.49999999999999994, 1, 0));
        assert!(rounds_to(0.125, 13, 2) && !rounds_to(0.125, 12, 2));
        assert!(rounds_to(1e30, 10i128.pow(30) + 19884624838656, 0));
        assert!(rounds_to(5e-324, 0, 38) && !rounds_to(5e-324, 1, 38));
        assert!(!rounds_to(-0.5, 1, 0) && !rounds_to(2.0, -2, 0));
        assert_eq!(exact_as_f64((1 << 53) + 1, 0), None);
        assert_eq!(exact_as_f64(100000000000000006, 18), Some(0.1));
        assert_eq!(exact_as_f64(100000000000000000, 18), None);
        assert_eq!(exact_as_f32(100000001, 9), Some(0.1f32 as f64));
    }

    #[test]
    fn quotes() {
        assert_eq!(text(|o| quoted(o, b"it's ''")), "it''s ''''");
        assert_eq!(text(|o| hex(o, &[0, 0xab, 0xff])), "00abff");
    }
}
