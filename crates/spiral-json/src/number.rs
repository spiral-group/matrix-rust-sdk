// Copyright 2026 the Spiral authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A double as Foundation's `JSONSerialization` writes it: C's `%.17g`.
//!
//! The state budget is measured in encoded bytes, and the operation it stops
//! at has to be the same on every phone, so this is part of the contract and
//! not a matter of taste.

use std::fmt::Write as _;

/// The digits `%.17g` shows before it drops trailing zeros.
const PRECISION: i32 = 17;

/// Below this every whole double is its own exact digits.
const WHOLE: f64 = 1e15;

/// Append `%.17g` of a finite `value` to `out`.
pub fn write_double(value: f64, out: &mut String) {
    // `write!` into a `String` cannot fail.
    if value == 0.0 {
        out.push_str(if value.is_sign_negative() { "-0" } else { "0" });
        return;
    }
    if value.abs() < WHOLE && value.fract() == 0.0 {
        // Exact below `WHOLE`.
        let _ = write!(out, "{}", value as i64);
        return;
    }

    let scientific = format!("{value:.16e}");
    let (mantissa, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    let mantissa = match mantissa.strip_prefix('-') {
        Some(positive) => {
            out.push('-');
            positive
        }
        None => mantissa,
    };
    let (first, rest) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let rest = rest.trim_end_matches('0');

    if !(-4..PRECISION).contains(&exponent) {
        out.push_str(first);
        if !rest.is_empty() {
            out.push('.');
            out.push_str(rest);
        }
        let sign = if exponent < 0 { '-' } else { '+' };
        let _ = write!(out, "e{sign}{:02}", exponent.unsigned_abs());
        return;
    }

    let Ok(whole) = usize::try_from(exponent) else {
        out.push_str("0.");
        for _ in 1..exponent.unsigned_abs() {
            out.push('0');
        }
        out.push_str(first);
        out.push_str(rest);
        return;
    };

    out.push_str(first);
    let (before, after) = rest.split_at_checked(whole).unwrap_or((rest, ""));
    out.push_str(before);
    for _ in before.len()..whole {
        out.push('0');
    }
    if !after.is_empty() {
        out.push('.');
        out.push_str(after);
    }
}

#[cfg(test)]
mod tests {
    use super::write_double;

    fn written(value: f64) -> String {
        let mut out = String::new();
        write_double(value, &mut out);
        out
    }

    #[test]
    fn whole_numbers_are_written_whole_up_to_seventeen_digits() {
        assert_eq!(written(-5.0), "-5");
        assert_eq!(written(1e16), "10000000000000000");
        assert_eq!(written(12345678901234568.0), "12345678901234568");
        assert_eq!(written(1e17), "1e+17");
        assert_eq!(written(1e100), "1e+100");
    }

    #[test]
    fn fractions_show_seventeen_significant_digits() {
        assert_eq!(written(0.1), "0.10000000000000001");
        assert_eq!(written(-1.5), "-1.5");
        assert_eq!(written(0.0001), "0.0001");
        assert_eq!(written(0.00001), "1.0000000000000001e-05");
        assert_eq!(written(1234567890123456.5), "1234567890123456.5");
    }

    #[test]
    fn zero_keeps_its_sign() {
        assert_eq!(written(0.0), "0");
        assert_eq!(written(-0.0), "-0");
    }
}
