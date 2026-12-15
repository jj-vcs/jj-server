// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::time::Duration;

/// Parses Go-style duration strings (`"5m"`, `"30s"`, `"1m30s"`, `"500ms"`, `"2h45m"`, `"0"`).
pub fn parse_go_duration(raw: &str) -> Result<Duration, String> {
    let input = raw.trim();
    if input.is_empty() {
        return Err("empty duration".to_string());
    }
    if input.starts_with('-') {
        return Err(format!("duration must be non-negative: {raw:?}"));
    }
    let s = input.strip_prefix('+').unwrap_or(input);
    if s == "0" {
        return Ok(Duration::ZERO);
    }

    let bytes = s.as_bytes();
    let mut idx = 0;
    let mut total_nanos: u128 = 0;
    let mut saw_part = false;

    while idx < bytes.len() {
        let num_start = idx;
        let mut saw_digit = false;
        let mut saw_dot = false;
        while idx < bytes.len() {
            let b = bytes[idx];
            if b.is_ascii_digit() {
                saw_digit = true;
                idx += 1;
            } else if b == b'.' && !saw_dot {
                saw_dot = true;
                idx += 1;
            } else {
                break;
            }
        }
        if !saw_digit {
            return Err(format!("invalid duration {raw:?}: missing number"));
        }
        let num_str = &s[num_start..idx];

        let unit_start = idx;
        while idx < bytes.len() {
            let ch = s[idx..].chars().next().unwrap();
            if ch.is_ascii_digit() || ch == '.' {
                break;
            }
            idx += ch.len_utf8();
        }
        let unit = &s[unit_start..idx];
        let unit_nanos: u128 = match unit {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60 * 1_000_000_000,
            "h" => 3600 * 1_000_000_000,
            "" => return Err(format!("invalid duration {raw:?}: missing unit")),
            other => return Err(format!("invalid duration {raw:?}: unknown unit {other:?}")),
        };

        let part_nanos: u128 = if !saw_dot {
            let whole: u128 = num_str
                .parse()
                .map_err(|_| format!("invalid duration number {num_str:?}"))?;
            whole
                .checked_mul(unit_nanos)
                .ok_or_else(|| format!("duration overflow: {raw:?}"))?
        } else {
            let val: f64 = num_str
                .parse()
                .map_err(|_| format!("invalid duration number {num_str:?}"))?;
            if !val.is_finite() || val < 0.0 {
                return Err(format!("invalid duration number {num_str:?}"));
            }
            (val * (unit_nanos as f64)).round() as u128
        };

        total_nanos = total_nanos
            .checked_add(part_nanos)
            .ok_or_else(|| format!("duration overflow: {raw:?}"))?;
        saw_part = true;
    }

    if !saw_part {
        return Err(format!("invalid duration {raw:?}"));
    }
    let secs = u64::try_from(total_nanos / 1_000_000_000)
        .map_err(|_| format!("duration overflow: {raw:?}"))?;
    let subsec_nanos = (total_nanos % 1_000_000_000) as u32;
    Ok(Duration::new(secs, subsec_nanos))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_standard_go_durations() {
        assert_eq!(parse_go_duration("0").unwrap(), Duration::ZERO);
        assert_eq!(parse_go_duration("5m").unwrap(), Duration::from_secs(300));
        assert_eq!(parse_go_duration("30s").unwrap(), Duration::from_secs(30));
        assert_eq!(parse_go_duration("1m30s").unwrap(), Duration::from_secs(90));
        assert_eq!(
            parse_go_duration("2h45m10s").unwrap(),
            Duration::from_secs(2 * 3600 + 45 * 60 + 10)
        );
        assert_eq!(
            parse_go_duration("500ms").unwrap(),
            Duration::from_millis(500)
        );
        assert_eq!(parse_go_duration("1.5m").unwrap(), Duration::from_secs(90));
        assert_eq!(
            parse_go_duration("250us").unwrap(),
            Duration::from_micros(250)
        );
        assert_eq!(
            parse_go_duration("250µs").unwrap(),
            Duration::from_micros(250)
        );
    }

    #[test]
    fn rejects_invalid_durations() {
        for bad in ["", "-5s", "10", "5d", "abc", "1m-30s"] {
            assert!(
                parse_go_duration(bad).is_err(),
                "expected error for {bad:?}"
            );
        }
    }
}
