//! TTL — port of `zql/src/query/ttl.ts`.
//!
//! Time To Live for query expiration. Parsed to milliseconds.

/// Default TTL: 5 minutes.
pub const DEFAULT_TTL_MS: usize = 1_000 * 60 * 5;
/// Max TTL: 10 minutes.
pub const MAX_TTL_MS: usize = 1_000 * 60 * 10;

/// Parse a TTL string (e.g. "5m", "1h", "forever", "none") into milliseconds.
/// Port of TS `parseTTL` (ttl.ts:40).
pub fn parse_ttl(ttl: &str) -> i64 {
    if ttl == "none" {
        return 0;
    }
    if ttl == "forever" {
        return -1;
    }

    let unit = ttl.chars().last().unwrap_or('0');
    let multiplier = match unit {
        's' => 1000.0,
        'm' => 60.0 * 1000.0,
        'h' => 60.0 * 60.0 * 1000.0,
        'd' => 24.0 * 60.0 * 60.0 * 1000.0,
        'y' => 365.0 * 24.0 * 60.0 * 60.0 * 1000.0,
        // No unit suffix: outside the TS TTL type contract (TS computes
        // `Number(slice) * undefined` = NaN there). Both Rust ports extend
        // this defensively and MUST agree with each other — f64, matching the
        // upstream `rust-cvr` TTL port's `Number(...)` semantics (the previous
        // i64 parse dropped fractional inputs to 0).
        _ => return ttl.parse::<f64>().map(|n| n as i64).unwrap_or(0),
    };

    let num_str = &ttl[..ttl.len() - 1];
    let num: f64 = num_str.parse::<f64>().unwrap_or(0.0);
    (num * multiplier) as i64
}

/// Clamp TTL to the maximum allowed (10 minutes).
/// Port of TS `clampTTL` (ttl.ts:95).
pub fn clamp_ttl(ttl: &str) -> i64 {
    let parsed = parse_ttl(ttl);
    if parsed == -1 || parsed > MAX_TTL_MS as i64 {
        return MAX_TTL_MS as i64;
    }
    parsed
}

/// Compare two TTL values by their parsed millisecond values.
/// Returns positive if a > b, negative if a < b, 0 if equal.
/// Port of TS `compareTTL` (ttl.ts:63).
pub fn compare_ttl(a: &str, b: &str) -> i64 {
    let ap = parse_ttl(a);
    let bp = parse_ttl(b);
    if ap == -1 && bp != -1 {
        return 1;
    }
    if ap != -1 && bp == -1 {
        return -1;
    }
    ap - bp
}

#[cfg(test)]
mod tests {
    /// Upstream pinned this file against the second TTL port in `rust-cvr`
    /// (not vendored). Keep the values that cross-check established, in
    /// particular the unit-less fractional fallback ("1500.5" -> 1500).
    #[test]
    fn parse_ttl_values() {
        let cases: &[(&str, i64)] = &[
            ("none", 0),
            ("forever", -1),
            ("5s", 5_000),
            ("1.5m", 90_000),
            ("2h", 7_200_000),
            ("0.25h", 900_000),
            ("12345", 12_345),
            ("1500.5", 1_500),
            ("", 0),
        ];
        for &(s, want) in cases {
            assert_eq!(super::parse_ttl(s), want, "parse_ttl({s:?})");
        }
    }
}
