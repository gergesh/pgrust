//! Row-set signature hashing — the subset of upstream `rust-cvr`'s
//! `hash.rs` (port of `packages/shared/src/hash.ts`), `row_key.rs` (port of
//! `zero-cache/src/types/row-key.ts`) and `row_set_signature.rs` that the
//! engine needs to compute TS-compatible `rowIDSignatureUnit` values.
//!
//! The upstream per-thread `rowIDString` memo is dropped: the engine calls
//! this once per emitted row, never repeatedly for the same row id, and the
//! memo is output-transparent.

use serde_json::Value;

use super::string_compare::string_compare;

/// Mirrors TS `h64(s) = h128_with_words(s, 2)`. Returns a `u64` whose high
/// 32 bits are xxHash32(s, 0) and low 32 bits are xxHash32(s, 1).
///
/// TS was written when `js-xxhash` only exposed `xxHash32`, so the project
/// chains 32-bit seeds for byte compatibility; do NOT switch to `xxh3_64`.
pub fn h64(s: &str) -> u64 {
    use xxhash_rust::xxh32::xxh32;
    let data = s.as_bytes();
    let hi = xxh32(data, 0) as u64;
    let lo = xxh32(data, 1) as u64;
    (hi << 32) | lo
}

/// Append `v`'s compact JSON to `buf`. Serializing a `str`/`Value` into a
/// `Vec<u8>` cannot fail.
fn write_json<T: serde::Serialize + ?Sized>(buf: &mut Vec<u8>, v: &T) {
    serde_json::to_writer(buf, v).expect("serializing a str/Value into a Vec<u8> is infallible");
}

/// Mirrors TS `rowIDString({schema, table, rowKey})`:
/// `JSON.stringify([schema, table, k1, v1, ..., kn, vn])` with the key/value
/// pairs in `normalizedKeyOrder` (JS string order, i.e. [`string_compare`]).
pub fn row_id_string<'a>(
    schema: &str,
    table: &str,
    row_key: impl IntoIterator<Item = (&'a str, &'a Value)>,
) -> String {
    let mut entries: Vec<(&str, &Value)> = row_key.into_iter().collect();
    entries.sort_by(|a, b| string_compare(a.0, b.0));
    let mut buf: Vec<u8> = Vec::with_capacity(32 + entries.len() * 16);
    buf.push(b'[');
    write_json(&mut buf, schema);
    buf.push(b',');
    write_json(&mut buf, table);
    for (k, v) in entries {
        buf.push(b',');
        write_json(&mut buf, k);
        buf.push(b',');
        write_json(&mut buf, v);
    }
    buf.push(b']');
    String::from_utf8(buf).expect("serde_json only emits valid UTF-8")
}

/// Mirrors TS `rowIDSignatureUnit(id) = h64(rowIDString(id))`.
pub fn row_id_signature_unit<'a>(
    schema: &str,
    table: &str,
    row_key: impl IntoIterator<Item = (&'a str, &'a Value)>,
) -> u64 {
    h64(&row_id_string(schema, table, row_key))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn h64_is_two_chained_xxhash32_words() {
        use xxhash_rust::xxh32::xxh32;
        let s = "hello";
        let hi = xxh32(s.as_bytes(), 0) as u64;
        let lo = xxh32(s.as_bytes(), 1) as u64;
        assert_eq!(h64(s), (hi << 32) | lo);
        assert_eq!(xxh32(b"", 0), 0x02cc5d05);
    }

    #[test]
    fn row_id_string_sorts_keys_in_js_order() {
        let a = Value::from(1);
        let b = Value::from("x");
        let s = row_id_string("", "t", [("b", &b), ("a", &a)]);
        assert_eq!(s, r#"["","t","a",1,"b","x"]"#);
    }
}
