//! Value mapping between Postgres datums and `zql_ivm` values
//! (docs/design/reactive.md, "Value mapping").
//!
//! `zql_ivm::ivm::data::Value` has JS semantics (Null/Bool/F64/Str/Json), as
//! in Zero. Numbers become F64; int8/numeric outside ±2^53 are rejected rather
//! than silently rounded; timestamps and dates become epoch milliseconds
//! (Zero's convention); json/jsonb become parsed JSON; every other type is its
//! text output. The reverse direction renders a value as a SQL literal typed
//! for the column it is compared with.

use std::sync::Arc;

use datum::Datum;
use mcx::Mcx;
use types_core::{
    Oid, BOOLOID, DATEOID, FLOAT4OID, FLOAT8OID, INT2OID, INT4OID, INT8OID, InvalidOid, JSONBOID,
    JSONOID, NUMERICOID, OIDOID, TIMESTAMPOID, TIMESTAMPTZOID,
};
use types_error::{PgError, PgResult, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE};
use zql_ivm::ivm::data::Value;
use zql_ivm::ivm::schema::ColumnType;

/// Largest integer an f64 represents exactly (JS `Number.MAX_SAFE_INTEGER`).
const MAX_SAFE_INTEGER: i64 = 9_007_199_254_740_991;

/// Milliseconds between the Unix epoch and the Postgres epoch (2000-01-01).
const PG_EPOCH_MS: f64 = 946_684_800_000.0;

/// How a column's values map to IVM values and back to SQL.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ColKind {
    Bool,
    Int,
    Float,
    Numeric,
    Json,
    Timestamp,
    TimestampTz,
    Date,
    /// Everything else, via the type's text I/O.
    Text,
}

impl ColKind {
    pub(crate) fn of(typoid: Oid) -> ColKind {
        match typoid {
            BOOLOID => ColKind::Bool,
            INT2OID | INT4OID | INT8OID | OIDOID => ColKind::Int,
            FLOAT4OID | FLOAT8OID => ColKind::Float,
            NUMERICOID => ColKind::Numeric,
            JSONOID | JSONBOID => ColKind::Json,
            TIMESTAMPOID => ColKind::Timestamp,
            TIMESTAMPTZOID => ColKind::TimestampTz,
            DATEOID => ColKind::Date,
            _ => ColKind::Text,
        }
    }

    pub(crate) fn column_type(self, optional: bool) -> ColumnType {
        match self {
            ColKind::Bool => ColumnType::Boolean { optional },
            ColKind::Int
            | ColKind::Float
            | ColKind::Numeric
            | ColKind::Timestamp
            | ColKind::TimestampTz
            | ColKind::Date => ColumnType::Number { optional },
            ColKind::Json => ColumnType::Json { optional },
            ColKind::Text => ColumnType::String { optional },
        }
    }
}

/// One column of a subscribed table.
#[derive(Clone, Debug)]
pub(crate) struct ColMeta {
    pub name: Arc<str>,
    pub attnum: i16,
    pub typoid: Oid,
    pub kind: ColKind,
    pub not_null: bool,
    /// The type is collatable: ordering comparisons use `COLLATE "C"` so SQL
    /// order matches the engine's byte-order string comparison.
    pub collatable: bool,
}

fn out_of_range(what: &str) -> Box<PgError> {
    Box::new(
        PgError::error(format!("pg_reactive: value {what} is outside of supported bounds (±2^53)"))
            .with_sqlstate(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
    )
}

fn safe_int(n: i64) -> PgResult<Value> {
    if !(-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(&n) {
        return Err(out_of_range(&n.to_string()));
    }
    Ok(Value::F64(n as f64))
}

/// The type's text output (C `OidOutputFunctionCall`).
fn output_text(mcx: Mcx<'_>, d: Datum, typoid: Oid) -> PgResult<String> {
    let (foutoid, _typisvarlena) = lsyscache::typ::getTypeOutputInfo(typoid)?;
    let mut finfo = fmgr_core::fmgr_info(foutoid)?;
    let out = types_fmgr::function_call1_coll_in(&mut finfo, InvalidOid, mcx, d)?;
    // SAFETY: type output functions return a NUL-terminated cstring datum
    // allocated in mcx (the SPI_getvalue precedent).
    let s = unsafe { core::ffi::CStr::from_ptr(out.as_usize() as *const core::ffi::c_char) };
    Ok(String::from_utf8_lossy(s.to_bytes()).into_owned())
}

/// JSON text to a value: scalars become scalars, containers stay JSON (the
/// `JSON.parse` semantics Zero applies to json columns).
pub(crate) fn json_text_to_value(text: &str) -> PgResult<Value> {
    let parsed: serde_json::Value = serde_json::from_str(text)
        .map_err(|e| Box::new(PgError::error(format!("pg_reactive: invalid JSON value: {e}"))))?;
    Ok(match parsed {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Bool(b),
        serde_json::Value::Number(n) => Value::F64(n.as_f64().unwrap_or(f64::NAN)),
        serde_json::Value::String(s) => Value::Str(Arc::from(s)),
        other => Value::Json(Arc::from(other.to_string())),
    })
}

fn timestamp_ms(micros: i64) -> Value {
    // DT_NOBEGIN / DT_NOEND (±infinity).
    match micros {
        i64::MIN => Value::F64(f64::NEG_INFINITY),
        i64::MAX => Value::F64(f64::INFINITY),
        us => Value::F64(us as f64 / 1000.0 + PG_EPOCH_MS),
    }
}

/// Convert one attribute to an IVM value.
pub(crate) fn datum_to_value(mcx: Mcx<'_>, d: Datum, isnull: bool, typoid: Oid) -> PgResult<Value> {
    if isnull {
        return Ok(Value::Null);
    }
    Ok(match typoid {
        BOOLOID => Value::Bool(d.as_bool()),
        INT2OID => Value::F64(d.as_i16() as f64),
        INT4OID => Value::F64(d.as_i32() as f64),
        OIDOID => Value::F64(d.as_oid() as f64),
        INT8OID => safe_int(d.as_i64())?,
        FLOAT4OID => Value::F64(d.as_f32() as f64),
        FLOAT8OID => Value::F64(d.as_f64()),
        TIMESTAMPOID | TIMESTAMPTZOID => timestamp_ms(d.as_i64()),
        DATEOID => match d.as_i32() {
            i32::MIN => Value::F64(f64::NEG_INFINITY),
            i32::MAX => Value::F64(f64::INFINITY),
            days => Value::F64(days as f64 * 86_400_000.0 + PG_EPOCH_MS),
        },
        NUMERICOID => {
            let text = output_text(mcx, d, typoid)?;
            let n: f64 = text.parse().map_err(|_| out_of_range(&text))?;
            if n.fract() == 0.0 && n.abs() > MAX_SAFE_INTEGER as f64 {
                return Err(out_of_range(&text));
            }
            Value::F64(n)
        }
        JSONOID | JSONBOID => json_text_to_value(&output_text(mcx, d, typoid)?)?,
        _ => Value::Str(Arc::from(output_text(mcx, d, typoid)?)),
    })
}

/// A value as JSON (for `row_key` / `row` in poll output).
pub(crate) fn value_to_json(v: &Value) -> serde_json::Value {
    serde_json::to_value(v).unwrap_or(serde_json::Value::Null)
}

/// `E'...'` string literal: independent of `standard_conforming_strings`.
pub(crate) fn quote_literal(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 3);
    out.push_str("E'");
    for c in s.chars() {
        match c {
            '\'' => out.push_str("''"),
            '\\' => out.push_str("\\\\"),
            c => out.push(c),
        }
    }
    out.push('\'');
    out
}

pub(crate) fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

fn number_literal(n: f64) -> String {
    if n.is_nan() {
        "'NaN'::float8".to_string()
    } else if n.is_infinite() {
        if n > 0.0 { "'Infinity'::float8" } else { "'-Infinity'::float8" }.to_string()
    } else if n.fract() == 0.0 && n.abs() < 1e18 {
        format!("{}", n as i64)
    } else {
        // Rust's shortest round-trip formatting; no exponent for PG numeric.
        let s = format!("{n}");
        if s.contains('e') { format!("{n:.17}") } else { s }
    }
}

fn epoch_ms_expr(ms: f64, kind: ColKind) -> String {
    if !ms.is_finite() {
        let inf = if ms > 0.0 { "infinity" } else { "-infinity" };
        return match kind {
            ColKind::Timestamp => format!("'{inf}'::timestamp"),
            ColKind::Date => format!("'{inf}'::date"),
            _ => format!("'{inf}'::timestamptz"),
        };
    }
    let base = format!("({} * interval '1 millisecond')", number_literal(ms));
    match kind {
        ColKind::Timestamp => format!("(timestamp 'epoch' + {base})"),
        ColKind::Date => format!("((timestamp 'epoch' + {base})::date)"),
        _ => format!("(timestamptz 'epoch' + {base})"),
    }
}

/// Render `v` as a SQL expression comparable with a column of `col`'s type
/// (`None`: a literal compared with another literal, typed by its value).
pub(crate) fn sql_literal(v: &Value, col: Option<&ColMeta>) -> String {
    let kind = col.map(|c| c.kind);
    match v {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => if *b { "true" } else { "false" }.to_string(),
        Value::F64(n) => match kind {
            Some(k @ (ColKind::Timestamp | ColKind::TimestampTz | ColKind::Date)) => {
                epoch_ms_expr(*n, k)
            }
            Some(ColKind::Text) => quote_literal(&js_number(*n)),
            Some(ColKind::Json) => format!("{}::jsonb", quote_literal(&js_number(*n))),
            _ => number_literal(*n),
        },
        Value::Str(s) => match kind {
            Some(ColKind::Json) => {
                format!("{}::jsonb", quote_literal(&serde_json::Value::String(s.to_string()).to_string()))
            }
            // Untyped literal: resolves to the column's type.
            Some(_) => quote_literal(s),
            None => format!("{}::text", quote_literal(s)),
        },
        Value::Json(j) => format!("{}::jsonb", quote_literal(j)),
    }
}

fn js_number(n: f64) -> String {
    serde_json::to_string(&Value::F64(n)).unwrap_or_else(|_| "null".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literal_quoting() {
        assert_eq!(quote_literal("it's"), "E'it''s'");
        assert_eq!(quote_literal("a\\b"), "E'a\\\\b'");
        assert_eq!(quote_ident("we\"ird"), "\"we\"\"ird\"");
    }

    #[test]
    fn numbers() {
        assert_eq!(number_literal(5.0), "5");
        assert_eq!(number_literal(-2.5), "-2.5");
        assert_eq!(number_literal(f64::NAN), "'NaN'::float8");
    }

    #[test]
    fn timestamps_are_epoch_ms() {
        assert_eq!(timestamp_ms(0), Value::F64(PG_EPOCH_MS));
        assert_eq!(timestamp_ms(1_000), Value::F64(PG_EPOCH_MS + 1.0));
    }
}
