//! FetchRequest → Postgres SELECT. A port of `zql_ivm`'s
//! `sqlite/query_builder.rs` (itself a port of zqlite's query-builder.ts).
//!
//! Differences from the SQLite original, all to make SQL results agree with
//! the engine's in-memory comparisons (`compare_values`), which the overlay
//! merge relies on:
//! - values are inlined as typed literals (values.rs) instead of `?` params;
//! - NULL sorts first ascending (`NULLS FIRST` / `NULLS LAST`), as in SQLite
//!   and in `compare_values`;
//! - collatable columns order and range-compare under `COLLATE "C"`
//!   (byte order, like `compare_values` on strings);
//! - SQLite `IS` / `IS NOT` between values become `IS [NOT] DISTINCT FROM`;
//! - `IN` over a JSON array literal becomes an inline value list.
//!
//! LIMIT is never pushed down (see the original: Take/Cap apply it after
//! EXISTS filtering).

use types_error::{PgError, PgResult, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_UNDEFINED_COLUMN};
use zql_ivm::builder::ast::{Condition, SimpleCondition, ValuePosition};
use zql_ivm::ivm::constraint::MultiConstraint;
use zql_ivm::ivm::data::Value;
use zql_ivm::ivm::operator::{Basis, FetchRequest, Start};

use crate::catalog::TableMeta;
use crate::values::{quote_ident, sql_literal, ColMeta};

fn unknown_column(meta: &TableMeta, col: &str) -> Box<PgError> {
    Box::new(
        PgError::error(format!(
            "pg_reactive: column \"{col}\" of table \"{}\" does not exist",
            meta.name
        ))
        .with_sqlstate(ERRCODE_UNDEFINED_COLUMN),
    )
}

fn column<'a>(meta: &'a TableMeta, col: &str) -> PgResult<&'a ColMeta> {
    meta.column(col).ok_or_else(|| unknown_column(meta, col))
}

/// Column reference for ordering comparisons.
fn ordered_ref(c: &ColMeta) -> String {
    if c.collatable {
        format!("{} COLLATE \"C\"", quote_ident(&c.name))
    } else {
        quote_ident(&c.name)
    }
}

pub(crate) fn build_select(
    meta: &TableMeta,
    req: &FetchRequest,
    filters: Option<&Condition>,
    order: &[(String, String)],
    reverse: bool,
) -> PgResult<String> {
    let mut sql = String::from("SELECT ");
    for (i, c) in meta.columns.iter().enumerate() {
        if i > 0 {
            sql.push(',');
        }
        sql.push_str(&quote_ident(&c.name));
    }
    sql.push_str(" FROM ");
    sql.push_str(&meta.qualified);

    let mut where_clauses: Vec<String> = Vec::new();

    if let Some(constraint) = &req.constraint {
        // Sorted for a stable SQL text (the map iterates in hash order).
        let mut keys: Vec<&String> = constraint.keys().collect();
        keys.sort();
        for key in keys {
            let c = column(meta, key)?;
            where_clauses.push(format!(
                "{} = {}",
                quote_ident(key),
                sql_literal(&constraint[key], Some(c))
            ));
        }
    }

    for mc in &req.multi_constraints {
        if !mc.is_empty() {
            where_clauses.push(multi_constraint_to_sql(meta, mc)?);
        }
    }

    if let Some(start) = &req.start {
        if !order.is_empty() {
            where_clauses.push(gather_start_constraints(meta, start, reverse, order)?);
        }
    }

    if let Some(filters) = filters {
        let f = condition_to_sql(meta, filters)?;
        if !f.is_empty() {
            where_clauses.push(f);
        }
    }

    if !where_clauses.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&where_clauses.join(" AND "));
    }

    if !order.is_empty() {
        sql.push_str(" ORDER BY ");
        for (i, (col, dir)) in order.iter().enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }
            let c = column(meta, col)?;
            let asc = (dir == "asc") != reverse;
            sql.push_str(&ordered_ref(c));
            sql.push_str(if asc { " ASC NULLS FIRST" } else { " DESC NULLS LAST" });
        }
    }
    Ok(sql)
}

fn multi_constraint_to_sql(meta: &TableMeta, mc: &MultiConstraint) -> PgResult<String> {
    let mut keys: Vec<&String> = mc[0].keys().collect();
    keys.sort();
    let cols = keys.iter().map(|k| column(meta, k)).collect::<PgResult<Vec<_>>>()?;
    let tuple = |constraint: &zql_ivm::ivm::constraint::Constraint| -> String {
        let vals: Vec<String> = keys
            .iter()
            .zip(&cols)
            .map(|(k, c)| sql_literal(constraint.get(k.as_str()).unwrap_or(&Value::Null), Some(c)))
            .collect();
        if vals.len() == 1 { vals[0].clone() } else { format!("({})", vals.join(", ")) }
    };
    let lhs = if keys.len() == 1 {
        quote_ident(keys[0])
    } else {
        format!("({})", keys.iter().map(|k| quote_ident(k)).collect::<Vec<_>>().join(", "))
    };
    let list: Vec<String> = mc.iter().map(tuple).collect();
    Ok(format!("{lhs} IN ({})", list.join(", ")))
}

/// Port of `gatherStartConstraints`: for `after` (a=1, b=2) with [a asc, b desc]:
/// `(a > 1) OR (a = 1 AND b < 2)`, plus the exact match for `at`.
fn gather_start_constraints(
    meta: &TableMeta,
    start: &Start,
    reverse: bool,
    order: &[(String, String)],
) -> PgResult<String> {
    let from = &start.row;
    let mut constraints: Vec<String> = Vec::new();
    for i in 0..order.len() {
        let mut group: Vec<String> = Vec::new();
        for (j, (field, dir)) in order.iter().enumerate().take(i + 1) {
            let c = column(meta, field)?;
            let val = from.get(field.as_str()).unwrap_or(&Value::Null);
            if j == i {
                let greater = (dir == "asc") != reverse;
                group.push(nullable_aware_range(c, val, greater));
            } else {
                group.push(nullable_aware_equality(c, val));
            }
        }
        constraints.push(format!("({})", group.join(" AND ")));
    }
    if start.basis == Basis::At {
        let group = order
            .iter()
            .map(|(field, _)| {
                let c = column(meta, field)?;
                Ok(nullable_aware_equality(c, from.get(field.as_str()).unwrap_or(&Value::Null)))
            })
            .collect::<PgResult<Vec<_>>>()?;
        constraints.push(format!("({})", group.join(" AND ")));
    }
    Ok(format!("({})", constraints.join(" OR ")))
}

fn nullable_aware_equality(c: &ColMeta, v: &Value) -> String {
    if v.is_null() {
        format!("{} IS NULL", quote_ident(&c.name))
    } else if !c.not_null {
        format!("{} IS NOT DISTINCT FROM {}", quote_ident(&c.name), sql_literal(v, Some(c)))
    } else {
        format!("{} = {}", quote_ident(&c.name), sql_literal(v, Some(c)))
    }
}

/// NULL is the smallest value (`compare_values`), so "greater than NULL" is
/// every non-NULL row and "less than x" includes NULLs.
fn nullable_aware_range(c: &ColMeta, v: &Value, greater: bool) -> String {
    let col = ordered_ref(c);
    if greater {
        if v.is_null() {
            // SQLite original: `(? IS NULL OR col > ?)` with NULL → TRUE.
            "TRUE".to_string()
        } else {
            format!("{col} > {}", sql_literal(v, Some(c)))
        }
    } else if v.is_null() {
        // SQLite original: `(col IS NULL OR col < ?)` with NULL matches the
        // NULL rows; the overlay matcher (`sql_start_matches`) agrees.
        format!("{} IS NULL", quote_ident(&c.name))
    } else if !c.not_null {
        format!("({} IS NULL OR {col} < {})", quote_ident(&c.name), sql_literal(v, Some(c)))
    } else {
        format!("{col} < {}", sql_literal(v, Some(c)))
    }
}

fn unsupported_op(op: &str) -> Box<PgError> {
    Box::new(
        PgError::error(format!("pg_reactive: unsupported condition operator \"{op}\""))
            .with_sqlstate(ERRCODE_FEATURE_NOT_SUPPORTED),
    )
}

/// Port of `filtersToSQL`. Correlated subqueries were already stripped into
/// Exists operators by the builder.
pub(crate) fn condition_to_sql(meta: &TableMeta, cond: &Condition) -> PgResult<String> {
    Ok(match cond {
        Condition::Simple(s) => simple_condition_to_sql(meta, s)?,
        Condition::And(conds) if conds.is_empty() => "TRUE".to_string(),
        Condition::Or(conds) if conds.is_empty() => "FALSE".to_string(),
        Condition::And(conds) | Condition::Or(conds) => {
            let sep = if matches!(cond, Condition::And(_)) { " AND " } else { " OR " };
            let parts = conds
                .iter()
                .map(|c| condition_to_sql(meta, c))
                .collect::<PgResult<Vec<_>>>()?;
            format!("({})", parts.join(sep))
        }
        Condition::CorrelatedSubquery(_) => "TRUE".to_string(),
    })
}

fn position_sql(meta: &TableMeta, vp: &ValuePosition, other: Option<&ColMeta>) -> PgResult<String> {
    Ok(match vp {
        ValuePosition::Column { name } => quote_ident(&column(meta, name)?.name),
        ValuePosition::Literal { value } => sql_literal(value, other),
    })
}

fn position_column<'a>(meta: &'a TableMeta, vp: &ValuePosition) -> PgResult<Option<&'a ColMeta>> {
    match vp {
        ValuePosition::Column { name } => Ok(Some(column(meta, name)?)),
        ValuePosition::Literal { .. } => Ok(None),
    }
}

fn simple_condition_to_sql(meta: &TableMeta, s: &SimpleCondition) -> PgResult<String> {
    let op = s.op.as_str();
    let lcol = position_column(meta, &s.left)?;
    let rcol = position_column(meta, &s.right)?;
    // A literal is typed by the column on the other side.
    let left = position_sql(meta, &s.left, rcol)?;

    match op {
        "IN" | "NOT IN" => {
            let items: Vec<Value> = match &s.right {
                ValuePosition::Literal { value: Value::Json(json) } => {
                    match serde_json::from_str::<serde_json::Value>(json) {
                        Ok(serde_json::Value::Array(a)) => a
                            .iter()
                            .map(|e| crate::values::json_text_to_value(&e.to_string()))
                            .collect::<PgResult<Vec<_>>>()?,
                        _ => return Err(unsupported_op(op)),
                    }
                }
                ValuePosition::Literal { value: Value::Null } => Vec::new(),
                ValuePosition::Literal { value } => vec![value.clone()],
                ValuePosition::Column { .. } => return Err(unsupported_op(op)),
            };
            if items.is_empty() {
                return Ok(if op == "IN" { "FALSE" } else { "TRUE" }.to_string());
            }
            let list: Vec<String> = items.iter().map(|v| sql_literal(v, lcol)).collect();
            Ok(format!("{left} {op} ({})", list.join(", ")))
        }
        "LIKE" | "NOT LIKE" | "ILIKE" | "NOT ILIKE" => {
            let right = position_sql(meta, &s.right, lcol)?;
            let (neg, ci) = (op.starts_with("NOT"), op.ends_with("ILIKE"));
            let like = if neg { "NOT LIKE" } else { "LIKE" };
            // Zero's ILIKE is lower() LIKE lower(); casts keep non-text
            // columns comparable, as SQLite's dynamic typing does.
            Ok(if ci {
                format!("lower(({left})::text) {like} lower(({right})::text) ESCAPE E'\\\\'")
            } else {
                format!("({left})::text {like} ({right})::text ESCAPE E'\\\\'")
            })
        }
        "IS" | "IS NOT" => {
            if let ValuePosition::Literal { value: Value::Null } = &s.right {
                return Ok(format!("{left} {op} NULL"));
            }
            let right = position_sql(meta, &s.right, lcol)?;
            let pg = if op == "IS" { "IS NOT DISTINCT FROM" } else { "IS DISTINCT FROM" };
            Ok(format!("{left} {pg} {right}"))
        }
        "=" | "!=" | "<>" | "<" | "<=" | ">" | ">=" => {
            let right = position_sql(meta, &s.right, lcol)?;
            let pg_op = if op == "!=" { "<>" } else { op };
            // Range comparisons on strings: byte order, as compare_values.
            let left = match (lcol, pg_op) {
                (Some(c), "<" | "<=" | ">" | ">=") if c.collatable => ordered_ref(c),
                _ => left,
            };
            Ok(format!("{left} {pg_op} {right}"))
        }
        _ => Err(unsupported_op(op)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::values::ColKind;
    use std::sync::Arc;

    fn meta() -> TableMeta {
        let col = |name: &str, attnum, kind, not_null, collatable| ColMeta {
            name: Arc::from(name),
            attnum,
            typoid: 0,
            kind,
            not_null,
            collatable,
        };
        TableMeta {
            name: "issue".into(),
            relid: 1,
            qualified: "\"public\".\"issue\"".into(),
            columns: vec![
                col("id", 1, ColKind::Int, true, false),
                col("title", 2, ColKind::Text, false, true),
                col("votes", 3, ColKind::Int, false, false),
            ],
            primary_key: vec!["id".into()],
        }
    }

    #[test]
    fn plain_scan_with_order() {
        let sql = build_select(
            &meta(),
            &FetchRequest::default(),
            None,
            &[("votes".into(), "desc".into()), ("id".into(), "asc".into())],
            false,
        )
        .unwrap();
        assert_eq!(
            sql,
            "SELECT \"id\",\"title\",\"votes\" FROM \"public\".\"issue\" \
             ORDER BY \"votes\" DESC NULLS LAST, \"id\" ASC NULLS FIRST"
        );
    }

    #[test]
    fn filter_and_constraint() {
        let cond = Condition::And(vec![
            Condition::Simple(SimpleCondition {
                op: "=".into(),
                left: ValuePosition::Column { name: "title".into() },
                right: ValuePosition::Literal { value: Value::Str(Arc::from("o'k")) },
            }),
            Condition::Simple(SimpleCondition {
                op: "IN".into(),
                left: ValuePosition::Column { name: "votes".into() },
                right: ValuePosition::Literal { value: Value::Json(Arc::from("[1,2]")) },
            }),
        ]);
        let mut req = FetchRequest::default();
        req.constraint = Some([("id".to_string(), Value::F64(7.0))].into_iter().collect());
        let sql = build_select(&meta(), &req, Some(&cond), &[], false).unwrap();
        assert!(sql.ends_with(
            "WHERE \"id\" = 7 AND (\"title\" = E'o''k' AND \"votes\" IN (1, 2))"
        ), "{sql}");
    }

    #[test]
    fn rejects_unknown_ops_and_columns() {
        let bad = Condition::Simple(SimpleCondition {
            op: "; DROP".into(),
            left: ValuePosition::Column { name: "id".into() },
            right: ValuePosition::Literal { value: Value::F64(1.0) },
        });
        assert!(condition_to_sql(&meta(), &bad).is_err());
        let bad_col = Condition::Simple(SimpleCondition {
            op: "=".into(),
            left: ValuePosition::Column { name: "nope".into() },
            right: ValuePosition::Literal { value: Value::F64(1.0) },
        });
        assert!(condition_to_sql(&meta(), &bad_col).is_err());
    }
}
