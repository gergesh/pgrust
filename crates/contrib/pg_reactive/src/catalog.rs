//! Catalog lookups for subscribed tables (engine thread, inside its
//! transaction, SPI connected).

use std::collections::HashMap;
use std::sync::Arc;

use types_core::Oid;
use types_error::{PgError, PgResult};
use zql_ivm::ivm::schema::ColumnType;

use crate::values::{quote_ident, quote_literal, ColKind, ColMeta};

/// A subscribed table as the engine sees it.
#[derive(Debug)]
pub(crate) struct TableMeta {
    /// The name the ZQL AST uses (the engine's source key).
    pub name: String,
    pub relid: Oid,
    /// `"schema"."table"`, for generated SQL.
    pub qualified: String,
    /// Declared order (attnum), dropped columns excluded.
    pub columns: Vec<ColMeta>,
    pub primary_key: Vec<String>,
}

impl TableMeta {
    pub(crate) fn column(&self, name: &str) -> Option<&ColMeta> {
        self.columns.iter().find(|c| &*c.name == name)
    }

    pub(crate) fn column_types(&self) -> HashMap<String, ColumnType> {
        self.columns
            .iter()
            .map(|c| (c.name.to_string(), c.kind.column_type(!c.not_null)))
            .collect()
    }
}

/// Run a read-only catalog query and return its rows as text.
/// Read-only SPI needs an active snapshot; catalog reads use a fresh one
/// (a table created after PREV is still found).
pub(crate) fn spi_text_rows(sql: &str) -> PgResult<Vec<Vec<Option<String>>>> {
    snapmgr::PushActiveSnapshot(&snapmgr::GetTransactionSnapshot()?)?;
    let r = spi_text_rows_active(sql);
    // On error the caller aborts the transaction, which resets the stack.
    if r.is_ok() {
        snapmgr::PopActiveSnapshot()?;
    }
    r
}

fn spi_text_rows_active(sql: &str) -> PgResult<Vec<Vec<Option<String>>>> {
    let rc = spi::SPI_execute(sql, true, 0)?;
    if rc != spi::SPI_OK_SELECT {
        return Err(Box::new(PgError::error(format!(
            "pg_reactive: SPI_execute returned {} for {sql}",
            spi::SPI_result_code_string(rc)
        ))));
    }
    let n = spi::SPI_processed() as usize;
    let Some(h) = spi::SPI_tuptable() else { return Ok(Vec::new()) };
    let ctx = mcx::MemoryContext::new("pg_reactive catalog");
    let mcx = ctx.mcx();
    let rows = spi::tuptable_with(h, |t| -> PgResult<Vec<Vec<Option<String>>>> {
        let natts = t.tupdesc.natts;
        let mut rows = Vec::with_capacity(n);
        for tuple in t.vals.iter().take(n) {
            let mut row = Vec::with_capacity(natts as usize);
            for f in 1..=natts {
                row.push(
                    spi::SPI_getvalue(mcx, tuple, &t.tupdesc, f)?
                        .map(|b| String::from_utf8_lossy(b).into_owned()),
                );
            }
            rows.push(row);
        }
        Ok(rows)
    })?;
    spi::SPI_freetuptable(h)?;
    Ok(rows)
}

fn undefined_table(name: &str) -> String {
    format!("relation \"{name}\" does not exist")
}


/// Resolve an AST table name (resolved with the engine's search_path, like an
/// unqualified name in a query) to its metadata. The outer error is an SPI
/// failure (the transaction is broken); the inner one a table that cannot be
/// subscribed.
pub(crate) fn lookup_table(name: &str) -> PgResult<Result<TableMeta, String>> {
    if name.is_empty() {
        return Ok(Err(undefined_table(name)));
    }
    let rows = spi_text_rows(&format!(
        "SELECT c.oid, n.nspname, c.relname, c.relkind \
         FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.oid = pg_catalog.to_regclass({})",
        quote_literal(&quote_ident(name))
    ))?;
    let Some(row) = rows.into_iter().next() else {
        return Ok(Err(undefined_table(name)));
    };
    let field = |i: usize| row[i].clone().unwrap_or_default();
    let Ok(relid) = field(0).parse::<Oid>() else {
        return Ok(Err(undefined_table(name)));
    };
    if field(3) != "r" {
        return Ok(Err(format!(
            "\"{name}\" is not a plain table (only heap tables can be subscribed)"
        )));
    }
    let qualified = format!("{}.{}", quote_ident(&field(1)), quote_ident(&field(2)));
    // Held to transaction end: the columns read below stay valid while the
    // engine reads the table (DDL waits, and the host restarts for it).
    lmgr::LockRelationOid(relid, types_storage::lock::AccessShareLock)?;

    let columns = spi_text_rows(&format!(
        "SELECT a.attname, a.attnum, a.atttypid, a.attnotnull, t.typcollation <> 0 \
         FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_type t ON t.oid = a.atttypid \
         WHERE a.attrelid = {relid} AND a.attnum > 0 AND NOT a.attisdropped \
         ORDER BY a.attnum"
    ))?
    .into_iter()
    .map(|r| {
        let s = |i: usize| r[i].clone().unwrap_or_default();
        let typoid: Oid = s(2).parse().unwrap_or(0);
        ColMeta {
            name: Arc::from(s(0)),
            attnum: s(1).parse().unwrap_or(0),
            typoid,
            kind: ColKind::of(typoid),
            not_null: s(3) == "t",
            collatable: s(4) == "t",
        }
    })
    .collect::<Vec<_>>();

    let pk_attnums: Vec<i16> = spi_text_rows(&format!(
        "SELECT i.indkey::text FROM pg_catalog.pg_index i \
         WHERE i.indrelid = {relid} AND i.indisprimary"
    ))?
    .into_iter()
    .next()
    .and_then(|r| r[0].clone())
    .map(|s| s.split_whitespace().filter_map(|a| a.parse().ok()).collect())
    .unwrap_or_default();
    if pk_attnums.is_empty() {
        return Ok(Err(format!(
            "table \"{name}\" has no primary key (subscribed tables must have one)"
        )));
    }
    let Some(primary_key) = pk_attnums
        .iter()
        .map(|n| columns.iter().find(|c| c.attnum == *n).map(|c| c.name.to_string()))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(Err(format!("table \"{name}\" has an expression primary key")));
    };

    Ok(Ok(TableMeta { name: name.to_string(), relid, qualified, columns, primary_key }))
}
