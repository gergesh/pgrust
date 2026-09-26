//! SQL subset → ZQL AST for `reactive.subscribe_sql` (workstream E,
//! docs/design/reactive.md §3).
//!
//! The query is parsed with pgrust's own raw parser (`gram_core::raw_parser`,
//! no catalog access) and the raw parse tree is translated to the Zero wire
//! AST JSON that `reactive.subscribe` accepts (`zql_ivm::replay::json_to_ast`
//! reads it). Supported grammar:
//!
//! ```text
//! query     := SELECT targets FROM table [alias] [WHERE cond]
//!              [ORDER BY col [COLLATE "C"] [ASC|DESC] [NULLS FIRST|LAST], ...]
//!              [LIMIT n | LIMIT ALL]
//! targets   := * | alias.* | col, ...        (ignored: results are whole rows)
//! cond      := cond AND cond | cond OR cond | NOT cond | ( cond )
//!            | col op literal | literal op col          op: = <> != < <= > >=
//!                                          (either side may carry COLLATE "C")
//!            | col IS [NOT] NULL
//!            | col [NOT] LIKE literal | col [NOT] ILIKE literal
//!            | col [NOT] IN (literal, ...)
//!            | col                                       (boolean column, = true)
//!            | [NOT] EXISTS (SELECT ... FROM child [alias] WHERE corr [AND cond])
//! corr      := child.col = parent.col [AND ...]          (top-level AND only)
//! literal   := number | 'string' | TRUE | FALSE | NULL
//! ```
//!
//! Semantics notes:
//! - `NOT` is pushed down to the leaves (De Morgan; `=`↔`!=`, `<`↔`>=`,
//!   `LIKE`↔`NOT LIKE`, `IN`↔`NOT IN`, `IS`↔`IS NOT`, `EXISTS`↔`NOT
//!   EXISTS`). Zero comparisons against NULL are false, like SQL's unknown in
//!   a WHERE, so the rewrite keeps SQL's three-valued result.
//!   The engine's simple predicates (`zql_ivm::builder::filter::
//!   create_simple_predicate`) return false whenever the column value or the
//!   literal is NULL, for every operator except `IS` / `IS NOT` — including
//!   `!=`, `NOT LIKE` and `NOT IN` — which is exactly a WHERE clause's
//!   treatment of SQL's unknown. `NULL` inside an IN list is rejected (SQL's
//!   `x NOT IN (.., NULL)` is never true, the engine's would be).
//! - The engine sorts NULL lowest: ASC NULLS FIRST / DESC NULLS LAST, the
//!   opposite of Postgres' defaults. An ORDER BY column is accepted only when
//!   the placement cannot differ from a fresh SQL query: the column is NOT
//!   NULL, or the query spells out the engine's placement.
//! - Strings are compared and ordered bytewise by the engine, so `<`/`>`
//!   and ORDER BY on text columns require an explicit `COLLATE "C"` (then a
//!   fresh SQL query agrees). Types the engine sees as text but that have
//!   their own order (uuid, enums, ... — `ColClass::Other`) allow only
//!   `=`, `<>`, IN and IS NULL. date/timestamp columns are epoch milliseconds
//!   to the engine: only IS NULL and ORDER BY. json: only IS NULL.
//! - Literals are typed by their column like Postgres' untyped literals:
//!   `votes > '5'` compares with 5, `done = 'yes'` with true; a mismatch
//!   (`votes = 'x'`, `title = 5`, LIKE on a number) is an error.
//! - ORDER BY gets the primary key appended (a total order). Table metadata
//!   (primary key, column kinds, NOT NULL) comes from a [`Catalog`], so the
//!   translation is testable without a server; in the server it is
//!   `catalog::lookup_table`, the resolution PgSource uses.
//! - `EXISTS` subqueries get a `zsubq_` alias so their rows come back
//!   `is_hidden` (not part of the result). ORDER BY / LIMIT inside EXISTS are
//!   ignored; the select list there must be constants, columns or `*`.
//! - Unqualified columns inside a subquery belong to that subquery's table
//!   (no catalog is consulted to find an outer match).
//!
//! Everything else is rejected with `feature_not_supported` naming the
//! construct: joins, subqueries in FROM or the select list, GROUP BY,
//! aggregates, DISTINCT, window functions, OFFSET, CTEs, set operations,
//! function calls, type casts, parameters, column-to-column comparisons
//! other than EXISTS correlations.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use mcx::{Mcx, MemoryContext};
use parser_seams::RawParseMode;
use serde_json::{json, Value as Json};
use types_error::{
    PgError, PgResult, SqlState, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_SYNTAX_ERROR,
    ERRCODE_DATATYPE_MISMATCH, ERRCODE_INVALID_TEXT_REPRESENTATION, ERRCODE_UNDEFINED_COLUMN,
    ERRCODE_UNDEFINED_TABLE,
};
use types_nodes::rawnodes::{A_Expr, A_Expr_Kind, DistinctClause, SelectStmt, SortByDir, SortByNulls, ValUnion};
use types_nodes::{
    BoolExprType, LimitOption, Node, NodeList, NodeTag, NullTestType, RangeVar, SetOperation,
    SubLinkType,
};

/// How the engine sees a column's values (`values::ColKind` →
/// `zql_ivm` `Value`), which decides how literals are typed and whether
/// comparisons and ordering match Postgres.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ColClass {
    Bool,
    /// int2/int4/int8/oid/float4/float8/numeric → F64.
    Number,
    /// date/timestamp/timestamptz → F64 epoch milliseconds.
    Temporal,
    /// text/varchar/name → Str, compared bytewise by the engine.
    Text,
    /// Any other type → Str via its output function (uuid, enums, ...): the
    /// engine's text order is not the type's order.
    Other,
    Json,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct ColInfo {
    pub class: ColClass,
    /// `attnotnull`.
    pub not_null: bool,
}

/// What the translator needs to know about a table.
#[derive(Clone, Debug)]
pub(crate) struct TableInfo {
    pub primary_key: Vec<String>,
    pub columns: HashMap<String, ColInfo>,
}

/// Table metadata source: the catalog in the server, a fake in unit tests.
pub(crate) trait Catalog {
    /// Metadata for an AST table name (as the engine resolves it), or the
    /// error to report (e.g. the table does not exist).
    fn table(&self, name: &str) -> PgResult<Rc<TableInfo>>;
}

/// The server catalog, through the same resolution PgSource uses
/// (`catalog::lookup_table`), one lookup per table.
struct SpiCatalog {
    cache: RefCell<HashMap<String, Rc<TableInfo>>>,
}

impl Catalog for SpiCatalog {
    fn table(&self, name: &str) -> PgResult<Rc<TableInfo>> {
        if let Some(t) = self.cache.borrow().get(name) {
            return Ok(t.clone());
        }
        spi::SPI_connect()?;
        // On error the caller's transaction aborts, which also unwinds SPI.
        let meta = crate::catalog::lookup_table(name)?;
        spi::SPI_finish()?;
        let meta = meta.map_err(|msg| {
            let code = if msg.contains("does not exist") {
                ERRCODE_UNDEFINED_TABLE
            } else {
                ERRCODE_FEATURE_NOT_SUPPORTED
            };
            err(code, msg)
        })?;
        // The engine resolves AST names with its default search_path, i.e.
        // in public; the subscriber's search_path may find another table.
        if !in_schema_public(&meta.qualified) {
            return Err(unsupported_owned(format!(
                "table \"{name}\" as resolved by your search_path ({}); live queries read \
                 tables in schema public",
                meta.qualified
            )));
        }
        let info = Rc::new(TableInfo {
            primary_key: meta.primary_key.clone(),
            columns: meta
                .columns
                .iter()
                .map(|c| (c.name.to_string(), ColInfo { class: col_class(c), not_null: c.not_null }))
                .collect(),
        });
        self.cache.borrow_mut().insert(name.to_string(), info.clone());
        Ok(info)
    }
}

/// Whether `catalog::lookup_table`'s qualified name (`quote_ident(schema)` +
/// "." + `quote_ident(table)`) is in schema public.
fn in_schema_public(qualified: &str) -> bool {
    qualified.starts_with("public.") || qualified.starts_with("\"public\".")
}

fn col_class(c: &crate::values::ColMeta) -> ColClass {
    use crate::values::ColKind;
    match c.kind {
        ColKind::Bool => ColClass::Bool,
        ColKind::Int | ColKind::Float | ColKind::Numeric => ColClass::Number,
        ColKind::Timestamp | ColKind::TimestampTz | ColKind::Date => ColClass::Temporal,
        ColKind::Json => ColClass::Json,
        ColKind::Text => match c.typoid {
            types_core::TEXTOID | types_core::VARCHAROID | types_core::NAMEOID => ColClass::Text,
            _ => ColClass::Other,
        },
    }
}

pub(crate) fn sql_to_ast(sql: &str) -> PgResult<serde_json::Value> {
    let ctx = MemoryContext::new("pg_reactive subscribe_sql");
    translate(ctx.mcx(), sql, &SpiCatalog { cache: RefCell::new(HashMap::new()) })
}

/// Parse `sql` in `mcx` and translate it, reading table metadata (primary
/// keys appended to ORDER BY, NOT NULL for ORDER BY columns) from `catalog`.
pub(crate) fn translate(mcx: Mcx<'_>, sql: &str, catalog: &dyn Catalog) -> PgResult<Json> {
    let stmts = gram_core::raw_parser(mcx, sql, RawParseMode::RAW_PARSE_DEFAULT)?;
    if stmts.len() != 1 {
        return Err(unsupported(if stmts.is_nil() {
            "an empty query"
        } else {
            "multiple statements"
        }));
    }
    let Some(stmt) = stmts.nth(0).as_raw_stmt().and_then(|rs| rs.stmt) else {
        return Err(unsupported("an empty query"));
    };
    let Some(select) = stmt.as_select_stmt() else {
        return Err(unsupported_owned(format!(
            "{} (only SELECT)",
            stmt_name(stmt.node_tag())
        )));
    };
    Translator { catalog, next_alias: 0 }.root(select)
}

fn err(sqlstate: SqlState, msg: String) -> Box<PgError> {
    Box::new(PgError::error(format!("pg_reactive: {msg}")).with_sqlstate(sqlstate))
}

fn unsupported_owned(what: String) -> Box<PgError> {
    Box::new(
        PgError::error(format!("pg_reactive: subscribe_sql does not support {what}"))
            .with_hint(
                "subscribe_sql accepts SELECT * FROM one table with WHERE (comparisons with \
                 literals, IS NULL, LIKE, IN lists, correlated EXISTS), ORDER BY and LIMIT.",
            )
            .with_sqlstate(ERRCODE_FEATURE_NOT_SUPPORTED),
    )
}

fn unsupported_hint(what: String, hint: String) -> Box<PgError> {
    Box::new(
        PgError::error(format!("pg_reactive: subscribe_sql does not support {what}"))
            .with_hint(hint)
            .with_sqlstate(ERRCODE_FEATURE_NOT_SUPPORTED),
    )
}

fn unsupported(what: &str) -> Box<PgError> {
    unsupported_owned(what.to_string())
}

fn stmt_name(tag: NodeTag) -> String {
    let s = format!("{tag:?}");
    let s = s.strip_prefix("T_").unwrap_or(&s);
    match s {
        "InsertStmt" => "INSERT".into(),
        "UpdateStmt" => "UPDATE".into(),
        "DeleteStmt" => "DELETE".into(),
        "MergeStmt" => "MERGE".into(),
        _ => s.to_string(),
    }
}

/// A friendly name for an expression node the translator does not accept.
fn expr_name(n: Node<'_>) -> String {
    if let Some(f) = n.as_func_call() {
        let name = f
            .funcname
            .iter()
            .filter_map(|p| p.as_string().map(|s| s.sval))
            .collect::<Vec<_>>()
            .join(".");
        return if f.over.is_some() {
            format!("window functions ({name})")
        } else if f.agg_star || f.agg_distinct || is_aggregate(&name) {
            format!("aggregates ({name})")
        } else {
            format!("function calls ({name})")
        };
    }
    if let Some(e) = n.as_a_expr() {
        return format!("the operator {}", op_name(&e.name));
    }
    if let Some(s) = n.as_sub_link() {
        return match s.subLinkType {
            SubLinkType::EXISTS_SUBLINK => "EXISTS outside WHERE conditions".into(),
            SubLinkType::EXPR_SUBLINK => "scalar subqueries".into(),
            _ => "subqueries".into(),
        };
    }
    match n.node_tag() {
        NodeTag::T_ParamRef => "parameters ($n)".into(),
        NodeTag::T_TypeCast => "type casts".into(),
        NodeTag::T_CaseExpr => "CASE expressions".into(),
        NodeTag::T_CollateClause => "COLLATE".into(),
        NodeTag::T_RowExpr => "row constructors".into(),
        NodeTag::T_BooleanTest => "IS [NOT] TRUE/FALSE/UNKNOWN".into(),
        NodeTag::T_A_Indirection => "subscripts and field selection".into(),
        NodeTag::T_A_ArrayExpr => "ARRAY constructors".into(),
        tag => {
            let s = format!("{tag:?}");
            format!("{} expressions", s.strip_prefix("T_").unwrap_or(&s))
        }
    }
}

fn is_aggregate(name: &str) -> bool {
    matches!(
        name,
        "count" | "sum" | "avg" | "min" | "max" | "array_agg" | "string_agg" | "bool_and"
            | "bool_or" | "every" | "json_agg" | "jsonb_agg"
    )
}

/// One FROM table in scope: the root table or an EXISTS subquery's table.
struct Scope<'a> {
    table: String,
    /// The name columns are qualified with (alias, else relname).
    qualifier: &'a str,
}

/// A column reference resolved against the scope stack.
struct ColRef {
    /// Index into the scope stack (last = innermost).
    depth: usize,
    name: String,
}

/// A WHERE operand.
enum Operand {
    Col(ColRef),
    Lit(Json),
}

struct Translator<'p> {
    catalog: &'p dyn Catalog,
    next_alias: usize,
}

impl Translator<'_> {
    fn root(&mut self, sel: &SelectStmt<'_>) -> PgResult<Json> {
        check_select_shape(sel)?;
        if sel.limitOffset.is_some() {
            return Err(unsupported("OFFSET"));
        }
        let rv = single_from(sel)?;
        let scope = Scope { table: table_name(rv)?, qualifier: qualifier(rv) };
        let mut scopes = vec![scope];
        check_targets(&sel.targetList, &scopes, false)?;

        let mut ast = serde_json::Map::new();
        ast.insert("table".into(), json!(scopes[0].table));
        if let Some(w) = sel.whereClause {
            let cond = self.cond(w, &mut scopes, false)?;
            ast.insert("where".into(), cond);
        }
        let mut order: Vec<(String, &'static str)> = Vec::new();
        for s in sel.sortClause.iter() {
            let Some(sb) = s.as_sort_by() else {
                return Err(unsupported("this ORDER BY item"));
            };
            let dir = match sb.sortby_dir {
                SortByDir::SORTBY_DEFAULT | SortByDir::SORTBY_ASC => "asc",
                SortByDir::SORTBY_DESC => "desc",
                SortByDir::SORTBY_USING => return Err(unsupported("ORDER BY ... USING")),
            };
            let Some(node) = sb.node else { return Err(unsupported("this ORDER BY item")) };
            let (node, collate_c) = strip_collate(node)?;
            if node.as_a_const().is_some() {
                return Err(unsupported("ORDER BY by position or constant"));
            }
            let Some(cr) = node.as_column_ref() else {
                return Err(unsupported_owned(format!("ORDER BY {}", expr_name(node))));
            };
            let col = resolve_column(&cr.fields, &scopes)?;
            let info = self.column(&scopes[0].table, &col.name)?;
            check_order_class(&col.name, info, collate_c)?;
            check_null_placement(&col.name, info, dir, sb.sortby_nulls)?;
            if !order.iter().any(|(c, _)| *c == col.name) {
                order.push((col.name, dir));
            }
        }
        self.complete_order(&scopes[0].table, &mut order)?;
        if !order.is_empty() {
            ast.insert(
                "orderBy".into(),
                Json::Array(order.into_iter().map(|(c, d)| json!([c, d])).collect()),
            );
        }
        if let Some(limit) = sel.limitCount {
            if let Some(n) = limit_value(limit)? {
                ast.insert("limit".into(), json!(n));
            }
        }
        Ok(Json::Object(ast))
    }

    fn complete_order(&self, table: &str, order: &mut Vec<(String, &'static str)>) -> PgResult<()> {
        for pk in &self.catalog.table(table)?.primary_key {
            if !order.iter().any(|(c, _)| c == pk) {
                order.push((pk.clone(), "asc"));
            }
        }
        Ok(())
    }

    fn column(&self, table: &str, col: &str) -> PgResult<ColInfo> {
        match self.catalog.table(table)?.columns.get(col) {
            Some(&info) => Ok(info),
            None => Err(err(
                ERRCODE_UNDEFINED_COLUMN,
                format!("column \"{col}\" does not exist in table \"{table}\""),
            )),
        }
    }
}

/// Only order by columns whose engine order is the SQL order: numbers,
/// booleans, dates/timestamps, and text under an explicit `COLLATE "C"` (the
/// engine compares strings bytewise; the database collation may not).
fn check_order_class(col: &str, info: ColInfo, collate_c: bool) -> PgResult<()> {
    match info.class {
        ColClass::Bool | ColClass::Number | ColClass::Temporal => Ok(()),
        ColClass::Text if collate_c => Ok(()),
        ColClass::Text => Err(unsupported_hint(
            format!("ORDER BY {col} without COLLATE \"C\""),
            format!(
                "Live queries order strings bytewise; write ORDER BY {col} COLLATE \"C\" so a \
                 fresh query orders the same way."
            ),
        )),
        ColClass::Json => Err(unsupported_owned(format!("ORDER BY the json column {col}"))),
        ColClass::Other => Err(unsupported_owned(format!(
            "ORDER BY {col} (live queries see this type as text, whose order differs from the \
             type's)"
        ))),
    }
}

/// Accept `col dir [NULLS ...]` only when NULL placement cannot differ
/// from Postgres': the column is NOT NULL, or the query spells out the
/// engine's placement (NULL lowest: ASC NULLS FIRST / DESC NULLS LAST).
fn check_null_placement(col: &str, info: ColInfo, dir: &str, nulls: SortByNulls) -> PgResult<()> {
    let engine_placement = matches!(
        (dir, nulls),
        ("asc", SortByNulls::SORTBY_NULLS_FIRST) | ("desc", SortByNulls::SORTBY_NULLS_LAST)
    );
    if info.not_null || engine_placement {
        return Ok(());
    }
    let (dir_sql, fix) = if dir == "asc" { ("ASC", "NULLS FIRST") } else { ("DESC", "NULLS LAST") };
    Err(Box::new(
        PgError::error(format!(
            "pg_reactive: subscribe_sql does not support ORDER BY {col} {dir_sql} on a \
             nullable column: add {fix} or declare the column NOT NULL"
        ))
        .with_detail(
            "Live queries sort NULL lowest (ASC NULLS FIRST, DESC NULLS LAST), which differs \
             from the SQL default.",
        )
        .with_hint(format!(
            "Add {fix} after ORDER BY {col} {dir_sql}, or declare the column NOT NULL."
        ))
        .with_sqlstate(ERRCODE_FEATURE_NOT_SUPPORTED),
    ))
}

impl Translator<'_> {
    /// Translate a WHERE condition; `negate` applies an enclosing NOT.
    fn cond<'a>(
        &mut self,
        n: Node<'a>,
        scopes: &mut Vec<Scope<'a>>,
        negate: bool,
    ) -> PgResult<Json> {
        if let Some(b) = n.as_bool_expr() {
            let (kind, negate) = match (b.boolop, negate) {
                (BoolExprType::NOT_EXPR, _) => {
                    return self.cond(b.args.nth(0), scopes, !negate);
                }
                (BoolExprType::AND_EXPR, false) | (BoolExprType::OR_EXPR, true) => ("and", negate),
                (BoolExprType::OR_EXPR, false) | (BoolExprType::AND_EXPR, true) => ("or", negate),
            };
            let conditions = b
                .args
                .iter()
                .map(|a| self.cond(a, scopes, negate))
                .collect::<PgResult<Vec<_>>>()?;
            return Ok(json!({ "type": kind, "conditions": conditions }));
        }
        if let Some(e) = n.as_a_expr() {
            return self.a_expr(e, scopes, negate);
        }
        if let Some(t) = n.as_null_test() {
            let Some(arg) = t.arg else { return Err(unsupported("this IS NULL test")) };
            let (col, _) = self.column_operand(arg, scopes, "IS [NOT] NULL")?;
            let is_null = (t.nulltesttype == NullTestType::IS_NULL) != negate;
            return Ok(simple(&col, if is_null { "IS" } else { "IS NOT" }, Json::Null));
        }
        if let Some(s) = n.as_sub_link() {
            if s.subLinkType != SubLinkType::EXISTS_SUBLINK {
                return Err(unsupported(match s.subLinkType {
                    SubLinkType::ANY_SUBLINK => "IN (subquery) / = ANY (subquery)",
                    SubLinkType::ALL_SUBLINK => "op ALL (subquery)",
                    SubLinkType::ARRAY_SUBLINK => "ARRAY (subquery)",
                    _ => "scalar subqueries",
                }));
            }
            return self.exists(s.subselect, scopes, negate);
        }
        if let Some(cr) = n.as_column_ref() {
            // A bare boolean column: `WHERE done` is `done = true`.
            let col = resolve_column(&cr.fields, scopes)?;
            check_same_table(&col, scopes)?;
            if self.column(&scopes[col.depth].table, &col.name)?.class != ColClass::Bool {
                return Err(err(
                    ERRCODE_DATATYPE_MISMATCH,
                    format!("argument of WHERE must be type boolean, not column \"{}\"", col.name),
                ));
            }
            let op = if negate { "!=" } else { "=" };
            return Ok(simple(&col.name, op, Json::Bool(true)));
        }
        if n.as_a_const().is_some() {
            return Err(unsupported("constant WHERE conditions"));
        }
        Err(unsupported_owned(format!("{} in WHERE", expr_name(n))))
    }

    fn a_expr<'a>(
        &mut self,
        e: &A_Expr<'a>,
        scopes: &mut Vec<Scope<'a>>,
        negate: bool,
    ) -> PgResult<Json> {
        let op_name = op_name(&e.name);
        let (Some(l), Some(r)) = (e.lexpr, e.rexpr) else {
            return Err(unsupported_owned(format!("the prefix operator {op_name}")));
        };
        let op: String = match e.kind {
            A_Expr_Kind::AEXPR_OP => match op_name.as_str() {
                "=" | "<" | "<=" | ">" | ">=" | "!=" => op_name.clone(),
                "<>" => "!=".into(),
                // gram.y rewrites LIKE/ILIKE to these operator names.
                _ => return Err(unsupported_owned(format!("the operator {op_name}"))),
            },
            A_Expr_Kind::AEXPR_LIKE => match op_name.as_str() {
                "~~" => "LIKE".into(),
                "!~~" => "NOT LIKE".into(),
                _ => return Err(unsupported("this LIKE form")),
            },
            A_Expr_Kind::AEXPR_ILIKE => match op_name.as_str() {
                "~~*" => "ILIKE".into(),
                "!~~*" => "NOT ILIKE".into(),
                _ => return Err(unsupported("this ILIKE form")),
            },
            A_Expr_Kind::AEXPR_IN => {
                let op = if op_name == "=" { "IN" } else { "NOT IN" };
                let (col, info) = self.column_operand(l, scopes, "IN")?;
                let Some(list) = r.as_list() else {
                    return Err(unsupported("IN with a non-list right side"));
                };
                let mut values = Vec::with_capacity(list.len());
                for item in list.iter() {
                    match literal(item)? {
                        Some(Json::Null) => {
                            return Err(unsupported("NULL inside an IN list"));
                        }
                        Some(v) => values.push(typed_literal(&col, info, "IN", v, false)?),
                        None => {
                            return Err(unsupported_owned(format!(
                                "{} inside an IN list (literals only)",
                                expr_name(item)
                            )))
                        }
                    }
                }
                let op = if negate { negate_op(op) } else { op };
                return Ok(simple(&col, op, Json::Array(values)));
            }
            A_Expr_Kind::AEXPR_OP_ANY => return Err(unsupported("op ANY (array)")),
            A_Expr_Kind::AEXPR_OP_ALL => return Err(unsupported("op ALL (array)")),
            A_Expr_Kind::AEXPR_DISTINCT | A_Expr_Kind::AEXPR_NOT_DISTINCT => {
                return Err(unsupported("IS [NOT] DISTINCT FROM"))
            }
            A_Expr_Kind::AEXPR_NULLIF => return Err(unsupported("NULLIF")),
            A_Expr_Kind::AEXPR_SIMILAR => return Err(unsupported("SIMILAR TO")),
            A_Expr_Kind::AEXPR_BETWEEN
            | A_Expr_Kind::AEXPR_NOT_BETWEEN
            | A_Expr_Kind::AEXPR_BETWEEN_SYM
            | A_Expr_Kind::AEXPR_NOT_BETWEEN_SYM => return Err(unsupported("BETWEEN")),
        };
        let ((lo, lc), (ro, rc)) = (self.operand(l, scopes)?, self.operand(r, scopes)?);
        let collate_c = lc || rc;
        let (col, op, lit) = match (lo, ro) {
            (Operand::Col(c), Operand::Lit(v)) => (c, op, v),
            (Operand::Lit(v), Operand::Col(c)) => {
                if op.contains("LIKE") {
                    return Err(unsupported("a literal on the left of LIKE"));
                }
                (c, flip_op(&op).to_string(), v)
            }
            (Operand::Col(_), Operand::Col(_)) => {
                return Err(unsupported(
                    "comparisons between two columns (other than an EXISTS correlation)",
                ))
            }
            (Operand::Lit(_), Operand::Lit(_)) => {
                return Err(unsupported("comparisons between two literals"))
            }
        };
        check_same_table(&col, scopes)?;
        let info = self.column(&scopes[col.depth].table, &col.name)?;
        let lit = typed_literal(&col.name, info, &op, lit, collate_c)?;
        let op = if negate { negate_op(&op).to_string() } else { op };
        Ok(simple(&col.name, &op, lit))
    }

    /// A comparison operand, and whether it carried `COLLATE "C"`.
    fn operand<'a>(&self, n: Node<'a>, scopes: &[Scope<'a>]) -> PgResult<(Operand, bool)> {
        let (n, collate_c) = strip_collate(n)?;
        if let Some(cr) = n.as_column_ref() {
            return Ok((Operand::Col(resolve_column(&cr.fields, scopes)?), collate_c));
        }
        match literal(n)? {
            Some(v) => Ok((Operand::Lit(v), collate_c)),
            None => Err(unsupported_owned(format!("{} in WHERE", expr_name(n)))),
        }
    }

    /// The left side of IS NULL / IN: a column of the innermost table.
    fn column_operand<'a>(
        &self,
        n: Node<'a>,
        scopes: &[Scope<'a>],
        what: &str,
    ) -> PgResult<(String, ColInfo)> {
        let Some(cr) = n.as_column_ref() else {
            return Err(unsupported_owned(format!(
                "{} on the left of {what} (columns only)",
                expr_name(n)
            )));
        };
        let col = resolve_column(&cr.fields, scopes)?;
        check_same_table(&col, scopes)?;
        let info = self.column(&scopes[col.depth].table, &col.name)?;
        Ok((col.name, info))
    }

    fn exists<'a>(
        &mut self,
        subselect: Node<'a>,
        scopes: &mut Vec<Scope<'a>>,
        negate: bool,
    ) -> PgResult<Json> {
        let Some(sel) = subselect.as_select_stmt() else {
            return Err(unsupported("this EXISTS subquery"));
        };
        check_select_shape(sel)?;
        if sel.limitOffset.is_some() {
            return Err(unsupported("OFFSET inside EXISTS"));
        }
        if let Some(limit) = sel.limitCount {
            if limit_value(limit)? == Some(0) {
                return Err(unsupported("LIMIT 0 inside EXISTS"));
            }
        }
        let rv = single_from(sel)?;
        let child = table_name(rv)?;
        scopes.push(Scope { table: child.clone(), qualifier: qualifier(rv) });
        let r = self.exists_body(sel, &child, scopes, negate);
        scopes.pop();
        r
    }

    fn exists_body<'a>(
        &mut self,
        sel: &SelectStmt<'a>,
        child: &str,
        scopes: &mut Vec<Scope<'a>>,
        negate: bool,
    ) -> PgResult<Json> {
        check_targets(&sel.targetList, scopes, true)?;
        let Some(w) = sel.whereClause else {
            return Err(unsupported(
                "an uncorrelated EXISTS (add WHERE child.col = parent.col)",
            ));
        };
        let inner = scopes.len() - 1;
        let mut conjuncts = Vec::new();
        flatten_and(w, &mut conjuncts);
        let (mut parent_field, mut child_field) = (Vec::new(), Vec::new());
        let mut rest = Vec::new();
        for c in conjuncts {
            if let Some((p, ch)) = correlation(c, scopes)? {
                let pinfo = self.column(&scopes[inner - 1].table, &p)?;
                let cinfo = self.column(child, &ch)?;
                if pinfo.class != cinfo.class || pinfo.class == ColClass::Json {
                    return Err(unsupported_owned(format!(
                        "the EXISTS correlation {ch} = {p} between columns of different kinds \
                         ({:?} and {:?})",
                        cinfo.class, pinfo.class
                    )));
                }
                parent_field.push(json!(p));
                child_field.push(json!(ch));
            } else {
                rest.push(c);
            }
        }
        self.next_alias += 1;
        let alias = format!("zsubq_{child}_{}", self.next_alias);
        // Translate the other conditions first: a parent reference hidden in
        // one of them (e.g. under OR) gets its specific error, not the
        // generic "uncorrelated" one below.
        let conds = rest
            .into_iter()
            .map(|c| self.cond(c, scopes, false))
            .collect::<PgResult<Vec<_>>>()?;
        if parent_field.is_empty() {
            return Err(unsupported(
                "an uncorrelated EXISTS (add WHERE child.col = parent.col)",
            ));
        }
        let mut sub = serde_json::Map::new();
        sub.insert("table".into(), json!(child));
        sub.insert("alias".into(), json!(alias));
        match conds.len() {
            0 => {}
            1 => {
                sub.insert("where".into(), conds.into_iter().next().unwrap());
            }
            _ => {
                sub.insert("where".into(), json!({ "type": "and", "conditions": conds }));
            }
        }
        let mut order = Vec::new();
        self.complete_order(child, &mut order)?;
        if !order.is_empty() {
            sub.insert(
                "orderBy".into(),
                Json::Array(order.into_iter().map(|(c, d)| json!([c, d])).collect()),
            );
        }
        debug_assert_eq!(inner, scopes.len() - 1);
        Ok(json!({
            "type": "correlatedSubquery",
            "op": if negate { "NOT EXISTS" } else { "EXISTS" },
            "related": {
                "correlation": { "parentField": parent_field, "childField": child_field },
                "subquery": Json::Object(sub),
            },
        }))
    }
}

fn simple(col: &str, op: &str, value: Json) -> Json {
    json!({
        "type": "simple",
        "op": op,
        "left": { "type": "column", "name": col },
        "right": { "type": "literal", "value": value },
    })
}

fn negate_op(op: &str) -> &'static str {
    match op {
        "=" => "!=",
        "!=" => "=",
        "<" => ">=",
        ">=" => "<",
        ">" => "<=",
        "<=" => ">",
        "LIKE" => "NOT LIKE",
        "NOT LIKE" => "LIKE",
        "ILIKE" => "NOT ILIKE",
        "NOT ILIKE" => "ILIKE",
        "IN" => "NOT IN",
        "NOT IN" => "IN",
        "IS" => "IS NOT",
        "IS NOT" => "IS",
        _ => unreachable!("negate_op: {op}"),
    }
}

/// `lit op col` → `col flip(op) lit`.
fn flip_op(op: &str) -> &str {
    match op {
        "<" => ">",
        ">" => "<",
        "<=" => ">=",
        ">=" => "<=",
        other => other,
    }
}

fn op_name(name: &NodeList<'_>) -> String {
    name.iter().filter_map(|n| n.as_string().map(|s| s.sval)).last().unwrap_or("").to_string()
}

/// Reject the SELECT features no subscription can express.
fn check_select_shape(sel: &SelectStmt<'_>) -> PgResult<()> {
    if sel.op != SetOperation::SETOP_NONE {
        return Err(unsupported("UNION / INTERSECT / EXCEPT"));
    }
    if sel.withClause.is_some() {
        return Err(unsupported("WITH (common table expressions)"));
    }
    if !sel.valuesLists.is_nil() {
        return Err(unsupported("VALUES"));
    }
    if sel.intoClause.is_some() {
        return Err(unsupported("SELECT INTO"));
    }
    if !matches!(sel.distinctClause, DistinctClause::None) {
        return Err(unsupported("DISTINCT"));
    }
    if !sel.groupClause.is_nil() {
        return Err(unsupported("GROUP BY"));
    }
    if sel.havingClause.is_some() {
        return Err(unsupported("HAVING"));
    }
    if !sel.windowClause.is_nil() {
        return Err(unsupported("WINDOW"));
    }
    if !sel.lockingClause.is_nil() {
        return Err(unsupported("FOR UPDATE / FOR SHARE"));
    }
    if sel.limitOption == LimitOption::LIMIT_OPTION_WITH_TIES {
        return Err(unsupported("FETCH ... WITH TIES"));
    }
    Ok(())
}

fn single_from<'a>(sel: &SelectStmt<'a>) -> PgResult<&'a RangeVar<'a>> {
    match sel.fromClause.len() {
        0 => return Err(unsupported("SELECT without FROM")),
        1 => {}
        _ => return Err(unsupported("more than one table in FROM (joins)")),
    }
    let item = sel.fromClause.nth(0);
    if let Some(rv) = item.as_range_var() {
        return Ok(rv);
    }
    Err(unsupported(match item.node_tag() {
        NodeTag::T_JoinExpr => "JOIN",
        NodeTag::T_RangeSubselect => "subqueries in FROM",
        NodeTag::T_RangeFunction => "functions in FROM",
        _ => "this FROM item",
    }))
}

/// The engine's table name. The host resolves it as one identifier with the
/// engine's search_path (`catalog::lookup_table`), so only `public` may
/// qualify it.
fn table_name(rv: &RangeVar<'_>) -> PgResult<String> {
    if rv.catalogname.is_some() {
        return Err(unsupported("database-qualified table names"));
    }
    if !rv.inh {
        return Err(unsupported("ONLY"));
    }
    if let Some(schema) = rv.schemaname {
        if schema != "public" {
            return Err(unsupported_owned(format!(
                "tables outside schema public (\"{schema}\")"
            )));
        }
    }
    Ok(rv.relname.unwrap_or_default().to_string())
}

fn qualifier<'a>(rv: &RangeVar<'a>) -> &'a str {
    rv.alias.and_then(|a| a.aliasname).or(rv.relname).unwrap_or_default()
}

/// The select list: `*`, `alias.*`, plain columns (ignored: a subscription
/// returns whole rows); inside EXISTS also constants (`SELECT 1`).
fn check_targets(targets: &NodeList<'_>, scopes: &[Scope<'_>], in_exists: bool) -> PgResult<()> {
    for t in targets.iter() {
        let Some(rt) = t.as_res_target() else { return Err(unsupported("this select list")) };
        let Some(v) = rt.val else { return Err(unsupported("this select list")) };
        if let Some(cr) = v.as_column_ref() {
            let fields: Vec<Node<'_>> = cr.fields.iter().collect();
            if fields.last().is_some_and(|f| f.node_tag() == NodeTag::T_A_Star) {
                if fields.len() == 2 {
                    let q = fields[0].as_string().map(|s| s.sval).unwrap_or_default();
                    if q != scopes[scopes.len() - 1].qualifier {
                        return Err(err(
                            ERRCODE_UNDEFINED_TABLE,
                            format!("missing FROM-clause entry for table \"{q}\""),
                        ));
                    }
                } else if fields.len() > 2 {
                    return Err(unsupported("schema-qualified column references"));
                }
                continue;
            }
            let col = resolve_column(&cr.fields, scopes)?;
            check_same_table(&col, scopes)?;
            continue;
        }
        if in_exists && v.as_a_const().is_some() {
            continue;
        }
        return Err(unsupported_owned(format!(
            "{} in the select list (use * or plain columns)",
            expr_name(v)
        )));
    }
    Ok(())
}

fn resolve_column(fields: &NodeList<'_>, scopes: &[Scope<'_>]) -> PgResult<ColRef> {
    let names: Vec<&str> = fields
        .iter()
        .map(|f| {
            f.as_string()
                .map(|s| s.sval)
                .ok_or_else(|| unsupported("* or subscripts in column references"))
        })
        .collect::<PgResult<_>>()?;
    match names.as_slice() {
        [col] => Ok(ColRef { depth: scopes.len() - 1, name: col.to_string() }),
        [q, col] => {
            let Some(depth) = scopes.iter().rposition(|s| s.qualifier == *q) else {
                return Err(err(
                    ERRCODE_UNDEFINED_TABLE,
                    format!("missing FROM-clause entry for table \"{q}\""),
                ));
            };
            Ok(ColRef { depth, name: col.to_string() })
        }
        _ => Err(unsupported("schema-qualified column references")),
    }
}

/// A plain condition may only use the innermost table's columns.
fn check_same_table(col: &ColRef, scopes: &[Scope<'_>]) -> PgResult<()> {
    if col.depth == scopes.len() - 1 {
        return Ok(());
    }
    Err(unsupported_owned(format!(
        "a reference to outer table column \"{}\".\"{}\" outside an EXISTS correlation \
         (correlate with child.col = parent.col at the top level of the EXISTS WHERE)",
        scopes[col.depth].qualifier, col.name
    )))
}

fn flatten_and<'a>(n: Node<'a>, out: &mut Vec<Node<'a>>) {
    if let Some(b) = n.as_bool_expr() {
        if b.boolop == BoolExprType::AND_EXPR {
            for a in b.args.iter() {
                flatten_and(a, out);
            }
            return;
        }
    }
    out.push(n);
}

/// `child.col = parent.col` (either order) → `(parent col, child col)`.
/// Correlation with a table further out than the immediate parent is
/// rejected; so is a parent reference inside any other shape (by
/// `check_same_table` when the conjunct is translated as a condition).
fn correlation(n: Node<'_>, scopes: &[Scope<'_>]) -> PgResult<Option<(String, String)>> {
    let Some(e) = n.as_a_expr() else { return Ok(None) };
    if e.kind != A_Expr_Kind::AEXPR_OP || op_name(&e.name) != "=" {
        return Ok(None);
    }
    let (Some(l), Some(r)) = (e.lexpr.and_then(|l| l.as_column_ref()), e.rexpr.and_then(|r| r.as_column_ref()))
    else {
        return Ok(None);
    };
    let (l, r) = (resolve_column(&l.fields, scopes)?, resolve_column(&r.fields, scopes)?);
    let inner = scopes.len() - 1;
    let (parent, child) = match (l.depth == inner, r.depth == inner) {
        (true, false) => (r, l),
        (false, true) => (l, r),
        (true, true) => return Err(unsupported("comparisons between two columns of the same table")),
        (false, false) => return Err(unsupported("a condition on outer tables inside EXISTS")),
    };
    if parent.depth + 1 != inner {
        return Err(unsupported(
            "EXISTS correlated with a table other than the immediately enclosing one",
        ));
    }
    Ok(Some((parent.name, child.name)))
}

/// Unwrap `expr COLLATE "C"`; any other collation is rejected.
fn strip_collate(n: Node<'_>) -> PgResult<(Node<'_>, bool)> {
    let Some(c) = n.as_collate_clause() else { return Ok((n, false)) };
    let name = op_name(&c.collname);
    if name != "C" && name != "POSIX" {
        return Err(unsupported_owned(format!("COLLATE \"{name}\" (only \"C\")")));
    }
    let Some(arg) = c.arg else { return Err(unsupported("this COLLATE clause")) };
    Ok((arg, true))
}

/// Type `lit` for comparison with column `col` the way Postgres would (an
/// untyped string literal takes the column's type), and reject comparisons
/// whose engine result could differ from SQL's.
fn typed_literal(col: &str, info: ColInfo, op: &str, lit: Json, collate_c: bool) -> PgResult<Json> {
    if lit.is_null() {
        // `col op NULL`: false in the engine, unknown (filtered) in SQL.
        return Ok(lit);
    }
    let range = matches!(op, "<" | "<=" | ">" | ">=");
    let like = op.contains("LIKE");
    let shown = lit.to_string();
    let mismatch = |what: &str| {
        err(
            ERRCODE_DATATYPE_MISMATCH,
            format!("cannot compare column \"{col}\" with {what}: {shown}"),
        )
    };
    match info.class {
        ColClass::Json => Err(unsupported_owned(format!(
            "conditions on the json column {col} other than IS [NOT] NULL"
        ))),
        ColClass::Temporal => Err(unsupported_hint(
            format!("comparisons on the date/timestamp column {col}"),
            "Live queries see dates and timestamps as epoch milliseconds; only IS [NOT] NULL \
             and ORDER BY are supported on them."
                .into(),
        )),
        ColClass::Number | ColClass::Bool if like => {
            Err(mismatch("LIKE (it is not a text column)"))
        }
        ColClass::Number => match &lit {
            Json::Number(_) => Ok(lit.clone()),
            Json::String(s) => match s.trim().parse::<f64>() {
                Ok(v) if v.is_finite() => Ok(json!(v)),
                _ => Err(err(
                    ERRCODE_INVALID_TEXT_REPRESENTATION,
                    format!("invalid input syntax for a number: \"{s}\" (column \"{col}\")"),
                )),
            },
            _ => Err(mismatch("a non-numeric literal")),
        },
        ColClass::Bool => match &lit {
            Json::Bool(_) => Ok(lit.clone()),
            Json::String(s) => match parse_bool(s) {
                Some(b) => Ok(json!(b)),
                None => Err(err(
                    ERRCODE_INVALID_TEXT_REPRESENTATION,
                    format!("invalid input syntax for type boolean: \"{s}\""),
                )),
            },
            _ => Err(mismatch("a non-boolean literal")),
        },
        ColClass::Text | ColClass::Other if !lit.is_string() => {
            Err(mismatch("a non-string literal"))
        }
        ColClass::Text if range && !collate_c => Err(unsupported_hint(
            format!("{col} {op} ... without COLLATE \"C\""),
            format!(
                "Live queries compare strings bytewise; write {col} COLLATE \"C\" {op} ... so \
                 a fresh query compares the same way."
            ),
        )),
        ColClass::Text => Ok(lit),
        ColClass::Other if range || like => Err(unsupported_owned(format!(
            "{op} on {col} (live queries see this type as text; only =, <>, IN and IS NULL)"
        ))),
        ColClass::Other => Ok(lit),
    }
}

/// Postgres' boolean input (`boolin`): t/true/y/yes/on/1 and their negations,
/// case-insensitive, unique prefixes of the words accepted.
fn parse_bool(s: &str) -> Option<bool> {
    let v = s.trim().to_ascii_lowercase();
    let is_prefix = |word: &str, min: usize| v.len() >= min && word.starts_with(&v);
    if v == "1" || is_prefix("true", 1) || is_prefix("yes", 1) || is_prefix("on", 2) {
        Some(true)
    } else if v == "0" || is_prefix("false", 1) || is_prefix("no", 1) || is_prefix("off", 2) {
        Some(false)
    } else {
        None
    }
}

/// A literal operand, `None` when `n` is not a literal.
fn literal(n: Node<'_>) -> PgResult<Option<Json>> {
    let Some(c) = n.as_a_const() else { return Ok(None) };
    Ok(Some(match c.val {
        None => Json::Null,
        Some(ValUnion::Integer(i)) => json!(i.ival),
        Some(ValUnion::Float(f)) => {
            let v: f64 = f.fval.parse().map_err(|_| {
                err(ERRCODE_SYNTAX_ERROR, format!("invalid numeric literal \"{}\"", f.fval))
            })?;
            if !v.is_finite() {
                return Err(unsupported_owned(format!("the numeric literal {}", f.fval)));
            }
            json!(v)
        }
        Some(ValUnion::Boolean(b)) => json!(b.boolval),
        Some(ValUnion::String(s)) => json!(s.sval),
        Some(ValUnion::BitString(_)) => return Err(unsupported("bit-string literals")),
    }))
}

fn limit_value(n: Node<'_>) -> PgResult<Option<u64>> {
    match n.as_a_const().map(|c| c.val) {
        // LIMIT ALL / LIMIT NULL.
        Some(None) => Ok(None),
        Some(Some(ValUnion::Integer(i))) if i.ival >= 0 => Ok(Some(i.ival as u64)),
        Some(Some(ValUnion::Integer(_))) => Err(err(
            types_error::ERRCODE_INVALID_ROW_COUNT_IN_LIMIT_CLAUSE,
            "LIMIT must not be negative".into(),
        )),
        _ => Err(unsupported("a LIMIT that is not an integer constant")),
    }
}

#[cfg(test)]
mod tests;
