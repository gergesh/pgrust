use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;


use mcx::MemoryContext;
use serde_json::{json, Value as Json};
use zql_ivm::builder::ast::{Condition, ValuePosition};
use zql_ivm::engine::{Engine, QuerySpec};
use zql_ivm::ivm::change::ChangeType;
use zql_ivm::ivm::data::{row, Value};
use zql_ivm::ivm::memory_source::MemorySource;
use zql_ivm::ivm::schema::ColumnType;
use zql_ivm::ivm::source::SourceChange;
use zql_ivm::replay::json_to_ast;

use super::{in_schema_public, translate, Catalog, ColClass, ColInfo, TableInfo};

// A leaked context per call: mcx's accounting pool races on concurrent
// context drops across test threads (the gram_core test note), and a
// thread_local would count against the TLS census in access/session.
fn ctx() -> &'static MemoryContext {
    Box::leak(Box::new(MemoryContext::new("sql-frontend-test")))
}

/// A fixed schema standing in for the server catalog. Column spec:
/// (name, class, NOT NULL).
struct FakeCatalog;

impl Catalog for FakeCatalog {
    fn table(&self, name: &str) -> types_error::PgResult<Rc<TableInfo>> {
        use ColClass as C;
        let (pk, cols): (&[&str], &[(&str, ColClass, bool)]) = match name {
            "issue" => (
                &["id"],
                &[
                    ("id", C::Number, true),
                    ("status", C::Text, true),
                    ("votes", C::Number, true),
                    ("score", C::Number, false),
                    ("title", C::Text, false),
                    ("created", C::Temporal, false),
                    ("project", C::Number, false),
                    ("done", C::Bool, false),
                    ("owner", C::Other, false),
                    ("meta", C::Json, false),
                ],
            ),
            "comment" => (
                &["id"],
                &[
                    ("id", C::Number, true),
                    ("issue_id", C::Number, true),
                    ("spam", C::Bool, false),
                    ("body", C::Text, false),
                    ("author", C::Text, false),
                    ("x", C::Number, false),
                ],
            ),
            "issue_label" => (
                &["issue_id", "label_id"],
                &[("issue_id", C::Number, true), ("label_id", C::Number, true), ("project_id", C::Number, false)],
            ),
            "label" => (&["id"], &[("id", C::Number, true), ("name", C::Text, false)]),
            // No primary key: ORDER BY is left exactly as written.
            "t" => (
                &[],
                &[
                    ("a", C::Number, false),
                    ("b", C::Number, false),
                    ("c", C::Text, false),
                    ("d", C::Number, false),
                    ("done", C::Bool, false),
                    ("Mixed", C::Text, false),
                    ("created", C::Temporal, false),
                ],
            ),
            _ => {
                return Err(Box::new(types_error::PgError::error(format!(
                    "relation \"{name}\" does not exist"
                ))))
            }
        };
        Ok(Rc::new(TableInfo {
            primary_key: pk.iter().map(|s| s.to_string()).collect(),
            columns: cols
                .iter()
                .map(|&(c, class, not_null)| (c.to_string(), ColInfo { class, not_null }))
                .collect(),
        }))
    }
}

fn ok(sql: &str) -> Json {
    translate(ctx().mcx(), sql, &FakeCatalog).unwrap_or_else(|e| panic!("{sql}: {}", e.message()))
}

#[track_caller]
fn rejects(sql: &str, needle: &str) {
    match translate(ctx().mcx(), sql, &FakeCatalog) {
        Ok(v) => panic!("{sql}: expected an error mentioning {needle:?}, got {v}"),
        Err(e) => assert!(
            e.message().contains(needle),
            "{sql}: error {:?} does not mention {needle:?}",
            e.message()
        ),
    }
}

fn simple(col: &str, op: &str, value: Json) -> Json {
    json!({"type": "simple", "op": op,
           "left": {"type": "column", "name": col},
           "right": {"type": "literal", "value": value}})
}

#[test]
fn filter_order_limit_example() {
    assert_eq!(
        ok("select * from issue where status = 'open' order by votes desc limit 5"),
        json!({
            "table": "issue",
            "where": simple("status", "=", json!("open")),
            "orderBy": [["votes", "desc"], ["id", "asc"]],
            "limit": 5
        })
    );
}

#[test]
fn exists_example() {
    assert_eq!(
        ok("select * from issue i where exists (select 1 from comment c where c.issue_id = i.id)"),
        json!({
            "table": "issue",
            "where": {
                "type": "correlatedSubquery",
                "op": "EXISTS",
                "related": {
                    "correlation": {"parentField": ["id"], "childField": ["issue_id"]},
                    "subquery": {"table": "comment", "alias": "zsubq_comment_1",
                                 "orderBy": [["id", "asc"]]}
                }
            },
            "orderBy": [["id", "asc"]]
        })
    );
}

#[test]
fn primary_key_completes_the_order() {
    assert_eq!(ok("select * from issue"), json!({"table": "issue", "orderBy": [["id", "asc"]]}));
    assert_eq!(
        ok("select id, title from public.issue order by created nulls first"),
        json!({"table": "issue", "orderBy": [["created", "asc"], ["id", "asc"]]})
    );
    // A table without a primary key keeps the written order (the server
    // catalog never returns one: subscribed tables must have a key).
    assert_eq!(ok("select * from t"), json!({"table": "t"}));
}

/// NULL placement: the engine sorts NULL lowest (ASC NULLS FIRST, DESC NULLS
/// LAST). Postgres' default is the opposite, so a nullable ORDER BY column
/// must spell out the engine's placement; NOT NULL columns take any form.
#[test]
fn order_by_null_placement_must_match_sql() {
    let order = |sql: &str| ok(sql)["orderBy"].clone();
    assert_eq!(order("select * from issue order by score nulls first"), json!([["score", "asc"], ["id", "asc"]]));
    assert_eq!(order("select * from issue order by score desc nulls last"), json!([["score", "desc"], ["id", "asc"]]));
    // NOT NULL: every spelling is the same order.
    for q in ["votes", "votes asc", "votes nulls last", "votes desc", "votes desc nulls first"] {
        let dir = if q.contains("desc") { "desc" } else { "asc" };
        assert_eq!(order(&format!("select * from issue order by {q}")), json!([["votes", dir], ["id", "asc"]]));
    }
    rejects("select * from issue order by score", "ORDER BY score ASC on a nullable column: add NULLS FIRST");
    rejects("select * from issue order by score asc nulls last", "add NULLS FIRST");
    rejects("select * from issue order by score desc", "ORDER BY score DESC on a nullable column: add NULLS LAST");
    rejects("select * from issue order by score desc nulls first", "add NULLS LAST");
    let e = translate(ctx().mcx(), "select * from issue order by score desc", &FakeCatalog).unwrap_err();
    assert_eq!(
        e.hint(),
        Some("Add NULLS LAST after ORDER BY score DESC, or declare the column NOT NULL.")
    );
}

/// Text order: the engine compares strings bytewise, which is `COLLATE "C"`.
#[test]
fn text_ordering_requires_collate_c() {
    assert_eq!(
        ok(r#"select * from issue order by status collate "C" desc"#)["orderBy"],
        json!([["status", "desc"], ["id", "asc"]])
    );
    assert_eq!(
        ok(r#"select * from issue where title collate "C" >= 'm'"#)["where"],
        simple("title", ">=", json!("m"))
    );
    assert_eq!(
        ok(r#"select * from issue where title < 'm' collate "POSIX""#)["where"],
        simple("title", "<", json!("m"))
    );
    // Equality, IN and LIKE do not depend on the collation.
    assert_eq!(ok("select * from issue where title = 'x'")["where"], simple("title", "=", json!("x")));
    rejects("select * from issue order by status", "ORDER BY status without COLLATE \"C\"");
    rejects("select * from issue where title > 'm'", "title > ... without COLLATE \"C\"");
    rejects(r#"select * from issue order by status collate "en_US""#, "COLLATE \"en_US\" (only \"C\")");
    rejects("select * from issue order by owner", "ORDER BY owner (live queries see this type as text");
    rejects("select * from issue where owner > 'a'", "> on owner");
    rejects("select * from issue order by meta", "ORDER BY the json column meta");
}

/// Literals are typed by their column, like Postgres' untyped literals.
#[test]
fn literals_take_the_column_type() {
    let w = |cond: &str| ok(&format!("select * from issue where {cond}"))["where"].clone();
    assert_eq!(w("votes > '5'"), simple("votes", ">", json!(5.0)));
    assert_eq!(w("votes in ('1', 2)"), simple("votes", "IN", json!([1.0, 2])));
    assert_eq!(w("done = 'yes'"), simple("done", "=", json!(true)));
    assert_eq!(w("done <> 'f'"), simple("done", "!=", json!(false)));
    assert_eq!(w("owner = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'"),
               simple("owner", "=", json!("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")));
    assert_eq!(w("created is not null"), simple("created", "IS NOT", Json::Null));
    rejects("select * from issue where votes = 'x'", "invalid input syntax for a number");
    rejects("select * from issue where done = 'maybe'", "invalid input syntax for type boolean");
    rejects("select * from issue where title = 5", "non-string literal");
    rejects("select * from issue where votes = true", "non-numeric literal");
    rejects("select * from issue where votes like '1%'", "not a text column");
    rejects("select * from issue where created > 5", "date/timestamp column created");
    rejects("select * from issue where meta = '{}'", "json column meta");
    rejects("select * from issue where status", "argument of WHERE must be type boolean");
    rejects("select * from issue where nope = 1", "column \"nope\" does not exist");
    rejects("select * from issue order by nope", "column \"nope\" does not exist");
    rejects("select * from nope", "relation \"nope\" does not exist");
    rejects(
        "select * from issue i where exists (select 1 from comment c where c.body = i.id)",
        "different kinds",
    );
}

/// The engine's simple predicates are false whenever the column value or the
/// literal is NULL (zql_ivm builder/filter.rs `create_simple_predicate`),
/// for every operator but IS / IS NOT: a WHERE clause's treatment of SQL's
/// unknown. So `<>`, NOT LIKE, NOT IN and pushed-down NOTs never match NULL,
/// as in Postgres.
#[test]
fn null_comparisons_follow_sql_three_valued_logic() {
    use zql_ivm::builder::filter::create_simple_predicate;
    let pred = |sql_cond: &str| {
        let v = ok(&format!("select * from t where {sql_cond}"));
        let Some(Condition::Simple(s)) = json_to_ast(&v).where_clause else { panic!("simple") };
        create_simple_predicate(&s)
    };
    let null_row = row([("a".to_string(), Value::Null), ("c".to_string(), Value::Null)]);
    let a1 = row([("a".to_string(), Value::F64(1.0)), ("c".to_string(), Value::Str("y".into()))]);
    for cond in [
        "a = 1", "a <> 1", "a < 1", "a >= 1", "not a = 1", "not a < 1", "a in (1, 2)",
        "a not in (1, 2)", "not a in (1)", "c like 'x%'", "c not like 'x%'", "c not ilike 'x%'",
        "a = null", "a <> null", "not a = null",
    ] {
        assert!(!pred(cond)(&null_row), "{cond} must not match a NULL column (SQL: unknown)");
    }
    // Sanity: the same predicates do match non-NULL rows where SQL would.
    for cond in ["a = 1", "not a < 1", "a not in (2)", "c not like 'x%'", "a is not null"] {
        assert!(pred(cond)(&a1), "{cond} must match a = 1");
    }
    assert!(pred("a is null")(&null_row));
    assert!(!pred("a = null")(&a1), "comparison with NULL is never true");
}

#[test]
fn comparison_operators_and_literals() {
    let w = |cond: &str| ok(&format!("select * from t where {cond}"))["where"].clone();
    assert_eq!(w("a = 1"), simple("a", "=", json!(1)));
    assert_eq!(w("a <> 1"), simple("a", "!=", json!(1)));
    assert_eq!(w("a != 1"), simple("a", "!=", json!(1)));
    assert_eq!(w("a < -2"), simple("a", "<", json!(-2)));
    assert_eq!(w("a <= 1.5"), simple("a", "<=", json!(1.5)));
    assert_eq!(w("a > 1e3"), simple("a", ">", json!(1000.0)));
    assert_eq!(w("a >= 12345678901"), simple("a", ">=", json!(12345678901.0)));
    // literal on the left: the operator is mirrored.
    assert_eq!(w("5 < a"), simple("a", ">", json!(5)));
    assert_eq!(w("5 >= a"), simple("a", "<=", json!(5)));
    assert_eq!(w("'x' = c"), simple("c", "=", json!("x")));
    assert_eq!(w("done = true"), simple("done", "=", json!(true)));
    assert_eq!(w("a = null"), simple("a", "=", Json::Null));
    assert_eq!(w("\"Mixed\" = 'it''s'"), simple("Mixed", "=", json!("it's")));
    assert_eq!(w("a is null"), simple("a", "IS", Json::Null));
    assert_eq!(w("a is not null"), simple("a", "IS NOT", Json::Null));
    assert_eq!(w("c like 'x%'"), simple("c", "LIKE", json!("x%")));
    assert_eq!(w("c not like 'x%'"), simple("c", "NOT LIKE", json!("x%")));
    assert_eq!(w("c ilike 'x%'"), simple("c", "ILIKE", json!("x%")));
    assert_eq!(w("c not ilike 'x%'"), simple("c", "NOT ILIKE", json!("x%")));
    assert_eq!(w("a in (1, 2, 3)"), simple("a", "IN", json!([1, 2, 3])));
    assert_eq!(w("c not in ('x', 'y')"), simple("c", "NOT IN", json!(["x", "y"])));
    assert_eq!(w("done"), simple("done", "=", json!(true)));
    assert_eq!(w("not done"), simple("done", "!=", json!(true)));
    assert_eq!(w("t.a = 1"), simple("a", "=", json!(1)));
}

#[test]
fn and_or_and_not_pushdown() {
    let w = |cond: &str| ok(&format!("select * from t where {cond}"))["where"].clone();
    assert_eq!(
        w("a = 1 and (b = 2 or c = 'z')"),
        json!({"type": "and", "conditions": [
            simple("a", "=", json!(1)),
            {"type": "or", "conditions": [simple("b", "=", json!(2)), simple("c", "=", json!("z"))]}
        ]})
    );
    // De Morgan down to the leaves.
    assert_eq!(
        w("not (a = 1 and b > 2)"),
        json!({"type": "or", "conditions": [simple("a", "!=", json!(1)), simple("b", "<=", json!(2))]})
    );
    assert_eq!(
        w("not (a < 1 or b is null or c like 'x' or d in (1))"),
        json!({"type": "and", "conditions": [
            simple("a", ">=", json!(1)),
            simple("b", "IS NOT", Json::Null),
            simple("c", "NOT LIKE", json!("x")),
            simple("d", "NOT IN", json!([1]))
        ]})
    );
    assert_eq!(w("not not a = 1"), simple("a", "=", json!(1)));
    assert_eq!(w("not a is not null"), simple("a", "IS", Json::Null));
}

#[test]
fn exists_variants() {
    // NOT EXISTS, unqualified child column, extra child conditions,
    // multi-column correlation (either operand order), no alias.
    let v = ok(
        "select * from issue where not exists (select * from issue_label \
         where issue_label.issue_id = issue.id and issue.project = project_id and label_id > 3)",
    );
    assert_eq!(
        v["where"],
        json!({"type": "correlatedSubquery", "op": "NOT EXISTS", "related": {
            "correlation": {"parentField": ["id", "project"], "childField": ["issue_id", "project_id"]},
            "subquery": {"table": "issue_label", "alias": "zsubq_issue_label_1",
                         "where": simple("label_id", ">", json!(3)),
                         "orderBy": [["issue_id", "asc"], ["label_id", "asc"]]}
        }})
    );
    // NOT pushed through EXISTS; two conditions become an AND.
    let v = ok(
        "select * from issue i where not (exists (select 1 from comment c where c.issue_id = i.id \
         and c.spam = false and c.body like '%x%'))",
    );
    assert_eq!(v["where"]["op"], "NOT EXISTS");
    assert_eq!(
        v["where"]["related"]["subquery"]["where"],
        json!({"type": "and", "conditions": [
            simple("spam", "=", json!(false)), simple("body", "LIKE", json!("%x%"))
        ]})
    );
}

#[test]
fn nested_exists_and_alias_numbering() {
    let v = ok(
        "select * from issue i where exists (select 1 from issue_label il where il.issue_id = i.id \
           and exists (select 1 from label l where l.id = il.label_id and l.name = 'bug')) \
         or exists (select 1 from comment c where c.issue_id = i.id)",
    );
    let or = &v["where"];
    assert_eq!(or["type"], "or");
    let outer = &or["conditions"][0]["related"];
    assert_eq!(outer["subquery"]["alias"], "zsubq_issue_label_1");
    let inner = &outer["subquery"]["where"];
    assert_eq!(inner["type"], "correlatedSubquery");
    assert_eq!(
        inner["related"]["correlation"],
        json!({"parentField": ["label_id"], "childField": ["id"]})
    );
    assert_eq!(inner["related"]["subquery"]["alias"], "zsubq_label_2");
    assert_eq!(inner["related"]["subquery"]["where"], simple("name", "=", json!("bug")));
    assert_eq!(or["conditions"][1]["related"]["subquery"]["alias"], "zsubq_comment_3");
}

#[test]
fn order_by_and_limit() {
    assert_eq!(
        ok(r#"select * from issue i order by i.votes desc nulls last, title collate "C" nulls first, id desc limit all"#),
        json!({"table": "issue", "orderBy": [["votes", "desc"], ["title", "asc"], ["id", "desc"]]})
    );
    assert_eq!(
        ok("select * from issue_label order by label_id limit 0"),
        json!({"table": "issue_label",
               "orderBy": [["label_id", "asc"], ["issue_id", "asc"]], "limit": 0})
    );
    assert_eq!(ok("select * from issue order by id, id")["orderBy"], json!([["id", "asc"]]));
    assert_eq!(ok("select * from issue fetch first 3 rows only")["limit"], json!(3));
}

#[test]
fn output_round_trips_through_the_engine_ast_reader() {
    let v = ok(
        "select * from issue i where (status = 'open' or votes >= 10) and \
         exists (select 1 from comment c where c.issue_id = i.id and c.author in ('a', 'b')) \
         order by votes desc limit 5",
    );
    let ast = json_to_ast(&v);
    assert_eq!(ast.table, "issue");
    assert_eq!(ast.limit, Some(5));
    let order: Vec<_> =
        ast.order_by.unwrap().into_iter().map(|p| (p.column, p.direction)).collect();
    assert_eq!(order, [("votes".into(), "desc".into()), ("id".into(), "asc".into())]);
    let Some(Condition::And(conds)) = ast.where_clause else { panic!("AND") };
    let Condition::Or(ors) = &conds[0] else { panic!("OR") };
    let Condition::Simple(s) = &ors[1] else { panic!("simple") };
    assert_eq!(s.op, ">=");
    assert!(matches!(&s.left, ValuePosition::Column { name } if name == "votes"));
    assert!(matches!(s.right, ValuePosition::Literal { value: Value::F64(n) } if n == 10.0));
    let Condition::CorrelatedSubquery(csq) = &conds[1] else { panic!("EXISTS") };
    assert_eq!(csq.op, "EXISTS");
    assert_eq!(csq.related.parent_key, ["id"]);
    assert_eq!(csq.related.child_key, ["issue_id"]);
    assert_eq!(csq.related.relationship_name, "zsubq_comment_1");
    assert_eq!(csq.related.subquery.table, "comment");
    let Some(Condition::Simple(inl)) = &csq.related.subquery.where_clause else { panic!("IN") };
    assert_eq!(inl.op, "IN");
}

#[test]
fn rejects_unsupported_constructs_by_name() {
    let cases: &[(&str, &str)] = &[
        ("select * from issue join comment on true", "JOIN"),
        ("select * from issue, comment", "more than one table"),
        ("select * from (select * from issue) s", "subqueries in FROM"),
        ("select * from generate_series(1, 3)", "functions in FROM"),
        ("select count(*) from issue", "aggregates (count)"),
        ("select status, count(id) from issue group by status", "GROUP BY"),
        ("select distinct status from issue", "DISTINCT"),
        ("select distinct on (status) * from issue", "DISTINCT"),
        ("select rank() over () from issue", "window functions (rank)"),
        ("select (select 1) from issue", "subqueries in the select list"),
        ("select votes + 1 from issue", "select list"),
        ("select * from issue offset 5", "OFFSET"),
        ("select * from issue limit 5 offset 1", "OFFSET"),
        ("with x as (select 1) select * from issue", "WITH"),
        ("select * from issue union select * from issue", "UNION"),
        ("select * from issue having true", "HAVING"),
        ("select * from issue for update", "FOR UPDATE"),
        ("select * from issue where lower(title) = 'x'", "function calls (lower)"),
        ("select * from issue where id = $1", "parameters ($n)"),
        ("select * from issue where created > '2024-01-01'::date", "type casts"),
        ("select * from issue where votes + 1 > 2", "operator +"),
        ("select * from issue where votes = id", "two columns"),
        ("select * from issue where votes between 1 and 2", "BETWEEN"),
        ("select * from issue where votes is distinct from 1", "DISTINCT FROM"),
        ("select * from issue where title similar to 'x'", "SIMILAR TO"),
        ("select * from issue where id in (select issue_id from comment)", "IN (subquery)"),
        ("select * from issue where votes = (select 1)", "scalar subqueries"),
        ("select * from issue where votes = any(array[1])", "ANY"),
        ("select * from issue where id in (1, null)", "NULL inside an IN list"),
        ("select * from issue where id in (1, votes)", "literals only"),
        ("select * from issue where true", "constant WHERE"),
        ("select * from issue where done is true", "IS [NOT] TRUE"),
        ("select * from issue order by 1", "ORDER BY by position"),
        ("select * from issue order by lower(title)", "ORDER BY function calls"),
        ("select * from issue order by score nulls last", "NULLS FIRST"),
        ("select * from issue order by score desc nulls first", "NULLS LAST"),
        ("select * from issue limit 1 + 1", "LIMIT that is not an integer"),
        ("select * from issue fetch first 1 rows with ties", "WITH TIES"),
        ("select * from other.issue", "outside schema public"),
        ("select * from only issue", "ONLY"),
        ("select * from issue where x.a = 1", "missing FROM-clause entry for table \"x\""),
        ("select 1", "SELECT without FROM"),
        ("values (1)", "VALUES"),
        ("insert into issue values (1)", "INSERT (only SELECT)"),
        ("select 1 from issue; select 2 from issue", "multiple statements"),
        ("", "an empty query"),
        // EXISTS shapes.
        ("select * from issue i where exists (select 1 from comment c)", "uncorrelated EXISTS"),
        ("select * from issue i where exists (select 1 from comment c where c.x = 1)", "uncorrelated"),
        (
            "select * from issue i where exists (select 1 from comment c where c.issue_id = i.id or c.x = 1)",
            "two columns",
        ),
        (
            "select * from issue i where exists (select 1 from comment c where c.issue_id > i.id)",
            "two columns",
        ),
        (
            "select * from issue i where exists (select 1 from comment c where c.issue_id = i.id and i.votes > 1)",
            "outer table column",
        ),
        (
            "select * from issue i where exists (select count(*) from comment c where c.issue_id = i.id)",
            "aggregates (count)",
        ),
        (
            "select * from issue i where exists (select 1 from comment c where c.issue_id = i.id limit 0)",
            "LIMIT 0 inside EXISTS",
        ),
        (
            "select * from issue i where exists (select 1 from issue_label il where il.issue_id = i.id \
             and exists (select 1 from label l where l.id = i.id))",
            "immediately enclosing",
        ),
    ];
    for (sql, needle) in cases {
        rejects(sql, needle);
    }
}

#[test]
fn syntax_errors_come_from_the_parser() {
    let e = translate(ctx().mcx(), "select * form issue", &FakeCatalog).unwrap_err();
    assert!(e.message().contains("syntax error"), "{}", e.message());
}

/// End to end through the engine: translated SQL hydrates and advances with
/// the same results SQL would give.
#[test]
fn translated_queries_run_in_the_engine() {
    let str_col = |opt| ColumnType::String { optional: opt };
    let num_col = |opt| ColumnType::Number { optional: opt };
    let mut eng = Engine::new(HashMap::new());
    let issue = MemorySource::new(
        "issue",
        HashMap::from([
            ("id".to_string(), num_col(false)),
            ("status".to_string(), str_col(false)),
            ("score".to_string(), num_col(true)),
        ]),
        vec!["id".into()],
    );
    let comment = MemorySource::new(
        "comment",
        HashMap::from([("id".to_string(), num_col(false)), ("issue_id".to_string(), num_col(false))]),
        vec!["id".into()],
    );
    eng.register_source(Rc::new(RefCell::new(issue)));
    eng.register_source(Rc::new(RefCell::new(comment)));
    let issue_row = |id: f64, status: &str, score: Option<f64>| {
        row([
            ("id".to_string(), Value::F64(id)),
            ("status".to_string(), Value::Str(status.into())),
            ("score".to_string(), score.map_or(Value::Null, Value::F64)),
        ])
    };
    let comment_row = |id: f64, issue_id: f64| {
        row([("id".to_string(), Value::F64(id)), ("issue_id".to_string(), Value::F64(issue_id))])
    };
    for r in [
        issue_row(1.0, "open", Some(3.0)),
        issue_row(2.0, "open", Some(9.0)),
        issue_row(3.0, "closed", Some(20.0)),
        issue_row(4.0, "open", None),
    ] {
        eng.sources()["issue"].borrow_mut().push(SourceChange::Add { row: r });
    }
    eng.sources()["comment"].borrow_mut().push(SourceChange::Add { row: comment_row(10.0, 3.0) });

    let ids = |changes: &[zql_ivm::streamer::RowChange]| -> Vec<(ChangeType, i64)> {
        changes
            .iter()
            .filter(|rc| &*rc.table == "issue" && !rc.is_hidden)
            .map(|rc| match rc.row_key.get("id") {
                Some(Value::F64(n)) => (rc.change_type, *n as i64),
                other => panic!("{other:?}"),
            })
            .collect()
    };
    let q = |id: &str, sql: &str| QuerySpec {
        query_id: id.into(),
        ast: json_to_ast(&translate(ctx().mcx(), sql, &FakeCatalog).unwrap()),
    };
    let res = eng.add_queries(&[
        q("top", "select * from issue where status = 'open' order by score desc nulls last limit 2"),
        q("commented", "select * from issue i where exists (select 1 from comment c where c.issue_id = i.id)"),
        q("uncommented", "select * from issue i where not exists (select 1 from comment c where c.issue_id = i.id) and score is not null"),
    ]);
    let by_id: HashMap<_, _> = res.iter().map(|r| (r.query_id.as_str(), ids(&r.changes))).collect();
    // DESC NULLS LAST: issue 4 (NULL score) sorts after the others in both.
    assert_eq!(by_id["top"], [(ChangeType::Add, 2), (ChangeType::Add, 1)]);
    assert_eq!(by_id["commented"], [(ChangeType::Add, 3)]);
    let mut unc: Vec<_> = by_id["uncommented"].iter().map(|(_, id)| *id).collect();
    unc.sort();
    assert_eq!(unc, [1, 2]);

    let out = eng.advance(&[("comment".into(), SourceChange::Add { row: comment_row(11.0, 1.0) })]);
    let changes: Vec<_> = out
        .iter()
        .filter(|rc| &*rc.table == "issue" && !rc.is_hidden)
        .map(|rc| (rc.query_id.to_string(), rc.change_type))
        .collect();
    assert!(changes.contains(&("commented".into(), ChangeType::Add)), "{changes:?}");
    assert!(changes.contains(&("uncommented".into(), ChangeType::Remove)), "{changes:?}");
    assert!(!changes.iter().any(|(q, _)| q == "top"), "{changes:?}");
}

/// The server catalog's qualified names, as `catalog::lookup_table` builds
/// them from `quote_ident` (which may or may not quote `public`).
#[test]
fn schema_public_check_accepts_quoted_and_bare_public() {
    assert!(in_schema_public("\"public\".\"issue\""));
    assert!(in_schema_public("public.issue"));
    assert!(in_schema_public("public.\"Mixed\""));
    assert!(!in_schema_public("\"other\".\"issue\""));
    assert!(!in_schema_public("\"publicx\".\"issue\""));
    assert!(!in_schema_public("postgres.issue"));
}
