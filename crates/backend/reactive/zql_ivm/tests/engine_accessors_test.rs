//! Tests for the Engine accessors — ports of the pipeline-driver accessors in
//! `zero-cache` (getRow, transformedAst, initialized, cancel, setTableSpec).
//! These were untested (triage #25: engine/mod.rs L438/1347/1355/1365/1387).

use zql_ivm::ivm::data::RowMap;
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use zql_ivm::builder::ast::Ast;
use zql_ivm::engine::{Engine, QuerySpec};
use zql_ivm::ivm::data::{Row, Value};
use zql_ivm::ivm::memory_source::MemorySource;
use zql_ivm::ivm::schema::ColumnType;

fn make_source(name: &str, pk: &[&str]) -> Rc<RefCell<MemorySource>> {
    let columns: HashMap<String, ColumnType> = pk
        .iter()
        .map(|c| (c.to_string(), ColumnType::Number { optional: false }))
        .collect();
    Rc::new(RefCell::new(MemorySource::new(
        name,
        columns,
        pk.iter().map(|s| s.to_string()).collect(),
    )))
}

fn add_row(source: &Rc<RefCell<MemorySource>>, pairs: &[(&str, Value)]) {
    let map: RowMap = pairs
        .iter()
        .map(|(k, v)| (k.to_string().into(), v.clone()))
        .collect();
    source.borrow_mut().add_row(map);
}

fn basic_ast(table: &str) -> Ast {
    Ast {
        schema: None,
        table: table.to_string(),
        alias: None,
        where_clause: None,
        related: vec![],
        limit: None,
        order_by: None,
        start: None,
    }
}

// Port of TS `initialized`: false with no sources, true once a source is
// registered.
#[test]
fn initialized_reflects_registered_sources() {
    let mut engine = Engine::new(HashMap::new());
    assert!(!engine.initialized(), "fresh engine is not initialized");
    engine.register_source(make_source("users", &["id"]));
    assert!(engine.initialized(), "registering a source initializes it");
}

// Port of TS `getRow`: look a row up by table + primary key. Hit returns the
// row; missing PK and unknown table both return None.
#[test]
fn get_row_by_table_and_pk() {
    let source = make_source("users", &["id"]);
    add_row(
        &source,
        &[
            ("id", Value::F64(1.0)),
            ("name", Value::Str("Alice".into())),
        ],
    );
    let mut engine = Engine::new(HashMap::new());
    engine.register_source(source);

    let got: Option<Row> = engine.get_row("users", &[("id".into(), Value::F64(1.0))]);
    assert_eq!(
        got.and_then(|r| r.get("name").cloned()),
        Some(Value::Str("Alice".into()))
    );

    // Missing PK => None.
    assert!(
        engine
            .get_row("users", &[("id".into(), Value::F64(999.0))])
            .is_none(),
        "absent PK returns None"
    );
    // Unknown table => None (source lookup misses).
    assert!(
        engine
            .get_row("nope", &[("id".into(), Value::F64(1.0))])
            .is_none(),
        "unknown table returns None"
    );
}

// Port of TS `transformedAst`: the scalar-resolved logical AST is exposed per
// query after add_queries; an unknown query id returns None.
#[test]
fn transformed_ast_present_after_add_queries() {
    let source = make_source("users", &["id"]);
    add_row(&source, &[("id", Value::F64(1.0))]);
    let mut engine = Engine::new(HashMap::new());
    engine.register_source(source);
    engine.add_queries(&[QuerySpec {
        query_id: "q1".to_string(),
        ast: basic_ast("users"),
    }]);

    let ast = engine
        .transformed_ast("q1")
        .expect("q1 has a transformed AST");
    assert_eq!(ast.table, "users");
    assert!(
        engine.transformed_ast("does-not-exist").is_none(),
        "unknown query id returns None"
    );
}

// Port of TS `cancel`: flips the cancellation token, observable via
// cancellation_token().is_cancelled().
#[test]
fn cancel_sets_the_cancellation_token() {
    let engine = Engine::new(HashMap::new());
    assert!(
        !engine.cancellation_token().is_cancelled(),
        "token starts uncancelled"
    );
    engine.cancel();
    assert!(
        engine.cancellation_token().is_cancelled(),
        "cancel flips the token"
    );
}

// `set_table_spec` records a per-table spec (min_row_version). It has no public
// getter — its effect is via the streamer's version gating — so this pins that
// the setter integrates without disturbing get_row/hydrate on the same table.
#[test]
fn set_table_spec_coexists_with_hydrate() {
    let source = make_source("users", &["id"]);
    add_row(&source, &[("id", Value::F64(1.0))]);
    let mut engine = Engine::new(HashMap::new());
    engine.register_source(source);

    engine.set_table_spec("users", Some("00".to_string()));

    // Row still retrievable and the query still hydrates through the spec'd table.
    assert!(
        engine
            .get_row("users", &[("id".into(), Value::F64(1.0))])
            .is_some()
    );
    let results = engine.add_queries(&[QuerySpec {
        query_id: "q1".to_string(),
        ast: basic_ast("users"),
    }]);
    assert_eq!(results[0].changes.len(), 1);
}

// Port of the TS pipeline `hydrationRowCount` field (pipeline-driver.ts:774) +
// its `hydrationTimeMs` (773): `add_queries_streaming` must report, per query,
// how many rows the initial hydration produced and its wall-clock time — the
// payload the driver's `#logQueryPipelineLifecycle` (`VENDED`-parity) log emits.
// Mutation test: three rows so a dropped counter (0) or a hardcoded 1 both fail.
#[test]
fn hydration_row_count_tracks_rows_produced() {
    let source = make_source("users", &["id"]);
    add_row(&source, &[("id", Value::F64(1.0))]);
    add_row(&source, &[("id", Value::F64(2.0))]);
    add_row(&source, &[("id", Value::F64(3.0))]);
    let mut engine = Engine::new(HashMap::new());
    engine.register_source(source);

    let results = engine.add_queries(&[QuerySpec {
        query_id: "q1".to_string(),
        ast: basic_ast("users"),
    }]);
    assert_eq!(
        results[0].hydration_row_count, 3,
        "QueryResult carries the exact per-query hydration row count"
    );
    assert!(
        results[0].hydration_time_ms.is_finite() && results[0].hydration_time_ms >= 0.0,
        "QueryResult carries a non-negative hydration time"
    );
    // Accessor mirrors TS reading `pipeline.hydrationRowCount`.
    assert_eq!(
        engine.hydration_row_count("q1"),
        Some(3),
        "registered pipeline exposes its hydration row count"
    );
    assert_eq!(
        engine.hydration_row_count("does-not-exist"),
        None,
        "unknown query id returns None"
    );
}

/// Port of TS `PipelineDriver#getSource` → `mustGetTableSpec`
/// (pipeline-driver.ts:1054-1060, lite-tables.ts:326-339): building a query
/// for a table outside the registry THROWS, listing the registered tables
/// sorted, comma-joined, with the spelling hint. Before the port rust
/// substituted an empty input and the query hydrated to nothing.
#[test]
fn add_queries_unknown_table_throws_must_get_table_spec_error() {
    let mut engine = Engine::new(HashMap::new());
    engine.register_source(make_source("users", &["id"]));
    engine.register_source(make_source("issue", &["id"]));
    engine.register_source(make_source("_litestream_seq", &["id"]));
    engine.register_source(make_source("other.dotted", &["id"]));
    let spec = QuerySpec {
        query_id: "q1".to_string(),
        ast: basic_ast("nope"),
    };
    let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        engine.add_queries(&[spec]);
    }))
    .expect_err("an unknown table must throw, not hydrate to nothing");
    let message = payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
        .expect("panic payload is the Error message");
    assert_eq!(
        message,
        "table 'nope' is not one of: issue,users. Check the spelling and ensure that the table has a primary key."
    );
}
