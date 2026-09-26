//! pgrust-local: the embedding surface a host uses — `Engine` + a registered
//! `Source`, queries given as Zero wire-format AST JSON (`replay::json_to_ast`),
//! hydrate via `add_queries`, then incremental `advance`. Uses `MemorySource`,
//! i.e. no SQLite on the hydrate/advance path.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use serde_json::json;
use zql_ivm::engine::{Engine, QuerySpec};
use zql_ivm::ivm::change::ChangeType;
use zql_ivm::ivm::data::{Row, Value, row};
use zql_ivm::ivm::memory_source::MemorySource;
use zql_ivm::ivm::schema::ColumnType;
use zql_ivm::ivm::source::SourceChange;
use zql_ivm::replay::json_to_ast;

fn issue(id: &str, status: &str) -> Row {
    row([
        ("id".to_string(), Value::Str(id.into())),
        ("status".to_string(), Value::Str(status.into())),
    ])
}

fn comment(id: &str, issue_id: &str) -> Row {
    row([
        ("id".to_string(), Value::Str(id.into())),
        ("issueID".to_string(), Value::Str(issue_id.into())),
    ])
}

fn engine() -> Engine {
    let mut eng = Engine::new(HashMap::from([
        ("issue".to_string(), vec!["id".to_string()]),
        ("comment".to_string(), vec!["id".to_string()]),
    ]));
    let issues = MemorySource::new(
        "issue",
        HashMap::from([
            ("id".to_string(), ColumnType::String { optional: false }),
            ("status".to_string(), ColumnType::String { optional: false }),
        ]),
        vec!["id".to_string()],
    );
    let comments = MemorySource::new(
        "comment",
        HashMap::from([
            ("id".to_string(), ColumnType::String { optional: false }),
            ("issueID".to_string(), ColumnType::String { optional: false }),
        ]),
        vec!["id".to_string()],
    );
    eng.register_source(Rc::new(RefCell::new(issues)));
    eng.register_source(Rc::new(RefCell::new(comments)));
    // Seed data through the source itself; no pipelines are connected yet.
    let changes = [
        ("issue", issue("i1", "open")),
        ("issue", issue("i2", "closed")),
        ("issue", issue("i3", "open")),
        ("comment", comment("c1", "i3")),
    ];
    for (table, r) in changes {
        let src = eng.sources()[table].clone();
        src.borrow_mut().push(SourceChange::Add { row: r });
    }
    eng
}

fn ids(changes: &[zql_ivm::streamer::RowChange], table: &str) -> Vec<(ChangeType, String)> {
    changes
        .iter()
        .filter(|rc| &*rc.table == table && !rc.is_hidden)
        .map(|rc| match rc.row_key.get("id") {
            Some(Value::Str(s)) => (rc.change_type, s.to_string()),
            other => panic!("unexpected row key {other:?}"),
        })
        .collect()
}

#[test]
fn filter_order_limit_hydrates_and_advances() {
    let mut eng = engine();
    let ast = json_to_ast(&json!({
        "table": "issue",
        "where": {
            "type": "simple",
            "op": "=",
            "left": {"type": "column", "name": "status"},
            "right": {"type": "literal", "value": "open"}
        },
        "orderBy": [["id", "asc"]],
        "limit": 10
    }));
    let results = eng.add_queries(&[QuerySpec {
        query_id: "open-issues".into(),
        ast,
    }]);
    assert_eq!(results.len(), 1);
    assert_eq!(
        ids(&results[0].changes, "issue"),
        vec![(ChangeType::Add, "i1".into()), (ChangeType::Add, "i3".into())]
    );

    let out = eng.advance(&[
        ("issue".into(), SourceChange::Add { row: issue("i4", "open") }),
        (
            "issue".into(),
            SourceChange::Edit {
                row: issue("i1", "closed"),
                old_row: issue("i1", "open"),
            },
        ),
    ]);
    assert_eq!(
        ids(&out, "issue"),
        vec![(ChangeType::Add, "i4".into()), (ChangeType::Remove, "i1".into())]
    );
}

#[test]
fn exists_subquery_hydrates_and_advances() {
    let mut eng = engine();
    // issue WHERE EXISTS (comment WHERE comment.issueID = issue.id)
    let ast = json_to_ast(&json!({
        "table": "issue",
        "where": {
            "type": "correlatedSubquery",
            "op": "EXISTS",
            "related": {
                "correlation": {"parentField": ["id"], "childField": ["issueID"]},
                "subquery": {"table": "comment", "alias": "comments"}
            }
        },
        "orderBy": [["id", "asc"]]
    }));
    let results = eng.add_queries(&[QuerySpec {
        query_id: "commented-issues".into(),
        ast,
    }]);
    assert_eq!(
        ids(&results[0].changes, "issue"),
        vec![(ChangeType::Add, "i3".into())]
    );

    let out = eng.advance(&[(
        "comment".into(),
        SourceChange::Add { row: comment("c2", "i2") },
    )]);
    assert_eq!(ids(&out, "issue"), vec![(ChangeType::Add, "i2".into())]);
}
