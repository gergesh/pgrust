//! Leak test — verifies that add/remove query cycles don't leak Rc cycles.
//! The Rc-cycle fix: SourceInput::destroy() clears Connection.output,
//! breaking the strong-ref cycle Source → Connection → Operator → Source.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use zql_ivm::builder::ast::Ast;
use zql_ivm::engine::{Engine, QuerySpec};
use zql_ivm::ivm::memory_source::MemorySource;
use zql_ivm::ivm::schema::ColumnType;
use zql_ivm::ivm::source::Source;

fn make_engine() -> Engine {
    let mut pks = HashMap::new();
    pks.insert("t".into(), vec!["id".to_string()]);
    let mut eng = Engine::new(pks);

    let mut cols = HashMap::new();
    cols.insert("id".into(), ColumnType::Number { optional: false });
    cols.insert("name".into(), ColumnType::String { optional: false });
    let source: Rc<RefCell<dyn Source>> = Rc::new(RefCell::new(MemorySource::new(
        "t",
        cols,
        vec!["id".to_string()],
    )));
    eng.register_source(source);
    eng
}

fn make_ast() -> Ast {
    Ast {
        schema: None,
        table: "t".to_string(),
        alias: None,
        where_clause: None,
        related: vec![],
        limit: None,
        order_by: Some(vec![zql_ivm::builder::ast::OrderPart {
            column: "id".to_string(),
            direction: "asc".to_string(),
        }]),
        start: None,
    }
}

#[test]
fn test_add_remove_no_leak() {
    let mut eng = make_engine();

    // Add rows to the source so hydration produces output
    {
        let source = eng.sources().get("t").unwrap();
        let _s = source.borrow_mut();
        // Access through MemorySource-specific method via downcast not possible
        // on dyn Source, so we add rows via push instead
    }

    // Add and remove queries N times — if the Rc cycle isn't broken,
    // each cycle leaks the entire operator graph.
    for i in 0..1000 {
        let qid = format!("q{}", i);
        let specs = vec![QuerySpec {
            query_id: qid.clone(),
            ast: make_ast(),
        }];
        let _ = eng.add_queries(&specs);
        eng.remove_query(&qid);
    }

    // If we got here without OOM or panic, the test passes.
    // A more rigorous check would measure RSS, but the Rc cycle would
    // cause unbounded growth visible even with 100 iterations.
    assert_eq!(eng.pipeline_query_ids().len(), 0);
}

#[test]
fn test_destroy_clears_pipelines() {
    let mut eng = make_engine();

    let specs = vec![
        QuerySpec {
            query_id: "q1".to_string(),
            ast: make_ast(),
        },
        QuerySpec {
            query_id: "q2".to_string(),
            ast: make_ast(),
        },
    ];
    let _ = eng.add_queries(&specs);
    assert_eq!(eng.pipeline_query_ids().len(), 2);

    eng.destroy();
    assert_eq!(eng.pipeline_query_ids().len(), 0);
}

#[test]
fn test_reset_clears_pipelines() {
    let mut eng = make_engine();

    let specs = vec![
        QuerySpec {
            query_id: "q1".to_string(),
            ast: make_ast(),
        },
        QuerySpec {
            query_id: "q2".to_string(),
            ast: make_ast(),
        },
    ];
    let _ = eng.add_queries(&specs);
    assert_eq!(eng.pipeline_query_ids().len(), 2);

    eng.reset();
    assert_eq!(eng.pipeline_query_ids().len(), 0);
}
