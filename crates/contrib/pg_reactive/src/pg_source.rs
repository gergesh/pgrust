//! PgSource: the engine's `Source` over a pgrust heap table. A port of
//! `zql_ivm`'s `sqlite/table_source.rs` (zqlite table-source.ts) where
//! `fetch` runs the compiled SELECT through SPI under the host's pinned PREV
//! snapshot (the caller pushes it as the active snapshot), and `push` never
//! writes: the table already holds the change. Changes pushed during the
//! current advance are layered over PREV exactly like TableSource's
//! `applied_changes` overlay, so reads observe "PREV + the batch so far".
//!
//! Errors inside `fetch` cannot travel through the `Source`/`Input` traits;
//! they unwind with a `Box<PgError>` payload, which the host catches
//! (host.rs `catch_engine`), aborts its transaction and resyncs.

use std::cell::RefCell;
use std::cmp::Ordering as CmpOrdering;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use types_error::PgResult;
use zql_ivm::builder::ast::Condition;
use zql_ivm::builder::debug_delegate::SharedDebug;
use zql_ivm::ivm::change::{make_add_change, make_edit_change, make_remove_change, Change};
use zql_ivm::ivm::data::{compare_values, make_comparator, Comparator, Node, Row, RowMap, SortOrder, Value};
use zql_ivm::ivm::filter_push::filter_push;
use zql_ivm::ivm::memory_source::{apply_source_overlays, HistoricalOverlayContext};
use zql_ivm::ivm::operator::{Basis, FetchRequest, Input, InputBase, OutputHandle, Shared, Start};
use zql_ivm::ivm::schema::{ColumnType, SourceSchema, System};
use zql_ivm::ivm::source::{Source, SourceChange};
use zql_ivm::ivm::stream::NodeStream;

use crate::catalog::TableMeta;
use crate::sql_builder::build_select;
use crate::values::{datum_to_value, quote_ident, sql_literal};

/// Unwind with a PgError payload (see module doc).
fn raise(e: Box<types_error::PgError>) -> ! {
    std::panic::panic_any(e)
}

/// Run a SELECT produced by `build_select` (columns in `meta` order) and
/// convert its rows. The active snapshot is the host's PREV.
pub(crate) fn run_query(meta: &TableMeta, sql: &str) -> PgResult<Vec<Row>> {
    let rc = spi::SPI_execute(sql, true, 0)?;
    if rc != spi::SPI_OK_SELECT {
        return Err(Box::new(types_error::PgError::error(format!(
            "pg_reactive: SPI_execute returned {} for {sql}",
            spi::SPI_result_code_string(rc)
        ))));
    }
    let n = spi::SPI_processed() as usize;
    let Some(h) = spi::SPI_tuptable() else { return Ok(Vec::new()) };
    let ctx = mcx::MemoryContext::new("pg_reactive fetch");
    let mcx = ctx.mcx();
    let rows = spi::tuptable_with(h, |t| -> PgResult<Vec<Row>> {
        let mut rows = Vec::with_capacity(n);
        for tuple in t.vals.iter().take(n) {
            let mut map: RowMap = FxHashMap::with_capacity_and_hasher(meta.columns.len(), Default::default());
            for (i, col) in meta.columns.iter().enumerate() {
                let fno = i as i32 + 1;
                let (d, isnull) = spi::SPI_getbinval(tuple, &t.tupdesc, fno);
                let typoid = t.tupdesc.attrs[i].atttypid;
                map.insert(col.name.clone(), datum_to_value(mcx, d, isnull, typoid)?);
            }
            rows.push(Arc::new(map));
        }
        Ok(rows)
    })?;
    spi::SPI_freetuptable(h)?;
    Ok(rows)
}

/// A downstream consumer of the source (TableSource's `TableConnection`).
struct PgConnection {
    order: Rc<Vec<(String, String)>>,
    internal_sort: SortOrder,
    split_edit_keys: Option<Vec<String>>,
    compare_rows: Comparator,
    filter_predicate: Option<Arc<dyn Fn(&Row) -> bool>>,
    last_pushed_epoch: usize,
    output: Option<OutputHandle>,
}

type SharedOverlay = Rc<RefCell<Option<(usize, SourceChange)>>>;

/// Clears the overlay on drop, even when a push unwinds.
struct OverlayGuard(SharedOverlay);
impl Drop for OverlayGuard {
    fn drop(&mut self) {
        *self.0.borrow_mut() = None;
    }
}

pub(crate) struct PgSource {
    meta: Rc<TableMeta>,
    table_name: Arc<str>,
    columns: Rc<HashMap<String, ColumnType>>,
    primary_key: Rc<Vec<String>>,
    primary_index_sort: SortOrder,
    connections: Rc<RefCell<Vec<Shared<PgConnection>>>>,
    overlay: SharedOverlay,
    /// Changes already pushed during the current advance, layered over PREV
    /// on every fetch; cleared at each advance start and when PREV moves.
    applied_changes: Rc<RefCell<Vec<SourceChange>>>,
    push_epoch: usize,
}

impl PgSource {
    pub(crate) fn new(meta: Rc<TableMeta>) -> Self {
        let primary_index_sort: SortOrder =
            Arc::new(meta.primary_key.iter().map(|k| [k.clone(), "asc".to_string()]).collect());
        PgSource {
            table_name: Arc::from(meta.name.as_str()),
            columns: Rc::new(meta.column_types()),
            primary_key: Rc::new(meta.primary_key.clone()),
            meta,
            primary_index_sort,
            connections: Rc::new(RefCell::new(Vec::new())),
            overlay: Rc::new(RefCell::new(None)),
            applied_changes: Rc::new(RefCell::new(Vec::new())),
            push_epoch: 0,
        }
    }

    fn push_body(&mut self, change: SourceChange) {
        self.push_epoch += 1;
        let epoch = self.push_epoch;
        *self.overlay.borrow_mut() = Some((epoch, change.clone()));
        let _overlay_guard = OverlayGuard(self.overlay.clone());

        let active: Vec<Shared<PgConnection>> = self
            .connections
            .borrow()
            .iter()
            .filter(|c| c.borrow().output.is_some())
            .cloned()
            .collect();
        for conn in &active {
            let (output, predicate) = {
                let mut c = conn.borrow_mut();
                c.last_pushed_epoch = epoch;
                (c.output.clone(), c.filter_predicate.clone())
            };
            if let Some(output) = output {
                let pusher: &dyn InputBase = &NullInputBase;
                filter_push(
                    source_change_to_change(&change),
                    &mut |c| output.borrow_mut().push(c, pusher),
                    predicate.as_ref(),
                );
            }
        }
        self.applied_changes.borrow_mut().push(change);
    }
}

fn source_change_to_change(sc: &SourceChange) -> Change {
    match sc {
        SourceChange::Add { row } => make_add_change(Node::new(row.clone())),
        SourceChange::Remove { row } => make_remove_change(Node::new(row.clone())),
        SourceChange::Edit { row, old_row } => {
            make_edit_change(Node::new(row.clone()), Node::new(old_row.clone()))
        }
    }
}

impl Source for PgSource {
    fn table_name(&self) -> &str {
        &self.table_name
    }

    fn primary_key(&self) -> &[String] {
        &self.primary_key
    }

    fn has_active_connections(&self) -> bool {
        self.connections.borrow().iter().any(|c| c.borrow().output.is_some())
    }

    fn connection_count(&self) -> usize {
        self.connections.borrow().len()
    }

    fn truncate_connections(&mut self, count: usize) {
        self.connections.borrow_mut().truncate(count);
    }

    fn connect(
        &mut self,
        sort: Option<SortOrder>,
        filter_condition: Option<Condition>,
        filter_predicate: Option<Arc<dyn Fn(&Row) -> bool>>,
        split_edit_keys: Option<Vec<String>>,
        _debug: Option<SharedDebug>,
    ) -> Shared<dyn Input> {
        let internal_sort = sort.clone().unwrap_or_else(|| self.primary_index_sort.clone());
        let compare_rows = make_comparator(internal_sort.clone(), false);
        let order: Rc<Vec<(String, String)>> = Rc::new(
            sort.as_ref()
                .map(|s| s.iter().map(|p| (p[0].clone(), p[1].clone())).collect())
                .unwrap_or_default(),
        );
        let conn = Rc::new(RefCell::new(PgConnection {
            order,
            internal_sort,
            split_edit_keys,
            compare_rows: compare_rows.clone(),
            filter_predicate,
            last_pushed_epoch: 0,
            output: None,
        }));
        let schema = SourceSchema {
            table_name: self.table_name.clone(),
            columns: (*self.columns).clone(),
            primary_key: (*self.primary_key).clone(),
            relationships: HashMap::new(),
            relationship_order: Vec::new(),
            is_hidden: false,
            system: System::Client,
            compare_rows,
            sort,
        };
        let input: Shared<dyn Input> = Rc::new(RefCell::new(PgSourceInput {
            meta: self.meta.clone(),
            primary_key: self.primary_key.clone(),
            conn: conn.clone(),
            connections: self.connections.clone(),
            schema,
            filter_condition,
            overlay: self.overlay.clone(),
            applied_changes: self.applied_changes.clone(),
        }));
        self.connections.borrow_mut().push(conn);
        input
    }

    fn push(&mut self, change: SourceChange) -> Vec<Change> {
        // Split an edit that changes a connection's split key into
        // Remove + Add (TableSource::push / genPushAndWriteWithSplitEdit).
        if let SourceChange::Edit { ref row, ref old_row } = change {
            let should_split = self.connections.borrow().iter().any(|c| {
                c.borrow().split_edit_keys.as_ref().is_some_and(|keys| {
                    keys.iter().any(|k| {
                        old_row.get(k.as_str()).unwrap_or(&Value::Null)
                            != row.get(k.as_str()).unwrap_or(&Value::Null)
                    })
                })
            });
            if should_split {
                let (old_row, new_row) = (old_row.clone(), row.clone());
                self.push_body(SourceChange::Remove { row: old_row });
                self.push_body(SourceChange::Add { row: new_row });
                return Vec::new();
            }
        }
        self.push_body(change);
        Vec::new()
    }

    fn gen_push(&mut self, change: SourceChange) -> Vec<Change> {
        Source::push(self, change)
    }

    fn get_row(&self, pk: &[(String, Value)]) -> Option<Row> {
        if pk.is_empty() {
            return None;
        }
        let preds = pk
            .iter()
            .map(|(k, v)| {
                let col = self.meta.column(k);
                format!("{} = {}", quote_ident(k), sql_literal(v, col))
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        let base = build_select(&self.meta, &FetchRequest::default(), None, &[], false)
            .unwrap_or_else(|e| raise(e));
        match run_query(&self.meta, &format!("{base} WHERE {preds}")) {
            Ok(rows) => rows.into_iter().next(),
            Err(e) => raise(e),
        }
    }

    fn clear_advance_state(&mut self) {
        self.applied_changes.borrow_mut().clear();
    }

    fn column_types(&self) -> HashMap<String, ColumnType> {
        (*self.columns).clone()
    }
}

struct PgSourceInput {
    meta: Rc<TableMeta>,
    primary_key: Rc<Vec<String>>,
    conn: Shared<PgConnection>,
    connections: Rc<RefCell<Vec<Shared<PgConnection>>>>,
    schema: SourceSchema,
    filter_condition: Option<Condition>,
    overlay: SharedOverlay,
    applied_changes: Rc<RefCell<Vec<SourceChange>>>,
}

impl InputBase for PgSourceInput {
    fn get_schema(&self) -> SourceSchema {
        self.schema.clone()
    }

    fn destroy(&mut self) {
        self.conn.borrow_mut().output = None;
        self.connections.borrow_mut().retain(|c| !Rc::ptr_eq(c, &self.conn));
    }
}

impl Input for PgSourceInput {
    fn set_output(&self, output: OutputHandle) {
        self.conn.borrow_mut().output = Some(output);
    }

    fn fetch(&self, req: &FetchRequest) -> NodeStream {
        let conn = self.conn.borrow();
        let order = &conn.order;
        let sql = build_select(&self.meta, req, self.filter_condition.as_ref(), order, req.reverse)
            .unwrap_or_else(|e| raise(e));

        let overlay_change = match *self.overlay.borrow() {
            Some((epoch, ref change)) if conn.last_pushed_epoch >= epoch => Some(change.clone()),
            _ => None,
        };
        let mut overlay_changes =
            applied_changes_for_request(&self.applied_changes.borrow(), req, order, &self.schema.columns);
        let historical_change_count = overlay_changes.len();
        if let Some(change) = overlay_change {
            overlay_changes.push(change);
        }

        let rows = run_query(&self.meta, &sql).unwrap_or_else(|e| raise(e));
        apply_source_overlays(
            Box::new(rows.into_iter()),
            overlay_changes,
            conn.compare_rows.clone(),
            conn.compare_rows.clone(),
            conn.filter_predicate.clone(),
            req,
            HistoricalOverlayContext {
                change_count: historical_change_count,
                primary_key: self.primary_key.clone(),
                sort: conn.internal_sort.clone(),
            },
            None,
        )
    }
}

struct NullInputBase;
impl InputBase for NullInputBase {
    fn get_schema(&self) -> SourceSchema {
        panic!("NullInputBase has no schema");
    }
    fn destroy(&mut self) {}
}

// ---------------------------------------------------------------------------
// Start-bound filtering of the historical overlay: verbatim port of
// table_source.rs `applied_changes_for_request` / `sql_start_matches`. It must
// agree with the start constraints sql_builder.rs generates.
// ---------------------------------------------------------------------------

fn applied_changes_for_request(
    changes: &[SourceChange],
    req: &FetchRequest,
    order: &[(String, String)],
    columns: &HashMap<String, ColumnType>,
) -> Vec<SourceChange> {
    let Some(start) = &req.start else {
        return changes.to_vec();
    };
    changes
        .iter()
        .filter_map(|change| match change {
            SourceChange::Add { row } | SourceChange::Remove { row } => {
                sql_start_matches(row, start, req.reverse, order, columns).then(|| change.clone())
            }
            SourceChange::Edit { row, old_row } => {
                let old_matches = sql_start_matches(old_row, start, req.reverse, order, columns);
                let new_matches = sql_start_matches(row, start, req.reverse, order, columns);
                match (old_matches, new_matches) {
                    (true, true) => Some(change.clone()),
                    (true, false) => Some(SourceChange::Remove { row: old_row.clone() }),
                    (false, true) => Some(SourceChange::Add { row: row.clone() }),
                    (false, false) => None,
                }
            }
        })
        .collect()
}

fn sql_start_matches(
    row: &Row,
    start: &Start,
    reverse: bool,
    order: &[(String, String)],
    columns: &HashMap<String, ColumnType>,
) -> bool {
    let is_optional = |field: &str| {
        matches!(
            columns.get(field),
            Some(ColumnType::Boolean { optional: true })
                | Some(ColumnType::Number { optional: true })
                | Some(ColumnType::String { optional: true })
                | Some(ColumnType::Json { optional: true })
        )
    };
    let range_matches = |field: &str, direction: &str| {
        let row_value = row.get(field).unwrap_or(&Value::Null);
        let start_value = start.row.get(field).unwrap_or(&Value::Null);
        let greater = if direction == "asc" { !reverse } else { reverse };
        let optional = is_optional(field);
        if greater && start_value.is_null() {
            return true;
        }
        if !greater && row_value.is_null() && (optional || start_value.is_null()) {
            return true;
        }
        if row_value.is_null() || start_value.is_null() {
            return false;
        }
        let ordering = compare_values(row_value, start_value);
        if greater {
            ordering == CmpOrdering::Greater
        } else {
            ordering == CmpOrdering::Less
        }
    };
    let equality_matches = |field: &str| {
        let row_value = row.get(field).unwrap_or(&Value::Null);
        let start_value = start.row.get(field).unwrap_or(&Value::Null);
        if row_value.is_null() || start_value.is_null() {
            return row_value.is_null() && start_value.is_null();
        }
        compare_values(row_value, start_value) == CmpOrdering::Equal
    };
    for (index, (field, direction)) in order.iter().enumerate() {
        if order[..index].iter().all(|(prefix, _)| equality_matches(prefix))
            && range_matches(field, direction)
        {
            return true;
        }
    }
    start.basis == Basis::At && order.iter().all(|(field, _)| equality_matches(field))
}
