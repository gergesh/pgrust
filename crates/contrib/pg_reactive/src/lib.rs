//! `contrib/pg_reactive` — live queries: clients subscribe to a query and
//! receive its result followed by incremental row changes as other
//! transactions commit, maintained inside the server by an embedded Zero IVM
//! engine (`zql_ivm`). Design: docs/design/reactive.md §2 ("Engine host").
//!
//! Layout:
//! - `lib.rs`: the SQL functions and preload registration;
//! - `registry.rs`: cross-thread subscription state (backends ↔ engine);
//! - `worker.rs`: the engine background worker's loop;
//! - `host.rs`: the engine thread's state and the tick/restart algorithm;
//! - `pg_source.rs`, `sql_builder.rs`: the engine `Source` over heap tables;
//! - `materialize.rs`: captured TIDs → engine source changes;
//! - `catalog.rs`, `values.rs`: table metadata and value mapping;
//! - `sql_frontend.rs`: SQL subset → ZQL AST (`subscribe_sql`).
//!
//! Requires `shared_preload_libraries = 'pg_reactive'` (or pgrust's
//! `preload_contrib`): the engine worker is registered at preload.

mod catalog;
mod host;
mod materialize;
mod pg_source;
mod registry;
mod sql_builder;
mod sql_frontend;
mod values;
mod worker;

use datum::Datum;
use types_core::ProcNumber;
use types_error::{
    PgError, PgResult, ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE, ERRCODE_QUERY_CANCELED,
    ERRCODE_UNDEFINED_OBJECT,
};
use types_fmgr::{FmgrInfo, FunctionCallInfoBaseData as Fcinfo, PGFunction};
use types_storage::waiteventset::{WL_EXIT_ON_PM_DEATH, WL_LATCH_SET, WL_TIMEOUT};

use crate::registry::{SubStatus, TakeResult};

const LIBRARY: &str = "pg_reactive";

/// How long `subscribe` waits for the engine to hydrate the query.
const SUBSCRIBE_TIMEOUT_MS: i64 = 60_000;

const PG_WAIT_EXTENSION: u32 = 0x0700_0000;

pgsync::process_global! {
    /// `reactive.database`, read once at preload (postmaster thread).
    static DATABASE: pgsync::Mutex<Option<String>> = pgsync::Mutex::new(None);
}

pub(crate) fn set_database(name: &str) {
    *pgsync::lock(&DATABASE) = Some(name.to_string());
}

pub(crate) fn database() -> String {
    pgsync::lock(&DATABASE).clone().unwrap_or_else(|| "postgres".to_string())
}

fn err(msg: impl Into<String>) -> Box<PgError> {
    Box::new(PgError::error(msg.into()))
}

fn arg_text(fcinfo: &Fcinfo, i: usize) -> PgResult<String> {
    // SAFETY: strict text argument.
    let v = unsafe { fcinfo.arg_varlena_packed(i)? };
    Ok(String::from_utf8_lossy(v.data()).into_owned())
}

fn text_datum(fcinfo: &Fcinfo, s: &str) -> PgResult<Datum> {
    Ok(types_fmgr::varlena_result(varlena::cstring_to_text(fcinfo.result_mcx(), s.as_bytes())?))
}

fn my_procno() -> PgResult<ProcNumber> {
    lmgr_proc::MyProc().ok_or_else(|| err("pg_reactive: this session has no PGPROC"))
}

fn drop_subscriptions_at_exit(_code: i32, arg: Datum) -> PgResult<()> {
    registry::drop_owner(arg.as_i32());
    Ok(())
}

/// Subscriptions die with their session: the first subscribe of a backend
/// registers the exit callback (the registry remembers which procs did, so
/// no thread-local is needed; `drop_owner` forgets the proc again).
fn ensure_exit_hook(owner: ProcNumber) -> PgResult<()> {
    if registry::mark_exit_hooked(owner) {
        ipc::before_shmem_exit(drop_subscriptions_at_exit, Datum::from_i32(owner))?;
    }
    Ok(())
}

/// Sleep on this session's latch for up to `ms`, interruptibly.
fn wait_latch(ms: i64) -> PgResult<()> {
    let rc = latch::WaitLatch(
        init_small::globals::MyLatch(),
        WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
        ms.max(1),
        PG_WAIT_EXTENSION,
    )?;
    if rc & WL_LATCH_SET != 0 {
        if let Some(l) = init_small::globals::MyLatch() {
            latch::ResetLatch(l);
        }
    }
    postgres_seams::check_for_interrupts::call()
}

/// Subscribe to a ZQL AST (JSON text); waits until the engine has hydrated
/// it, so errors in the query surface here.
pub(crate) fn subscribe_ast_json(ast_json: String) -> PgResult<i64> {
    // The engine hydrates a newly watched table only once every transaction
    // that was writing when the watch started has ended (host.rs
    // `TableState::unsettled`); waiting for our own would never finish.
    if types_core::xact::TransactionIdIsValid(xact::GetTopTransactionIdIfAny()) {
        return Err(Box::new(
            PgError::error("pg_reactive: cannot subscribe in a transaction that has written data")
                .with_hint("Subscribe before writing, or outside the transaction block.")
                .with_sqlstate(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
        ));
    }
    let owner = my_procno()?;
    ensure_exit_hook(owner)?;
    let Some(id) = registry::post_subscribe(
        owner,
        init_small::globals::MyProcPid(),
        miscinit::GetUserId(),
        ast_json,
    ) else {
        return Err(Box::new(
            PgError::error("pg_reactive: the engine is not running")
                .with_hint("Add pg_reactive to shared_preload_libraries and restart the server.")
                .with_sqlstate(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
        ));
    };
    let deadline = pg_clock::mono_ms() + SUBSCRIBE_TIMEOUT_MS;
    loop {
        match registry::status(id) {
            Some(SubStatus::Active) => return Ok(id),
            Some(SubStatus::Failed(msg)) => {
                registry::unsubscribe(owner, id);
                return Err(err(format!("pg_reactive: subscribe failed: {msg}")));
            }
            None => return Err(err("pg_reactive: the engine exited during subscribe")),
            Some(SubStatus::Pending) => {}
        }
        let left = deadline - pg_clock::mono_ms();
        if left <= 0 {
            registry::unsubscribe(owner, id);
            return Err(Box::new(
                PgError::error("pg_reactive: timed out waiting for the engine to hydrate the query")
                    .with_sqlstate(ERRCODE_QUERY_CANCELED),
            ));
        }
        if let Err(e) = wait_latch(left) {
            registry::unsubscribe(owner, id);
            return Err(e);
        }
    }
}

/// `reactive._subscribe(query text) returns bigint`.
fn fc_subscribe(_flinfo: Option<&mut FmgrInfo>, fcinfo: &mut Fcinfo) -> PgResult<Datum> {
    let json = arg_text(fcinfo, 0)?;
    Ok(Datum::from_i64(subscribe_ast_json(json)?))
}

/// `reactive.subscribe_sql(query text) returns bigint`.
fn fc_subscribe_sql(_flinfo: Option<&mut FmgrInfo>, fcinfo: &mut Fcinfo) -> PgResult<Datum> {
    let sql = arg_text(fcinfo, 0)?;
    let ast = sql_frontend::sql_to_ast(&sql)?;
    Ok(Datum::from_i64(subscribe_ast_json(ast.to_string())?))
}

/// `reactive._poll(sub_id bigint, timeout_ms int)
///  returns setof (sub_id, version, op, tbl, row_key text, row text)`.
fn fc_poll(flinfo: Option<&mut FmgrInfo>, fcinfo: &mut Fcinfo) -> PgResult<Datum> {
    let flinfo = flinfo.unwrap_or_else(|| panic!("reactive_poll: resolved FmgrInfo required"));
    let id = (!fcinfo.argisnull(0)).then(|| fcinfo.arg_i64(0));
    let timeout_ms = if fcinfo.argisnull(1) { 0 } else { fcinfo.arg_i32(1).max(0) as i64 };
    let owner = my_procno()?;
    let deadline = pg_clock::mono_ms() + timeout_ms;

    let deltas = loop {
        match registry::take_deltas(owner, id) {
            TakeResult::NoSuchSubscription => {
                return Err(Box::new(
                    PgError::error(format!(
                        "pg_reactive: subscription {} does not exist in this session",
                        id.unwrap_or_default()
                    ))
                    .with_sqlstate(ERRCODE_UNDEFINED_OBJECT),
                ));
            }
            TakeResult::Failed(msg) => return Err(err(format!("pg_reactive: {msg}"))),
            TakeResult::Deltas(d) => {
                let left = deadline - pg_clock::mono_ms();
                if !d.is_empty() || left <= 0 {
                    break d;
                }
                wait_latch(left)?;
            }
        }
    };

    // SAFETY: the executor arms es_query_cxt before the call; it outlives it.
    let mcx = unsafe { fcinfo.result_mcx_detached() };
    let mut srf = funcapi::InitMaterializedSRF(mcx, flinfo, fcinfo, 0)?;
    for (sub_id, d) in deltas {
        let row = match &d.row {
            Some(r) => (text_datum(fcinfo, r)?, false),
            None => (Datum::null(), true),
        };
        let values = [
            Datum::from_i64(sub_id),
            Datum::from_i64(d.version),
            text_datum(fcinfo, d.op.as_str())?,
            text_datum(fcinfo, &d.table)?,
            text_datum(fcinfo, &d.row_key)?,
            row.0,
        ];
        srf.putvalues(&values, &[false, false, false, false, false, row.1])?;
    }
    Ok(srf.finish(fcinfo))
}

/// `reactive.unsubscribe(sub_id bigint) returns void`.
fn fc_unsubscribe(_flinfo: Option<&mut FmgrInfo>, fcinfo: &mut Fcinfo) -> PgResult<Datum> {
    let id = fcinfo.arg_i64(0);
    if !registry::unsubscribe(my_procno()?, id) {
        return Err(Box::new(
            PgError::error(format!("pg_reactive: subscription {id} does not exist in this session"))
                .with_sqlstate(ERRCODE_UNDEFINED_OBJECT),
        ));
    }
    Ok(Datum::null())
}

/// `reactive.subscriptions() returns setof
///  (sub_id bigint, owner_pid int, tables text, status text, pending bigint)`:
/// every live subscription of the cluster (all sessions).
fn fc_subscriptions(flinfo: Option<&mut FmgrInfo>, fcinfo: &mut Fcinfo) -> PgResult<Datum> {
    let flinfo = flinfo.unwrap_or_else(|| panic!("reactive_subscriptions: resolved FmgrInfo required"));
    // SAFETY: the executor arms es_query_cxt before the call; it outlives it.
    let mcx = unsafe { fcinfo.result_mcx_detached() };
    let mut srf = funcapi::InitMaterializedSRF(mcx, flinfo, fcinfo, 0)?;
    for s in registry::list() {
        let values = [
            Datum::from_i64(s.id),
            Datum::from_i32(s.owner_pid),
            text_datum(fcinfo, &s.tables.join(","))?,
            text_datum(fcinfo, s.status)?,
            Datum::from_i64(s.pending),
        ];
        srf.putvalues(&values, &[false; 5])?;
    }
    Ok(srf.finish(fcinfo))
}

fn lookup(function: &str) -> Option<PGFunction> {
    Some(match function {
        "reactive_subscribe" => fc_subscribe as PGFunction,
        "reactive_subscribe_sql" => fc_subscribe_sql,
        "reactive_poll" => fc_poll,
        "reactive_unsubscribe" => fc_unsubscribe,
        "reactive_subscriptions" => fc_subscriptions,
        _ => return None,
    })
}

/// `_PG_init`: at preload, define `reactive.database` and register the
/// engine worker. Loaded later (CREATE EXTENSION alone), it does nothing and
/// the SQL functions report that the engine is not running.
fn pg_init() -> PgResult<()> {
    if !miscinit::process_shared_preload_libraries_in_progress() {
        return Ok(());
    }
    guc::DefineCustomStringVariable(
        "reactive.database",
        Some("Database the pg_reactive engine connects to."),
        None,
        Some("postgres"),
        // Read once, here; pgrust refuses custom PGC_POSTMASTER variables.
        types_guc::GucContext::PGC_SIGHUP,
        0,
    )?;
    guc::MarkGUCPrefixReserved("reactive");
    let database = guc::GetConfigOption("reactive.database", true, false)?
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "postgres".to_string());
    worker::register(&database)
}

pub fn init_seams() {
    dfmgr::register_builtin_library(dfmgr::BuiltinLibraryEntry {
        name: LIBRARY,
        lookup,
        pg_init: Some(pg_init),
    });
}
