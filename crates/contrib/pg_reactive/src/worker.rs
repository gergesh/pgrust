//! The engine thread: a database-connected background worker (the janitor
//! template) running the host's tick loop. Registered from `pg_init` when
//! pg_reactive is preloaded; one per cluster, connected to
//! `reactive.database`.

use init_small::globals as g;
use types_error::{PgResult, ERRCODE_ADMIN_SHUTDOWN, LOG, WARNING};
use types_storage::latch::LatchHandle;
use types_storage::waiteventset::{WL_EXIT_ON_PM_DEATH, WL_LATCH_SET, WL_TIMEOUT};

use crate::host::Host;
use crate::registry;

/// Idle wakeup cadence: lock-waiter checks and the periodic restart run at
/// least this often.
const TICK_MS: i64 = 1000;

/// pg_stat_activity wait class of an extension worker (the janitor/worker_spi
/// precedent).
const PG_WAIT_EXTENSION: u32 = 0x0700_0000;

/// Restart delay after the worker exits with an error.
const RESTART_SECS: i32 = 5;

pub(crate) fn register(database: &str) -> PgResult<()> {
    crate::set_database(database);
    let bgw = bgworker::BackgroundWorker {
        bgw_name: "pg_reactive engine".to_string(),
        bgw_type: "pg_reactive engine".to_string(),
        bgw_flags: bgworker::BGWORKER_SHMEM_ACCESS | bgworker::BGWORKER_BACKEND_DATABASE_CONNECTION,
        bgw_start_time: bgworker::BgWorkerStartTime::RecoveryFinished,
        bgw_restart_time: RESTART_SECS,
        bgw_main: engine_main,
        bgw_main_arg: 0,
        bgw_extra: [0; bgworker::BGW_EXTRALEN],
        bgw_notify_pid: 0,
    };
    bgworker::RegisterBackgroundWorker(&bgw)
}

fn engine_main(_arg: u64) -> PgResult<()> {
    bgworker::BackgroundWorkerUnblockSignals();
    let database = crate::database();
    bgworker::BackgroundWorkerInitializeConnection(Some(&database), None, 0)?;

    let procno = lmgr_proc::MyProc().expect("a connected background worker has a PGPROC");
    reactive_capture::set_engine_latch(LatchHandle::proc(procno));
    registry::set_engine_proc(Some(procno));

    let mut host = Host::new();
    struct Exit<'a>(&'a mut Host);
    impl Drop for Exit<'_> {
        fn drop(&mut self) {
            self.0.shutdown();
            registry::engine_exited("the pg_reactive engine exited; resubscribe");
        }
    }
    let exit = Exit(&mut host);
    let _ = elog::elog(LOG, format!("pg_reactive engine started (database \"{database}\")"));

    let r = run(exit.0);
    if let Err(e) = &r {
        if e.sqlstate() != ERRCODE_ADMIN_SHUTDOWN {
            let _ = elog::elog(WARNING, format!("pg_reactive engine exiting: {}", e.message()));
        }
    }
    r
}

fn run(host: &mut Host) -> PgResult<()> {
    loop {
        let timeout = host.next_wait_ms(TICK_MS);
        let rc = latch::WaitLatch(
            g::MyLatch(),
            WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
            timeout,
            PG_WAIT_EXTENSION,
        )?;
        if rc & WL_LATCH_SET != 0 {
            if let Some(l) = g::MyLatch() {
                latch::ResetLatch(l);
            }
        }
        postgres_seams::check_for_interrupts::call()?;
        if let Err(e) = host.tick() {
            host.contain(e)?;
        }
    }
}
