// Temporary probe injected by harness/run.sh as
// pgdog/src/backend/pool/prove_it_m4_idle_probe.rs (removed on exit).
//
// "INVARIANT VIOLATED:" marks an assertion about prm-a1.
// "CONTROL FAILED:" / "SETUP FAILED:" mark everything else (infra_error).

use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use pgdog_config::Role;
use pgdog_config::pooling::ConnectionRecovery;
use tokio::time::sleep;

use crate::backend::Server;
use crate::backend::server::test::test_server;
use crate::net::{Protocol, Query};

use super::{Address, Config, Guard, Pool, PoolConfig, Request};

const CYCLES: usize = 20;
/// Longer than the pool's 333 ms maintenance tick, so a pool that wants a
/// warm connection has had the chance to open one.
const SETTLE: Duration = Duration::from_millis(450);
const WALSENDERS: &str =
    "SELECT count(*)::int4 FROM pg_stat_activity WHERE backend_type = 'walsender'";

// ---- seeded inputs ---------------------------------------------------------

struct Rng(u64);

impl Rng {
    fn new(stream: u64) -> Self {
        let seed: u64 = std::env::var("PROVE_IT_TRIAL_SEED")
            .expect("SETUP FAILED: PROVE_IT_TRIAL_SEED is not set")
            .parse()
            .expect("SETUP FAILED: PROVE_IT_TRIAL_SEED is not a u64");
        println!("M4_SEED seed={seed}");
        Self(seed ^ stream.wrapping_mul(0x9E37_79B9_7F4A_7C15))
    }

    /// splitmix64
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn range(&mut self, low: u64, high: u64) -> u64 {
        low + self.next() % (high - low + 1)
    }
}

// ---- log capture -----------------------------------------------------------

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Log {
    /// Capture INFO logs of this thread. The tests run on current-thread
    /// runtimes, so this includes the pool's background tasks.
    fn capture(&self) -> tracing::subscriber::DefaultGuard {
        let log = self.clone();
        tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_max_level(tracing::Level::INFO)
                .with_writer(move || log.clone())
                .finish(),
        )
    }

    fn lines(&self, needle: &str) -> Vec<String> {
        String::from_utf8_lossy(&self.0.lock().unwrap())
            .lines()
            .filter(|line| line.contains(needle))
            .map(str::to_string)
            .collect()
    }

    fn opened(&self) -> Vec<String> {
        self.lines("new server connection")
    }

    fn closed(&self) -> Vec<String> {
        self.lines("closing server connection")
    }
}

// ---- helpers ---------------------------------------------------------------

fn config(min: usize, replication_mode: bool) -> Config {
    Config {
        min,
        max: min + 1,
        replication_mode,
        connection_recovery: ConnectionRecovery::Recover,
        checkout_timeout: Duration::from_secs(5),
        // Short, so a health check loop that wrongly runs is seen.
        idle_healthcheck_delay: Duration::from_millis(10),
        idle_healthcheck_interval: Duration::from_millis(100),
        // The LSN monitor checks out connections like a client does. It has
        // its own test, so that the others can count connections exactly.
        lsn_check_delay: pgdog_config::MAX_DURATION,
        ..Config::default()
    }
}

fn new_pool(config: Config) -> Pool {
    Pool::new(&PoolConfig {
        address: Address::new_test(),
        config,
    })
}

async fn count(observer: &mut Server, sql: &str) -> i32 {
    let rows: Vec<i32> = observer
        .fetch_all(sql)
        .await
        .expect("SETUP FAILED: pg_stat_activity query");
    rows[0]
}

fn assert_min(pool: &Pool, at: &str) {
    let min = pool.lock().min();
    assert_eq!(
        min, 0,
        "INVARIANT VIOLATED: PoolInner::min() == {min} in replication mode ({at})"
    );
}

fn assert_no_idle(pool: &Pool, at: &str) {
    let state = pool.state();
    assert_eq!(
        state.idle, 0,
        "INVARIANT VIOLATED: idle replication connections == {} ({at})",
        state.idle
    );
}

async fn checkout(pool: &Pool) -> Guard {
    let guard = pool
        .get(&Request::default())
        .await
        .expect("SETUP FAILED: checkout");
    assert!(
        guard.replication_mode(),
        "INVARIANT VIOLATED: replication pool handed out a connection not in replication mode"
    );
    guard
}

/// Open a WAL stream and return with CopyBoth active.
async fn open_stream(guard: &mut Guard, slot: &str) {
    guard
        .execute_checked(format!(
            "CREATE_REPLICATION_SLOT {slot} TEMPORARY LOGICAL pgoutput"
        ))
        .await
        .expect("SETUP FAILED: create slot");
    guard
        .send(
            &vec![
                Query::new(format!(
                    "START_REPLICATION SLOT {slot} LOGICAL 0/0 (proto_version '1', publication_names '{slot}')"
                ))
                .into(),
            ]
            .into(),
        )
        .await
        .expect("SETUP FAILED: send START_REPLICATION");
    let code = guard
        .read()
        .await
        .expect("SETUP FAILED: read START_REPLICATION response")
        .code();
    assert_eq!(code, 'W', "SETUP FAILED: no CopyBoth response");
    assert!(guard.needs_drain(), "SETUP FAILED: stream needs no drain");
}

/// Drop the guard. A recovery task can't run before the next statement on a
/// current-thread runtime, so a connection that is still checked out here
/// was handed to recovery.
fn abandon(pool: &Pool, guard: Guard, at: &str) {
    drop(guard);
    let checked_out = pool.state().checked_out;
    assert_eq!(
        checked_out, 0,
        "INVARIANT VIOLATED: recovery started on an abandoned WAL connection, checked_out == {checked_out} right after drop ({at})"
    );
}

async fn wait_backend_gone(observer: &mut Server, pid: i32, at: &str) {
    let sql = format!("SELECT count(*)::int4 FROM pg_stat_activity WHERE pid = {pid}");
    let deadline = Instant::now() + Duration::from_secs(5);
    while count(observer, &sql).await != 0 {
        assert!(
            Instant::now() < deadline,
            "INVARIANT VIOLATED: abandoned walsender still in pg_stat_activity after 5s ({at})"
        );
        sleep(Duration::from_millis(10)).await;
    }
}

async fn assert_no_walsenders(observer: &mut Server, at: &str) {
    let n = count(observer, WALSENDERS).await;
    assert_eq!(
        n, 0,
        "INVARIANT VIOLATED: idle_walsenders == {n} in pg_stat_activity ({at})"
    );
}

/// Every connection was opened for a waiting client and closed on check-in
/// because of replication mode.
fn assert_log(log: &Log, checkouts: usize, at: &str) {
    let opened = log.opened();
    assert_eq!(
        opened.len(),
        checkouts,
        "INVARIANT VIOLATED: {} replication connections opened for {checkouts} checkouts ({at}): {:?}",
        opened.len(),
        opened.last()
    );
    let closed = log.closed();
    let by_mode = closed
        .iter()
        .filter(|line| line.contains("reason=in replication mode"))
        .count();
    assert!(
        closed.len() == checkouts && by_mode == checkouts,
        "INVARIANT VIOLATED: {} connections closed, {by_mode} with DisconnectReason::ReplicationMode, expected {checkouts} ({at}): {closed:?}",
        closed.len()
    );
}

async fn setup_observer() -> Server {
    let mut observer = test_server().await;
    let n = count(&mut observer, WALSENDERS).await;
    assert_eq!(n, 0, "SETUP FAILED: {n} walsenders before the test");
    observer
}

// ---- tests -----------------------------------------------------------------

/// min() == 0 for every configured minimum and role, and the same
/// configuration without replication mode has a minimum (control).
#[test]
fn prove_it_m4_min_is_zero() {
    let mut checks = 0;
    for min in 1..=5 {
        for role in [Role::Primary, Role::Replica, Role::Auto] {
            for replication_mode in [true, false] {
                let mut config = config(min, replication_mode);
                config.max = 20;
                config.min_primary = Some(min + 1);
                config.min_replica = Some(min + 2);
                let pool = new_pool(config);
                pool.lock().set_role(role);
                if replication_mode {
                    assert_min(&pool, &format!("configured min={min}, role={role:?}"));
                    checks += 1;
                } else {
                    assert!(
                        pool.lock().min() > min,
                        "CONTROL FAILED: ordinary pool lost its minimum"
                    );
                }
            }
        }
    }
    println!("M4_MIN checks={checks}");
}

/// The replication-mode close comes before idle reuse in maybe_check_in.
#[tokio::test]
async fn prove_it_m4_branch_order() {
    // Control: an ordinary connection in the same state is reused.
    let log = Log::default();
    let capture = log.capture();
    let pool = new_pool(config(0, false));
    pool.launch();
    let guard = pool
        .get(&Request::default())
        .await
        .expect("SETUP FAILED: checkout");
    assert!(guard.can_check_in(), "SETUP FAILED: connection isn't idle");
    drop(guard);
    assert_eq!(
        pool.state().idle,
        1,
        "CONTROL FAILED: ordinary connection wasn't returned to idle"
    );
    pool.shutdown();
    drop(capture);

    // can_check_in() is true: idle reuse would accept this connection.
    let log = Log::default();
    let _capture = log.capture();
    let pool = new_pool(config(0, true));
    pool.launch();
    let guard = checkout(&pool).await;
    assert!(guard.can_check_in(), "SETUP FAILED: connection isn't idle");
    drop(guard);
    assert_no_idle(&pool, "reusable connection, branch order");
    assert_log(&log, 1, "reusable connection, branch order");

    // can_check_in() is false: the reuse check would call it out of sync.
    let mut guard = checkout(&pool).await;
    open_stream(&mut guard, "m4_branch_order").await;
    assert!(!guard.can_check_in(), "SETUP FAILED: stream looks idle");
    abandon(&pool, guard, "branch order");
    assert_no_idle(&pool, "WAL stream, branch order");
    assert_log(&log, 2, "WAL stream, branch order");
    let out_of_sync = pool.state().out_of_sync;
    assert_eq!(
        out_of_sync, 0,
        "INVARIANT VIOLATED: can_check_in branch ran first, out_of_sync == {out_of_sync}"
    );
    pool.shutdown();
    println!("M4_BRANCH reusable=closed stream=closed reason=ReplicationMode control_idle=1");
}

/// 20 open/abandon cycles on one pool with a configured minimum.
#[tokio::test]
async fn prove_it_m4_cycles() {
    let mut rng = Rng::new(1);
    let min = rng.range(1, 4) as usize;
    let mut observer = setup_observer().await;

    let log = Log::default();
    let _capture = log.capture();
    let pool = new_pool(config(min, true));
    pool.launch();
    println!("M4_CYCLES_CONFIG configured_min={min}");

    for cycle in 1..=CYCLES {
        let at = format!("cycle {cycle}");
        assert_min(&pool, &at);

        // Checked out and dropped without a stream: reusable if allowed.
        drop(checkout(&pool).await);
        assert_no_idle(&pool, &format!("{at}, no stream"));
        assert_min(&pool, &at);

        let mut guard = checkout(&pool).await;
        let pid = guard.id().pid;
        open_stream(&mut guard, &format!("m4_cycle_{cycle}")).await;
        assert_min(&pool, &at);

        // Control: pg_stat_activity does show this connection as walsender.
        let seen = count(
            &mut observer,
            &format!("{WALSENDERS} AND pid = {pid} AND application_name = 'PgDog'"),
        )
        .await;
        assert_eq!(seen, 1, "CONTROL FAILED: active walsender isn't visible");

        let delay = rng.range(0, 30);
        sleep(Duration::from_millis(delay)).await;

        abandon(&pool, guard, &at);
        assert_no_idle(&pool, &format!("{at}, right after abandon"));
        sleep(SETTLE).await;
        assert_no_idle(&pool, &format!("{at}, after maintenance"));
        let idle = pool.state().idle;
        let total = pool.state().total;
        assert_eq!(
            total, 0,
            "INVARIANT VIOLATED: replication pool holds {total} connections with no client ({at})"
        );
        assert_min(&pool, &at);
        wait_backend_gone(&mut observer, pid, &at).await;
        assert_log(&log, cycle * 2, &at);
        println!("M4_CYCLE n={cycle} delay_ms={delay} idle={idle} total={total} min=0");
    }

    sleep(SETTLE).await;
    assert_no_walsenders(&mut observer, "after all cycles").await;
    assert_no_idle(&pool, "after all cycles");
    let state = pool.state();
    println!(
        "M4_CYCLES_DONE cycles={CYCLES} idle_walsenders=0 idle={} re_synced={} closed_replication_mode={}",
        state.idle,
        state.re_synced,
        log.closed().len()
    );
    pool.shutdown();
}

/// The LSN monitor, if configured, checks out replication connections with no
/// client involved. They must not stay in the pool either.
#[tokio::test]
async fn prove_it_m4_lsn_monitor() {
    let mut observer = setup_observer().await;
    let log = Log::default();
    let _capture = log.capture();
    let mut config = config(2, true);
    config.lsn_check_delay = Duration::from_millis(10);
    config.lsn_check_interval = Duration::from_millis(100);
    let pool = new_pool(config);
    pool.launch();

    let mut samples = 0;
    let deadline = Instant::now() + Duration::from_millis(1500);
    while Instant::now() < deadline {
        assert_no_idle(&pool, "LSN monitor running");
        assert_min(&pool, "LSN monitor running");
        samples += 1;
        sleep(Duration::from_millis(5)).await;
    }
    // Compare the log between two checks: shutting down during one would
    // close its connection for another reason.
    let deadline = Instant::now() + Duration::from_secs(2);
    while pool.state().total != 0 || log.opened().len() != log.closed().len() {
        assert!(
            Instant::now() < deadline,
            "INVARIANT VIOLATED: LSN monitor connections were not closed"
        );
        sleep(Duration::from_millis(1)).await;
    }
    let opened = log.opened().len();
    assert!(opened >= 3, "CONTROL FAILED: LSN monitor opened {opened} connections");
    assert_log(&log, opened, "LSN monitor");
    pool.shutdown();
    sleep(SETTLE).await;
    assert_no_walsenders(&mut observer, "after LSN monitor").await;
    println!("M4_LSN samples={samples} idle=0 opened_without_client={opened} closed_replication_mode={opened}");
}

/// Replay the prm-a1 inputs of the visible model cases against the pool.
/// PROVE_IT_M4_CASE limits the run to one case.
#[tokio::test]
async fn prove_it_m4_model_cases() {
    let dir = std::env::var("PROVE_IT_M4_CASES_DIR")
        .expect("SETUP FAILED: PROVE_IT_M4_CASES_DIR is not set");
    let only = std::env::var("PROVE_IT_M4_CASE").ok();
    let mut rng = Rng::new(2);
    let mut paths: Vec<_> = std::fs::read_dir(&dir)
        .expect("SETUP FAILED: read cases dir")
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
        .collect();
    paths.sort();

    let mut observer = setup_observer().await;
    let mut ran = 0;
    for path in paths {
        let case: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap())
                .expect("SETUP FAILED: case JSON");
        let id = case["case_id"]
            .as_str()
            .expect("SETUP FAILED: case_id")
            .to_string();
        if only.as_ref().is_some_and(|only| *only != id) {
            continue;
        }
        let min = case["inputs"]["configured_min_pool_size"]
            .as_u64()
            .expect("SETUP FAILED: configured_min_pool_size") as usize;
        assert!(
            case["inputs"]["abandoned_wal_stream"] == true,
            "SETUP FAILED: case {id} doesn't abandon a WAL stream"
        );

        let log = Log::default();
        let _capture = log.capture();
        let pool = new_pool(config(min, true));
        pool.launch();
        assert_min(&pool, &format!("case {id}"));

        // No client yet: nothing may be opened to fill the minimum.
        sleep(SETTLE).await;
        assert_no_walsenders(&mut observer, &format!("case {id}, before any client")).await;

        let mut guard = checkout(&pool).await;
        let pid = guard.id().pid;
        open_stream(&mut guard, &format!("m4_case_{ran}")).await;
        sleep(Duration::from_millis(rng.range(0, 30))).await;
        abandon(&pool, guard, &format!("case {id}"));
        sleep(SETTLE).await;
        assert_no_idle(&pool, &format!("case {id}"));
        wait_backend_gone(&mut observer, pid, &format!("case {id}")).await;
        assert_no_walsenders(&mut observer, &format!("case {id}, after abandon")).await;
        assert_log(&log, 1, &format!("case {id}"));
        pool.shutdown();
        ran += 1;
        println!("M4_CASE id={id} configured_min={min} idle_walsenders=0 recovery=none");
    }
    println!("M4_CASES ran={ran}");
}
