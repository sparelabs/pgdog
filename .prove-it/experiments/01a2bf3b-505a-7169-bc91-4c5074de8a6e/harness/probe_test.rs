// Temporary probe injected by harness/run.sh as
// pgdog/src/backend/pool/prove_it_m4_churn_probe.rs (removed on exit).
//
// "INVARIANT VIOLATED:" marks an assertion about the M4 / prm-a1 invariant.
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

/// Longer than the pool's 333 ms maintenance tick, so a pool that wants a
/// warm connection has had the chance to open one.
const SETTLE: Duration = Duration::from_millis(450);
const QUIESCENCE_SAMPLES: usize = 10;
const WALSENDERS_ALL: &str =
    "SELECT count(*)::int4 FROM pg_stat_activity WHERE backend_type = 'walsender'";
const WALSENDERS_PGDOG: &str =
    "SELECT count(*)::int4 FROM pg_stat_activity WHERE backend_type = 'walsender' AND application_name = 'PgDog'";

// ---- seeded inputs ---------------------------------------------------------

struct Rng {
    seed: u64,
    state: u64,
}

impl Rng {
    fn new(stream: u64) -> Self {
        let seed: u64 = std::env::var("PROVE_IT_TRIAL_SEED")
            .expect("SETUP FAILED: PROVE_IT_TRIAL_SEED is not set")
            .parse()
            .expect("SETUP FAILED: PROVE_IT_TRIAL_SEED is not a u64");
        println!("M4_SEED seed={seed}");
        Self {
            seed,
            state: seed ^ stream.wrapping_mul(0x9E37_79B9_7F4A_7C15),
        }
    }

    /// splitmix64
    fn next(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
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
        max: min + 2,
        replication_mode,
        connection_recovery: ConnectionRecovery::Recover,
        checkout_timeout: Duration::from_secs(5),
        // Short, so a health check loop that wrongly runs is seen.
        idle_healthcheck_delay: Duration::from_millis(10),
        idle_healthcheck_interval: Duration::from_millis(100),
        // The LSN monitor would open connections with no client. It is off so
        // that every opened connection is attributable to a client checkout.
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

fn idle_walsenders(pool: &Pool) -> usize {
    pool.lock()
        .idle_conns()
        .iter()
        .filter(|conn| conn.replication_mode())
        .count()
}

fn assert_min_is_zero(pool: &Pool, at: &str) {
    let min = pool.lock().min();
    assert_eq!(
        min, 0,
        "INVARIANT VIOLATED: PoolInner::min() == {min} in replication mode ({at})"
    );
}

fn assert_quiescent(pool: &Pool, at: &str) {
    let state = pool.state();
    let idle_list = pool.lock().idle_conns().len();
    let idle_w = idle_walsenders(pool);
    assert_eq!(
        state.checked_out, 0,
        "INVARIANT VIOLATED: checked_out == {} after check-in, recovery would still be running ({at})",
        state.checked_out
    );
    assert_eq!(
        state.idle, 0,
        "INVARIANT VIOLATED: idle replication connections == {} in the pool ({at})",
        state.idle
    );
    assert_eq!(
        idle_list, 0,
        "INVARIANT VIOLATED: idle list length == {idle_list} ({at})"
    );
    assert_eq!(
        idle_w, 0,
        "INVARIANT VIOLATED: idle_walsenders == {idle_w} ({at})"
    );
    assert_eq!(
        state.total, 0,
        "INVARIANT VIOLATED: replication pool holds {} connections with no client ({at})",
        state.total
    );
}

async fn assert_no_pg_walsenders(observer: &mut Server, at: &str) {
    let all = count(observer, WALSENDERS_ALL).await;
    let pg = count(observer, WALSENDERS_PGDOG).await;
    assert_eq!(
        pg, 0,
        "INVARIANT VIOLATED: pg_stat_activity has {pg} PgDog walsender rows ({at})"
    );
    assert_eq!(
        all, 0,
        "INVARIANT VIOLATED: pg_stat_activity has {all} walsender rows ({at})"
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
    let state = pool.state();
    assert_eq!(
        state.checked_out, 0,
        "INVARIANT VIOLATED: recovery started on an abandoned WAL connection, checked_out == {} right after drop ({at})",
        state.checked_out
    );
    let idle_list = pool.lock().idle_conns().len();
    assert_eq!(
        idle_list, 0,
        "INVARIANT VIOLATED: idle replication connections == {idle_list} (idle list length {idle_list}) right after check-in ({at})"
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

/// Every connection was opened for a waiting client and closed on check-in
/// because of replication mode.
fn assert_log(log: &Log, opens: usize, closes: usize, at: &str) {
    let opened = log.opened();
    assert_eq!(
        opened.len(),
        opens,
        "INVARIANT VIOLATED: {} replication connections opened, expected {opens} ({at})",
        opened.len()
    );
    let closed = log.closed();
    let by_mode = closed
        .iter()
        .filter(|line| line.contains("reason=in replication mode"))
        .count();
    assert!(
        closed.len() == closes && by_mode == closes,
        "INVARIANT VIOLATED: {} backend closes, {by_mode} with DisconnectReason::ReplicationMode, expected {closes} ({at}): {:?}",
        closed.len(),
        closed.last()
    );
}

async fn setup_observer() -> Server {
    let mut observer = test_server().await;
    let n = count(&mut observer, WALSENDERS_ALL).await;
    assert_eq!(n, 0, "SETUP FAILED: {n} walsenders before the test");
    observer
}

// ---- tests -----------------------------------------------------------------

/// Inner::min() == 0 for every configured minimum and role, and the exact
/// configured non-zero value when replication mode is off (control).
#[test]
fn prove_it_m4_min_is_zero() {
    let mut checks = 0;
    let mut controls = 0;
    for min in 1..=5 {
        for role in [Role::Primary, Role::Replica, Role::Auto] {
            for replication_mode in [true, false] {
                let mut config = config(min, replication_mode);
                config.max = 20;
                config.min_primary = Some(min + 1);
                config.min_replica = Some(min + 2);
                let pool = new_pool(config);
                pool.lock().set_role(role);
                let configured = pool.state().config.min;
                let got = pool.lock().min();
                if replication_mode {
                    assert_eq!(
                        got, 0,
                        "INVARIANT VIOLATED: PoolInner::min() == {got} in replication mode (configured min={configured}, role={role:?})"
                    );
                    assert_eq!(
                        configured, min,
                        "CONTROL FAILED: configured minimum changed to {configured}"
                    );
                    checks += 1;
                } else {
                    let expected = match role {
                        Role::Primary => min + 1,
                        Role::Replica | Role::Auto => min + 2,
                    };
                    assert_eq!(
                        got, expected,
                        "CONTROL FAILED: non-replication min() == {got}, expected {expected} (configured min={configured}, role={role:?})"
                    );
                    assert!(
                        got > 0,
                        "CONTROL FAILED: non-replication min() is zero"
                    );
                    controls += 1;
                }
            }
        }
    }
    println!("M4_MIN checks={checks} controls={controls}");
}

/// Replication-mode check-in closes through DisconnectReason::ReplicationMode
/// and closes the backend, whether or not the connection looks reusable, and
/// returns nothing to the idle list.
#[tokio::test]
async fn prove_it_m4_checkin_contract() {
    let mut observer = setup_observer().await;

    // Control: an ordinary connection in the same reusable state is reused.
    let control_log = Log::default();
    {
        let _capture = control_log.capture();
        let pool = new_pool(config(0, false));
        pool.launch();
        let guard = pool
            .get(&Request::default())
            .await
            .expect("SETUP FAILED: control checkout");
        assert!(guard.can_check_in(), "SETUP FAILED: control isn't idle");
        drop(guard);
        assert_eq!(
            pool.state().idle,
            1,
            "CONTROL FAILED: ordinary connection wasn't returned to idle"
        );
        pool.shutdown();
    }

    let log = Log::default();
    let _capture = log.capture();
    let pool = new_pool(config(0, true));
    pool.launch();

    // can_check_in() is true: idle reuse would accept this connection.
    let guard = checkout(&pool).await;
    assert!(guard.can_check_in(), "SETUP FAILED: connection isn't idle");
    drop(guard);
    assert_quiescent(&pool, "reusable replication check-in");
    assert_log(&log, 1, 1, "reusable replication check-in");
    let idle_returns = if pool.state().idle != 0 || idle_walsenders(&pool) != 0 {
        1
    } else {
        0
    };
    assert_eq!(
        idle_returns, 0,
        "INVARIANT VIOLATED: replication check-in returned to idle"
    );

    // can_check_in() is false: abandoned WAL stream with needs_drain.
    let mut guard = checkout(&pool).await;
    let pid = guard.id().pid;
    open_stream(&mut guard, &format!("m4_contract_{}", std::process::id())).await;
    assert!(!guard.can_check_in(), "SETUP FAILED: stream looks idle");
    abandon(&pool, guard, "contract WAL stream");
    assert_quiescent(&pool, "WAL stream right after abandon");
    sleep(SETTLE).await;
    assert_quiescent(&pool, "WAL stream after settle");
    wait_backend_gone(&mut observer, pid, "contract WAL stream").await;
    assert_no_pg_walsenders(&mut observer, "contract WAL stream").await;
    assert_log(&log, 2, 2, "contract WAL stream");
    let state = pool.state();
    assert_eq!(
        state.out_of_sync, 0,
        "INVARIANT VIOLATED: can_check_in branch ran first, out_of_sync == {}",
        state.out_of_sync
    );
    assert_eq!(
        state.re_synced, 0,
        "INVARIANT VIOLATED: abandoned replication stream was re-synced"
    );
    assert_eq!(
        state.force_close, 0,
        "INVARIANT VIOLATED: abandoned replication stream was force-closed via another branch"
    );
    pool.shutdown();
    println!(
        "M4_CONTRACT reusable=closed stream=closed reason=ReplicationMode idle_walsenders=0 checked_out=0 idle_list=0 idle_returns=0 closed_replication_mode=2 control_idle=1"
    );
}

/// 20-30 sequential abandoned CopyBoth streams on one replication-mode pool
/// with a configured non-zero minimum.
#[tokio::test]
async fn prove_it_m4_churn_cycles() {
    let mut rng = Rng::new(11);
    let cycles = rng.range(20, 30) as usize;
    let min = rng.range(1, 4) as usize;
    let seed = rng.seed;
    let mut observer = setup_observer().await;

    let log = Log::default();
    let _capture = log.capture();
    let pool = new_pool(config(min, true));
    pool.launch();
    println!("M4_CYCLES_CONFIG cycles={cycles} configured_min={min}");

    // No pre-opened or warm walsender before any client arrives.
    sleep(SETTLE).await;
    assert_quiescent(&pool, "before first client");
    assert_min_is_zero(&pool, "before first client");
    assert_no_pg_walsenders(&mut observer, "before first client").await;
    assert_eq!(
        pool.state().stats.counts.connect_count,
        0,
        "INVARIANT VIOLATED: pool opened a connection before any client"
    );

    for cycle in 1..=cycles {
        let at = format!("cycle {cycle}");
        assert_quiescent(&pool, &format!("{at}, pre-checkout"));
        assert_min_is_zero(&pool, &at);
        assert_no_pg_walsenders(&mut observer, &format!("{at}, pre-checkout")).await;

        let mut guard = checkout(&pool).await;
        let pid = guard.id().pid;
        let slot = format!("m4_c{cycle}_{}", std::process::id());
        open_stream(&mut guard, &slot).await;
        assert_min_is_zero(&pool, &format!("{at}, stream active"));

        // Positive control: pg_stat_activity does show this connection as a
        // PgDog walsender while the CopyBoth stream is open.
        let seen = count(
            &mut observer,
            &format!("{WALSENDERS_PGDOG} AND pid = {pid}"),
        )
        .await;
        assert_eq!(
            seen, 1,
            "CONTROL FAILED: active walsender isn't visible in pg_stat_activity"
        );

        let delay = rng.range(0, 30);
        sleep(Duration::from_millis(delay)).await;

        abandon(&pool, guard, &at);
        assert_quiescent(&pool, &format!("{at}, right after abandon"));

        sleep(SETTLE).await;
        assert_quiescent(&pool, &format!("{at}, after settle"));
        assert_min_is_zero(&pool, &format!("{at}, after settle"));
        wait_backend_gone(&mut observer, pid, &at).await;
        assert_no_pg_walsenders(&mut observer, &format!("{at}, after settle")).await;

        assert_log(&log, cycle, cycle, &at);
        let connect_count = pool.state().stats.counts.connect_count;
        assert_eq!(
            connect_count, cycle,
            "INVARIANT VIOLATED: connection-open counter == {connect_count}, expected {cycle} fresh walsenders"
        );
        let idle_w = idle_walsenders(&pool);
        let pg_w = count(&mut observer, WALSENDERS_PGDOG).await;
        let idle_list = pool.lock().idle_conns().len();
        let state = pool.state();
        println!(
            "M4_OBS cycle={cycle} seed={seed} delay_ms={delay} idle_walsenders={idle_w} pg_walsenders={pg_w} checked_out={} idle_list={idle_list} min=0 configured_min={min} connect_count={connect_count} opened={} closed_replication_mode={} idle_returns=0",
            state.checked_out,
            log.opened().len(),
            log.closed()
                .iter()
                .filter(|line| line.contains("reason=in replication mode"))
                .count()
        );
    }

    sleep(SETTLE).await;
    let mut samples = 0;
    for sample in 1..=QUIESCENCE_SAMPLES {
        assert_quiescent(&pool, &format!("quiescence sample {sample}"));
        assert_min_is_zero(&pool, "quiescence");
        assert_no_pg_walsenders(&mut observer, &format!("quiescence sample {sample}")).await;
        samples += 1;
        sleep(Duration::from_millis(10)).await;
    }
    println!(
        "M4_QUIESCENCE samples={samples} idle_walsenders=0 pg_walsenders=0 checked_out=0 idle_list=0 min=0"
    );

    let opens = log.opened().len();
    let by_mode = log
        .closed()
        .iter()
        .filter(|line| line.contains("reason=in replication mode"))
        .count();
    let connect_count = pool.state().stats.counts.connect_count;
    assert_eq!(opens, cycles, "INVARIANT VIOLATED: opened {opens}, expected {cycles}");
    assert_eq!(
        connect_count, cycles,
        "INVARIANT VIOLATED: connect_count {connect_count}, expected {cycles}"
    );
    let pg_w = count(&mut observer, WALSENDERS_PGDOG).await;
    assert_eq!(pg_w, 0, "INVARIANT VIOLATED: pg_walsenders == {pg_w}");
    println!(
        "M4_CHURN cycles={cycles} abandoned_copyboth={cycles} clients={cycles} opens={opens} connect_count={connect_count} fresh_walsenders_per_client={:.2} idle_walsenders=0 checked_out=0 idle_list=0 idle_returns=0 closed_replication_mode={by_mode} pg_walsenders=0 samples={samples} configured_min={min}",
        opens as f64 / cycles as f64
    );
    pool.shutdown();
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
        if case["inputs"]["abandoned_wal_stream"] != true {
            continue;
        }
        let min = case["inputs"]["configured_min_pool_size"]
            .as_u64()
            .expect("SETUP FAILED: configured_min_pool_size") as usize;

        let log = Log::default();
        let _capture = log.capture();
        let pool = new_pool(config(min, true));
        pool.launch();
        assert_min_is_zero(&pool, &format!("case {id}"));

        // No client yet: nothing may be opened to fill the minimum.
        sleep(SETTLE).await;
        assert_quiescent(&pool, &format!("case {id}, before any client"));
        assert_no_pg_walsenders(&mut observer, &format!("case {id}, before any client")).await;
        assert_eq!(
            pool.state().stats.counts.connect_count,
            0,
            "INVARIANT VIOLATED: case {id} pre-opened a walsender"
        );

        let mut guard = checkout(&pool).await;
        let pid = guard.id().pid;
        open_stream(
            &mut guard,
            &format!("m4_case_{ran}_{}", std::process::id()),
        )
        .await;
        sleep(Duration::from_millis(rng.range(0, 30))).await;
        abandon(&pool, guard, &format!("case {id}"));
        assert_quiescent(&pool, &format!("case {id}, right after abandon"));
        sleep(SETTLE).await;
        assert_quiescent(&pool, &format!("case {id}, after settle"));
        wait_backend_gone(&mut observer, pid, &format!("case {id}")).await;
        assert_no_pg_walsenders(&mut observer, &format!("case {id}, after settle")).await;
        assert_log(&log, 1, 1, &format!("case {id}"));
        assert_eq!(
            pool.state().stats.counts.connect_count,
            1,
            "INVARIANT VIOLATED: case {id} connect_count != 1"
        );
        pool.shutdown();
        ran += 1;
        println!(
            "M4_CASE id={id} configured_min={min} idle_walsenders=0 pg_walsenders=0 checked_out=0 idle_list=0 idle_returns=0 closed_replication_mode=1 recovery=none"
        );
    }
    assert!(ran >= 1, "SETUP FAILED: no prm-a1 case ran");
    println!("M4_CASES ran={ran}");
}
