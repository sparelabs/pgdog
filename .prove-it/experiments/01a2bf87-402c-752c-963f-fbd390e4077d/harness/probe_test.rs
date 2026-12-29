// Temporary probe injected by harness/run.py as
// pgdog/src/backend/pool/prove_it_m5_window_probe.rs (removed on exit).
//
// run.py also puts calls to `hook` and `snapshot` into Guard::cleanup and
// Recovery, so that this file can act at four points of the unlocked window.
//
// "INVARIANT VIOLATED:" marks an assertion about the M5 invariant.
// "CONTROL FAILED:" / "SETUP FAILED:" mark everything else (infra_error).

use std::collections::HashSet;
use std::io::Write;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Barrier, Mutex};
use std::time::{Duration, Instant};

use futures::FutureExt;
use pgdog_config::pooling::ConnectionRecovery;
use tokio::time::sleep;

use crate::backend::Server;
use crate::backend::server::test::test_server;
use crate::net::{CopyData, CopyDone, Protocol, ProtocolMessage, Query};
use crate::state::State;

use super::{Address, Config, Guard, Pool, PoolConfig, Request};

const RANDOM_RUNS: usize = 200;
const REPEATS: usize = 3;
/// A build this broken needs no further runs.
const MAX_VIOLATIONS: usize = 40;
const BY_MODE: &str = "in replication mode";

// ---- the window ------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Point {
    /// Guard::cleanup, before Cleanup::new.
    Enter,
    /// Recovery::new, right before `needed` is computed.
    BeforeSnapshot,
    /// Recovery::new, right after `needed` is computed.
    AfterSnapshot,
    /// Recovery::checkin, right before the pool lock is taken.
    BeforeCheckin,
}
use Point::*;
const POINTS: [Point; 4] = [Enter, BeforeSnapshot, AfterSnapshot, BeforeCheckin];

/// A change of the connection. The dropping thread owns the connection, so
/// only code on that thread can make it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Conn {
    IoOn,
    IoOff,
    ForceClose,
    DrainDone,
    Streaming,
    InTransaction,
    Dirty,
    Error,
}
const CONN: [Conn; 8] = [
    Conn::IoOn,
    Conn::IoOff,
    Conn::ForceClose,
    Conn::DrainDone,
    Conn::Streaming,
    Conn::InTransaction,
    Conn::Dirty,
    Conn::Error,
];

/// A change of the shared pool, made by another OS thread.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PoolOp {
    Drain,
    Pause,
    Move,
    RotateCredentials,
}
const POOL_OPS: [PoolOp; 4] = [
    PoolOp::Drain,
    PoolOp::Pause,
    PoolOp::Move,
    PoolOp::RotateCredentials,
];

struct Remote {
    at: Point,
    start: Arc<Barrier>,
    done: Receiver<()>,
}

struct Armed {
    pid: i32,
    conn: Vec<(Point, Conn)>,
    remote: Option<Remote>,
    trace: Vec<String>,
    needed: Option<bool>,
    recoveries: usize,
    error: Option<String>,
}

static ARMED: Mutex<Option<Armed>> = Mutex::new(None);

pub(super) fn hook(point: Point, server: &mut Server) {
    let mut armed = ARMED.lock().unwrap();
    let Some(armed) = armed.as_mut().filter(|a| a.pid == server.id().pid) else {
        return;
    };
    for (at, change) in armed.conn.clone() {
        if at != point {
            continue;
        }
        match change {
            Conn::IoOn => server.prove_it_set_io_in_progress(true),
            Conn::IoOff => server.prove_it_set_io_in_progress(false),
            Conn::ForceClose => server.force_close(),
            Conn::DrainDone => server.prove_it_set_streaming(false),
            Conn::Streaming => server.prove_it_set_streaming(true),
            Conn::InTransaction => server.prove_it_set_in_transaction(),
            Conn::Dirty => server.mark_dirty(true),
            Conn::Error => server.stats_mut().state(State::Error),
        }
    }
    if armed.remote.as_ref().is_some_and(|r| r.at == point) {
        let remote = armed.remote.take().unwrap();
        remote.start.wait();
        if remote.done.recv_timeout(Duration::from_secs(10)).is_err() {
            armed.error = Some(format!("pool thread did not finish at {point:?}"));
        }
    }
    armed.trace.push(format!(
        "{point:?}[io={} force_close={} needs_drain={} in_txn={}]",
        server.io_in_progress() as u8,
        server.is_force_close() as u8,
        server.needs_drain() as u8,
        server.in_transaction() as u8,
    ));
}

pub(super) fn snapshot(server: &Server, needed: bool) {
    if let Some(armed) = ARMED.lock().unwrap().as_mut()
        && armed.pid == server.id().pid
    {
        armed.needed = Some(needed);
    }
}

/// Called on entry to Recovery::cleanup_internal.
pub(super) fn recovery_started(server: &Server) {
    if let Some(armed) = ARMED.lock().unwrap().as_mut()
        && armed.pid == server.id().pid
    {
        armed.recoveries += 1;
    }
}

// ---- seeded inputs ---------------------------------------------------------

struct Rng(u64);

impl Rng {
    /// splitmix64
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

/// What the client did before it dropped the connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Before {
    /// CopyBoth is open.
    OpenStream,
    /// A CopyData send was cancelled in the middle.
    CancelledSend,
    /// CopyDone was sent and everything up to ReadyForQuery was read.
    RealDrain,
}

#[derive(Clone, Debug)]
struct Plan {
    before: Before,
    conn: Vec<(Point, Conn)>,
    pool_op: Option<(Point, PoolOp)>,
    /// Another client waits for this pool's only connection.
    waiter: bool,
}

impl Plan {
    fn new(conn: &[(Point, Conn)]) -> Self {
        Self {
            before: Before::OpenStream,
            conn: conn.to_vec(),
            pool_op: None,
            waiter: false,
        }
    }
    fn before(mut self, before: Before) -> Self {
        self.before = before;
        self
    }
    fn pool_op(mut self, at: Point, op: PoolOp) -> Self {
        self.pool_op = Some((at, op));
        self
    }
    fn waiter(mut self) -> Self {
        self.waiter = true;
        self
    }

    /// The seed alone decides the whole interleaving.
    fn random(seed: u64) -> Self {
        let mut rng = Rng(seed);
        let mut plan = Self::new(&[]);
        for point in POINTS {
            for _ in 0..rng.below(3) {
                plan.conn.push((point, CONN[rng.below(CONN.len())]));
            }
        }
        match rng.below(3) {
            0 => plan.pool_op = Some((POINTS[rng.below(4)], POOL_OPS[rng.below(4)])),
            1 => plan.waiter = true,
            _ => (),
        }
        plan
    }
}

fn scenarios() -> Vec<(&'static str, Plan)> {
    use Before::*;
    let p = Plan::new;
    vec![
        ("A_no_transition", p(&[])),
        ("A_io_before_snapshot", p(&[(BeforeSnapshot, Conn::IoOn)])),
        ("A_io_after_snapshot", p(&[(AfterSnapshot, Conn::IoOn)])),
        (
            "A_io_on_before_off_after",
            p(&[(BeforeSnapshot, Conn::IoOn), (AfterSnapshot, Conn::IoOff)]),
        ),
        ("A_cancelled_send", p(&[]).before(CancelledSend)),
        ("B_drained_before_snapshot", p(&[(BeforeSnapshot, Conn::DrainDone)])),
        ("B_drained_after_snapshot", p(&[(AfterSnapshot, Conn::DrainDone)])),
        ("B_drained_before_checkin", p(&[(BeforeCheckin, Conn::DrainDone)])),
        ("B_real_drain", p(&[]).before(RealDrain).waiter()),
        ("B_pool_drain_before_snapshot", p(&[]).pool_op(BeforeSnapshot, PoolOp::Drain)),
        ("B_pool_drain_after_snapshot", p(&[]).pool_op(AfterSnapshot, PoolOp::Drain)),
        ("C_force_close_before_snapshot", p(&[(BeforeSnapshot, Conn::ForceClose)]).waiter()),
        ("C_force_close_after_snapshot", p(&[(AfterSnapshot, Conn::ForceClose)]).waiter()),
        ("C_force_close_before_checkin", p(&[(BeforeCheckin, Conn::ForceClose)]).waiter()),
        (
            "C_force_close_then_idle",
            p(&[(BeforeSnapshot, Conn::ForceClose), (AfterSnapshot, Conn::DrainDone)]).waiter(),
        ),
        (
            "D_transaction_and_dirty_on_enter",
            p(&[(Enter, Conn::InTransaction), (Enter, Conn::Dirty)]),
        ),
        ("D_error_on_enter", p(&[(Enter, Conn::Error)])),
        (
            "D_force_close_and_drain_on_enter",
            p(&[(Enter, Conn::ForceClose)]).pool_op(Enter, PoolOp::Drain),
        ),
        ("D_pause_on_enter", p(&[]).pool_op(Enter, PoolOp::Pause)),
        ("D_move_on_enter", p(&[]).pool_op(Enter, PoolOp::Move)),
        ("D_move_after_snapshot", p(&[]).pool_op(AfterSnapshot, PoolOp::Move)),
        ("D_move_before_checkin", p(&[]).pool_op(BeforeCheckin, PoolOp::Move)),
        (
            "D_credentials_before_checkin",
            p(&[]).pool_op(BeforeCheckin, PoolOp::RotateCredentials),
        ),
    ]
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
    /// Capture INFO logs of all threads.
    fn install() -> Self {
        let log = Self::default();
        let writer = log.clone();
        tracing::subscriber::set_global_default(
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_max_level(tracing::Level::INFO)
                .with_writer(move || writer.clone())
                .finish(),
        )
        .expect("SETUP FAILED: another tracing subscriber is installed");
        log
    }

    fn clear(&self) {
        self.0.lock().unwrap().clear();
    }

    /// DisconnectReason of every backend close since the last clear().
    fn closes(&self) -> Vec<String> {
        String::from_utf8_lossy(&self.0.lock().unwrap())
            .lines()
            .filter(|line| line.contains("closing server connection"))
            .map(|line| {
                line.split("reason=")
                    .nth(1)
                    .and_then(|rest| rest.split(" [").next())
                    .expect("SETUP FAILED: close log line has no reason")
                    .to_string()
            })
            .collect()
    }
}

// ---- one run ---------------------------------------------------------------

fn new_pool(replication_mode: bool) -> Pool {
    Pool::new(&PoolConfig {
        address: Address::new_test(),
        config: Config {
            min: 0,
            max: 1,
            replication_mode,
            connection_recovery: ConnectionRecovery::Recover,
            checkout_timeout: Duration::from_secs(5),
            // Short, so that a build that does recover ends in time.
            rollback_timeout: Duration::from_millis(200),
            // The LSN monitor would open connections with no client.
            lsn_check_delay: pgdog_config::MAX_DURATION,
            ..Config::default()
        },
    })
}

async fn open_stream(guard: &mut Guard, slot: &str) {
    guard
        .execute_checked(format!(
            "CREATE_REPLICATION_SLOT {slot} TEMPORARY LOGICAL pgoutput"
        ))
        .await
        .expect("SETUP FAILED: create slot");
    let start = Query::new(format!(
        "START_REPLICATION SLOT {slot} LOGICAL 0/0 (proto_version '1', publication_names '{slot}')"
    ));
    guard
        .send(&vec![start.into()].into())
        .await
        .expect("SETUP FAILED: send START_REPLICATION");
    let code = guard.read().await.expect("SETUP FAILED: read CopyBoth").code();
    assert_eq!(code, 'W', "SETUP FAILED: no CopyBoth response");
    assert!(guard.needs_drain(), "SETUP FAILED: stream needs no drain");
}

fn arm(server: &Server, conn: Vec<(Point, Conn)>, remote: Option<Remote>) {
    *ARMED.lock().unwrap() = Some(Armed {
        pid: server.id().pid,
        conn,
        remote,
        trace: vec![],
        needed: None,
        recoveries: 0,
        error: None,
    });
}

async fn wait_backend_gone(observer: &mut Server, pid: i32, limit: Duration) -> bool {
    let deadline = Instant::now() + limit;
    loop {
        let rows: Vec<i32> = observer
            .fetch_all(format!(
                "SELECT count(*)::int4 FROM pg_stat_activity WHERE pid = {pid}"
            ))
            .await
            .expect("SETUP FAILED: pg_stat_activity query");
        if rows[0] == 0 {
            return true;
        }
        if Instant::now() > deadline {
            return false;
        }
        sleep(Duration::from_millis(2)).await;
    }
}

struct Outcome {
    /// Everything the oracle saw, without pids and times.
    record: String,
    reason: String,
    recovery: bool,
    idle: bool,
    broken: Vec<String>,
}

async fn run(plan: &Plan, log: &Log, observer: &mut Server, slot: &str) -> Outcome {
    let pool = new_pool(true);
    let destination = new_pool(true);
    pool.launch();
    destination.launch();
    let mut guard = pool
        .get(&Request::default())
        .await
        .expect("SETUP FAILED: checkout");
    assert!(
        guard.replication_mode(),
        "INVARIANT VIOLATED: replication pool handed out a connection not in replication mode"
    );
    let pid = guard.id().pid;
    open_stream(&mut guard, slot).await;

    match plan.before {
        Before::OpenStream => (),
        Before::CancelledSend => {
            // Far more than the socket buffers hold. One poll starts the
            // send, then the future is dropped.
            let data = CopyData::new(&vec![b'x'; 64 * 1024 * 1024]);
            let request = vec![ProtocolMessage::from(data)].into();
            let sent = guard.send(&request).now_or_never();
            assert!(sent.is_none(), "SETUP FAILED: send wasn't cancelled");
            assert!(guard.io_in_progress(), "SETUP FAILED: no I/O in progress");
        }
        Before::RealDrain => {
            guard
                .send(&vec![ProtocolMessage::from(CopyDone)].into())
                .await
                .expect("SETUP FAILED: send CopyDone");
            while guard.read().await.expect("SETUP FAILED: drain").code() != 'Z' {}
            assert!(!guard.needs_drain(), "SETUP FAILED: stream isn't drained");
        }
    }

    let waiter = if plan.waiter {
        let pool = pool.clone();
        let task = tokio::spawn(async move { pool.get(&Request::default()).await });
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        Some(task)
    } else {
        None
    };
    if plan.waiter {
        assert_eq!(pool.lock().waiting.len(), 1, "SETUP FAILED: no waiting client");
    }

    let mut thread = None;
    let remote = plan.pool_op.map(|(at, op)| {
        let start = Arc::new(Barrier::new(2));
        let (tx, done) = channel();
        let (barrier, from, to) = (start.clone(), pool.clone(), destination.clone());
        let runtime = tokio::runtime::Handle::current();
        thread = Some(std::thread::spawn(move || {
            let _runtime = runtime.enter();
            barrier.wait();
            match op {
                PoolOp::Drain => {
                    from.drain();
                }
                PoolOp::Pause => from.pause(),
                PoolOp::Move => from.move_conns_to(&to).unwrap(),
                PoolOp::RotateCredentials => from.lock().bump_credentials_generation(),
            }
            let _ = tx.send(());
        }));
        Remote { at, start, done }
    });

    log.clear();
    arm(&guard, plan.conn.clone(), remote);
    // No await between the drop and the checks: a recovery task can't have
    // run yet, so a connection given to one is still checked out here.
    let panicked = catch_unwind(AssertUnwindSafe(|| drop(guard))).is_err();
    let checked_out = pool.state().checked_out + destination.state().checked_out;
    let mut idle = pool.state().idle + destination.state().idle;
    let closes = log.closes();

    let mut reused = false;
    if let Some(task) = waiter {
        match task.await.expect("SETUP FAILED: waiting client panicked") {
            Ok(next) => {
                reused = next.id().pid == pid;
                drop(next);
            }
            // Recovery or an idle connection can be the cause; both are
            // reported below.
            Err(_) if checked_out > 0 || idle > 0 => (),
            Err(err) => panic!("SETUP FAILED: waiting client got no connection: {err}"),
        }
    }
    let gone = wait_backend_gone(
        observer,
        pid,
        // A connection that wasn't closed won't go away: don't wait long.
        Duration::from_millis(if closes.is_empty() { 400 } else { 5000 }),
    )
    .await;
    let closes_later = log.closes().len() as i64 - plan.waiter as i64;
    let checked_out_later = pool.state().checked_out + destination.state().checked_out;
    idle += pool.state().idle + destination.state().idle;
    pool.shutdown();
    destination.shutdown();

    let armed = ARMED.lock().unwrap().take().expect("SETUP FAILED: not armed");
    if let Some(error) = &armed.error {
        panic!("SETUP FAILED: {error}");
    }
    if !panicked && checked_out == 0 {
        assert!(armed.remote.is_none(), "SETUP FAILED: pool thread never started");
        assert_eq!(armed.trace.len(), 4, "SETUP FAILED: hooks hit: {:?}", armed.trace);
        if let Some(thread) = thread {
            thread.join().expect("SETUP FAILED: pool thread panicked");
        }
    }
    let needed = armed.needed.map_or("none".into(), |n| n.to_string());
    let recovery = armed.recoveries > 0 || armed.needed == Some(true);
    let reason = closes.join("+");

    let mut broken = vec![];
    let mut check = |ok: bool, what: String| {
        if !ok {
            broken.push(what);
        }
    };
    check(!panicked, "panic while the connection was dropped".into());
    check(
        !recovery,
        format!(
            "recovery spawned: needed={needed}, {} recoveries ran",
            armed.recoveries
        ),
    );
    check(
        checked_out == 0,
        format!("not checked in synchronously: checked_out={checked_out} right after drop"),
    );
    check(idle == 0, "connection kept idle".into());
    check(!reused, "connection given to another client".into());
    check(
        closes.len() == 1,
        format!("{} closes during the drop, expected 1", closes.len()),
    );
    check(
        closes_later == 1,
        format!("{closes_later} closes in total, expected 1"),
    );
    check(
        checked_out_later == 0,
        format!("checked_out={checked_out_later} at the end"),
    );
    check(gone, "backend still in pg_stat_activity".into());

    Outcome {
        record: format!(
            "needed={needed} recoveries={} checked_out={checked_out}/{checked_out_later} idle={idle} closes={}/{closes_later} reason=\"{reason}\" reused={reused} backend_gone={gone} panicked={panicked} window={}",
            armed.recoveries,
            closes.len(),
            armed.trace.join(","),
        ),
        reason,
        recovery,
        idle: idle > 0,
        broken,
    }
}

/// An ordinary connection with an unread response does go to recovery and is
/// then kept idle. It shows that the oracle sees both.
async fn control(log: &Log) {
    let pool = new_pool(false);
    pool.launch();
    let mut guard = pool
        .get(&Request::default())
        .await
        .expect("SETUP FAILED: control checkout");
    guard
        .send(&vec![Query::new("SELECT 1").into()].into())
        .await
        .expect("SETUP FAILED: control query");
    log.clear();
    arm(&guard, vec![], None);
    drop(guard);
    let checked_out = pool.state().checked_out;
    let deadline = Instant::now() + Duration::from_secs(5);
    while pool.state().idle == 0 && Instant::now() < deadline {
        sleep(Duration::from_millis(2)).await;
    }
    let armed = ARMED.lock().unwrap().take().unwrap();
    let (idle, closes) = (pool.state().idle, log.closes().len());
    assert!(
        armed.needed == Some(true)
            && armed.recoveries == 1
            && checked_out == 1
            && idle == 1
            && closes == 0,
        "CONTROL FAILED: needed={:?} recoveries={} checked_out={checked_out} idle={idle} closes={closes}",
        armed.needed,
        armed.recoveries
    );
    pool.shutdown();
    println!("M5_CONTROL needed=true recoveries=1 checked_out=1 idle=1 closes=0");
}

#[tokio::test]
async fn prove_it_m5_checkin_window() {
    let seed: u64 = std::env::var("PROVE_IT_TRIAL_SEED")
        .expect("SETUP FAILED: PROVE_IT_TRIAL_SEED is not set")
        .parse()
        .expect("SETUP FAILED: PROVE_IT_TRIAL_SEED is not a u64");
    println!("M5_SEED seed={seed}");
    let log = Log::install();
    let mut observer = test_server().await;
    control(&log).await;

    let mut violations: Vec<String> = vec![];
    let (mut recoveries, mut idles, mut mismatches, mut runs) = (0, 0, 0, 0);
    let mut slots = 0;
    let mut slot = || {
        slots += 1;
        format!("m5_{}_{slots}", std::process::id())
    };

    let scenarios = scenarios();
    for (name, plan) in &scenarios {
        let mut first: Option<String> = None;
        for repeat in 0..REPEATS {
            let out = run(plan, &log, &mut observer, &slot()).await;
            runs += 1;
            recoveries += out.recovery as usize;
            idles += out.idle as usize;
            match &first {
                None => {
                    println!("M5_FIXED name={name} {}", out.record);
                    violations.extend(out.broken.iter().map(|b| format!("{name}: {b}")));
                    // Only interleaving A names the reason.
                    if name.starts_with("A_") && out.reason != BY_MODE {
                        violations.push(format!(
                            "{name}: closed with reason \"{}\", expected \"{BY_MODE}\" (DisconnectReason::ReplicationMode)",
                            out.reason
                        ));
                    }
                    first = Some(out.record);
                }
                Some(first) if *first != out.record => {
                    mismatches += 1;
                    violations.push(format!(
                        "{name}: repeat {repeat} differs: {} | {first}",
                        out.record
                    ));
                }
                Some(_) => (),
            }
        }
    }

    // Seeds first, so that the replay below starts from the seed alone.
    let mut rng = Rng(seed);
    let mut recorded: Vec<(u64, String)> = vec![];
    for i in 0..RANDOM_RUNS {
        let seed = rng.next();
        let plan = Plan::random(seed);
        let out = run(&plan, &log, &mut observer, &slot()).await;
        runs += 1;
        recoveries += out.recovery as usize;
        idles += out.idle as usize;
        println!(
            "M5_RANDOM run={i} seed={seed} conn={:?} pool_op={:?} waiter={} {}",
            plan.conn, plan.pool_op, plan.waiter, out.record
        );
        violations.extend(
            out.broken
                .iter()
                .map(|b| format!("random run {i} seed {seed}: {b}")),
        );
        recorded.push((seed, out.record));
        if violations.len() > MAX_VIOLATIONS {
            break;
        }
    }
    let mut replayed = 0;
    for (seed, record) in &recorded {
        if violations.len() > MAX_VIOLATIONS {
            break;
        }
        let out = run(&Plan::random(*seed), &log, &mut observer, &slot()).await;
        runs += 1;
        replayed += 1;
        recoveries += out.recovery as usize;
        idles += out.idle as usize;
        if out.record != *record {
            mismatches += 1;
            violations.push(format!("replay of seed {seed} differs: {} | {record}", out.record));
        }
    }
    let distinct = recorded.iter().map(|r| r.0).collect::<HashSet<_>>().len();

    println!(
        "M5_SUMMARY fixed={} repeats={REPEATS} random_runs={} distinct_seeds={distinct} replayed={replayed} replay_mismatches={mismatches} runs={runs} recovery_spawns={recoveries} idle_retentions={idles} violations={}",
        scenarios.len(),
        recorded.len(),
        violations.len()
    );
    for violation in &violations {
        println!("INVARIANT VIOLATED: {violation}");
    }
    assert!(
        violations.is_empty(),
        "INVARIANT VIOLATED: {} violations in total",
        violations.len()
    );
}
