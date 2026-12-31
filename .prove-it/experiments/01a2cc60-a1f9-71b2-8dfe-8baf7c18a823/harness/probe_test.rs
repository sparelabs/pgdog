//! Temporary prove-it probe for dropped waiter hand-off server check-in.
//! Injected into pgdog/src/backend/pool/mod.rs by harness/run.py and restored
//! on exit. All servers are in-process `Server::default()` mocks.

use tokio::time::Instant;

use crate::backend::Server;
use crate::backend::pool::waiting::Waiting;
use crate::backend::pool::{Address, Config, Guard, Pool, PoolConfig, Request};
use crate::net::messages::{BackendPid, FrontendPid};

fn probe_seed() -> u64 {
    std::env::var("PROVE_IT_TRIAL_SEED")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0)
}

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0x9E37_79B9_7F4A_7C15)
    }
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn range(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

fn new_pool(max: usize) -> Pool {
    Pool::new(&PoolConfig {
        address: Address::new_test(),
        config: Config {
            max,
            min: 0,
            ..Config::default()
        },
    })
}

fn inject_server(pool: &Pool) -> BackendPid {
    let server = Box::new(Server::default());
    let id = server.id();
    pool.lock().put(server, Instant::now());
    id
}

fn take_guard(pool: &Pool) -> Guard {
    let request = Request::unrouted(FrontendPid::new());
    let server = pool
        .lock()
        .take(&request)
        .expect("take mock server")
        .expect("mock server available");
    Guard::new(pool.clone(), server, Instant::now())
}

fn idle_ids(pool: &Pool) -> Vec<BackendPid> {
    let guard = pool.lock();
    guard.idle_conns().iter().map(|s| s.id()).collect()
}

#[allow(clippy::too_many_arguments)]
fn check_conservation(
    scenario: &str,
    phase: &str,
    run: usize,
    created: u64,
    active: u64,
    idle: u64,
    closed: u64,
    checked_out: usize,
    total: usize,
) {
    let rhs = active + idle + closed;
    println!(
        "CONSERVATION scenario={} phase={} run={} created={} active={} idle={} closed={} checked_out={} total={}",
        scenario, phase, run, created, active, idle, closed, checked_out, total
    );
    if created != rhs || checked_out != active as usize || total != (active + idle) as usize {
        let leak = (created.abs_diff(rhs)
            + (checked_out as u64).abs_diff(active)
            + (total as u64).abs_diff(active + idle))
        .max(1);
        println!(
            "LEAK_COUNTER n={} scenario={} phase={} run={}",
            leak, scenario, phase, run
        );
        panic!(
            "INVARIANT VIOLATED: pool conservation failed scenario={} phase={} run={} created={} active={} idle={} closed={} checked_out={} total={}",
            scenario, phase, run, created, active, idle, closed, checked_out, total
        );
    }
}

/// Repeated queued-handoff drop iterations on one pool and one server:
/// the exact handed-off server returns to idle exactly once, active set and
/// waiter queue are empty, conservation holds, and net slot drift is zero.
#[tokio::test(flavor = "current_thread")]
async fn prove_it_queued_handoff_drop_exact_server_and_zero_drift() {
    let seed = probe_seed();
    println!("PROBE_SEED seed={seed}");

    let pool = new_pool(1);
    pool.lock().online = true;
    let expected = inject_server(&pool);
    let created = 1u64;
    let closed = 0u64;
    let initial_total = pool.state().total;
    let drift_iterations = 100usize;
    let mut exact_matches = 0usize;
    let mut waiter_empty_count = 0usize;

    for iter in 1..=drift_iterations {
        let holder = take_guard(&pool);
        let before = pool.state();
        check_conservation(
            "queued_drift",
            "before",
            iter,
            created,
            1,
            before.idle as u64,
            closed,
            before.checked_out,
            before.total,
        );

        let request = Request::unrouted(FrontendPid::new());
        let mut waiting = Waiting::new(pool.clone(), &request).expect("enqueue checkout");
        let mut wait = Box::pin(waiting.wait());
        if !futures::poll!(wait.as_mut()).is_pending() {
            println!("LEAK_COUNTER n=1 scenario=queued_drift phase=wait iter={iter}");
            panic!("INVARIANT VIOLATED: queued waiter was not pending at iteration {iter}");
        }

        drop(holder);
        let handoff = pool.state();
        if handoff.checked_out != 1 || handoff.waiting != 0 {
            println!(
                "LEAK_COUNTER n={} scenario=queued_drift phase=handoff iter={iter} checked_out={} waiting={}",
                (handoff.checked_out as u64).abs_diff(1).max(1).max(handoff.waiting as u64),
                handoff.checked_out,
                handoff.waiting
            );
            panic!(
                "INVARIANT VIOLATED: queued handoff state iter={iter} checked_out={} waiting={}",
                handoff.checked_out, handoff.waiting
            );
        }

        drop(wait);
        drop(waiting);

        let after = pool.state();
        if !pool.lock().waiting.is_empty() || after.waiting != 0 {
            println!(
                "LEAK_COUNTER n={} scenario=queued_drift phase=waiter iter={iter} waiting={}",
                (after.waiting as u64).max(1),
                after.waiting
            );
            panic!(
                "INVARIANT VIOLATED: waiter remains registered after queued drop iter={iter} waiting={}",
                after.waiting
            );
        }
        waiter_empty_count += 1;

        let ids = idle_ids(&pool);
        if ids.len() != 1 || ids[0] != expected {
            println!(
                "LEAK_COUNTER n={} scenario=queued_drift phase=idle iter={iter} idle_len={} expected={:?} idle_ids={:?}",
                ids.len().abs_diff(1).max(1),
                ids.len(),
                expected,
                ids
            );
            panic!(
                "INVARIANT VIOLATED: exact handed-off server not in idle pool iter={iter} expected={:?} idle_ids={:?}",
                expected, ids
            );
        }
        if after.checked_out != 0 {
            println!(
                "LEAK_COUNTER n={} scenario=queued_drift phase=active iter={iter} checked_out={}",
                after.checked_out.max(1),
                after.checked_out
            );
            panic!(
                "INVARIANT VIOLATED: handed-off server remains in active set iter={iter} checked_out={}",
                after.checked_out
            );
        }
        exact_matches += 1;
        check_conservation(
            "queued_drift",
            "after",
            iter,
            created,
            0,
            after.idle as u64,
            closed,
            after.checked_out,
            after.total,
        );
        if after.total != initial_total {
            println!(
                "LEAK_COUNTER n={} scenario=queued_drift phase=drift iter={iter} initial_total={} total={}",
                (after.total as i64 - initial_total as i64).unsigned_abs().max(1),
                initial_total,
                after.total
            );
            panic!(
                "INVARIANT VIOLATED: net slot drift at iter={iter} initial_total={} total={}",
                initial_total, after.total
            );
        }
    }

    let final_state = pool.state();
    let drift = final_state.total as i64 - initial_total as i64;
    if drift != 0 {
        println!(
            "LEAK_COUNTER n={} scenario=queued_drift phase=final initial_total={} total={}",
            drift.unsigned_abs().max(1),
            initial_total,
            final_state.total
        );
        panic!(
            "INVARIANT VIOLATED: repeated queued-handoff drop net slot drift={drift} initial_total={} total={}",
            initial_total, final_state.total
        );
    }
    println!("QUEUED_DRIFT_ITERATIONS {drift_iterations}");
    println!("QUEUED_DRIFT_ZERO_NET 1");
    println!("QUEUED_DRIFT_EXACT_MATCHES {exact_matches}");
    println!("QUEUED_DRIFT_WAITER_EMPTY {waiter_empty_count}");
    println!("CONSERVATION_LEAK_COUNTER n=0");
}

/// Seeded queued-handoff drop scenarios across pool sizes 1..=3. On each run
/// one of several distinct mock servers is handed off and dropped; the exact
/// server must be the single idle connection, not active, with no waiter.
#[tokio::test(flavor = "current_thread")]
async fn prove_it_queued_handoff_drop_random_scenarios() {
    let seed = probe_seed();
    println!("PROBE_SEED seed={seed}");
    let mut rng = Rng::new(seed);
    let scenarios = 50usize;
    let mut exact_matches = 0usize;
    let mut waiter_empty_count = 0usize;

    for run in 1..=scenarios {
        let max = 1 + rng.range(3);
        let pool = new_pool(max);
        pool.lock().online = true;
        let mut holders = Vec::with_capacity(max);
        for _ in 0..max {
            inject_server(&pool);
        }
        for _ in 0..max {
            holders.push(take_guard(&pool));
        }
        let before = pool.state();
        check_conservation(
            "queued_random",
            "before",
            run,
            max as u64,
            max as u64,
            0,
            0,
            before.checked_out,
            before.total,
        );

        let request = Request::unrouted(FrontendPid::new());
        let mut waiting = Waiting::new(pool.clone(), &request).expect("enqueue checkout");
        let mut wait = Box::pin(waiting.wait());
        if !futures::poll!(wait.as_mut()).is_pending() {
            println!("LEAK_COUNTER n=1 scenario=queued_random phase=wait run={run}");
            panic!("INVARIANT VIOLATED: queued waiter not pending run={run} max={max}");
        }

        let chosen = rng.range(holders.len());
        let expected = holders[chosen].id();
        let holder = holders.swap_remove(chosen);
        drop(holder);
        let handoff = pool.state();
        if handoff.checked_out != max || handoff.waiting != 0 {
            println!(
                "LEAK_COUNTER n={} scenario=queued_random phase=handoff run={run} checked_out={} waiting={} expected={}",
                (handoff.checked_out as u64).abs_diff(max as u64).max(1).max(handoff.waiting as u64),
                handoff.checked_out,
                handoff.waiting,
                max
            );
            panic!(
                "INVARIANT VIOLATED: queued handoff run={run} checked_out={} waiting={} expected={}",
                handoff.checked_out, handoff.waiting, max
            );
        }

        drop(wait);
        drop(waiting);
        let after = pool.state();
        if !pool.lock().waiting.is_empty() || after.waiting != 0 {
            println!(
                "LEAK_COUNTER n={} scenario=queued_random phase=waiter run={run} waiting={}",
                (after.waiting as u64).max(1),
                after.waiting
            );
            panic!(
                "INVARIANT VIOLATED: waiter remains registered after queued drop run={run} waiting={}",
                after.waiting
            );
        }
        waiter_empty_count += 1;

        let ids = idle_ids(&pool);
        let matches = ids.iter().filter(|id| **id == expected).count();
        if matches != 1 || ids.len() != 1 {
            println!(
                "LEAK_COUNTER n={} scenario=queued_random phase=idle run={run} idle_len={} matches={} expected={:?} idle_ids={:?}",
                ids.len().abs_diff(1).max(1),
                ids.len(),
                matches,
                expected,
                ids
            );
            panic!(
                "INVARIANT VIOLATED: exact handed-off server not idle exactly once run={run} expected={:?} matches={} idle_ids={:?}",
                expected, matches, ids
            );
        }
        if after.checked_out != max - 1 {
            println!(
                "LEAK_COUNTER n={} scenario=queued_random phase=active run={run} checked_out={} expected={}",
                (after.checked_out as u64).abs_diff((max - 1) as u64).max(1),
                after.checked_out,
                max - 1
            );
            panic!(
                "INVARIANT VIOLATED: queued drop active count run={run} checked_out={} expected={}",
                after.checked_out, max - 1
            );
        }
        exact_matches += 1;
        check_conservation(
            "queued_random",
            "after",
            run,
            max as u64,
            (max - 1) as u64,
            after.idle as u64,
            0,
            after.checked_out,
            after.total,
        );
        drop(holders);
    }

    println!("QUEUED_RANDOM_SCENARIOS {scenarios}");
    println!("QUEUED_RANDOM_EXACT_MATCHES {exact_matches}");
    println!("QUEUED_RANDOM_WAITER_EMPTY {waiter_empty_count}");
    println!("CONSERVATION_LEAK_COUNTER n=0");
}

/// Seeded immediate-handoff drop scenarios across pool sizes 1..=3. The
/// server assigned during Waiting::new must be the exact one returned to idle
/// when the never-polled waiter is dropped, with conservation and no waiter.
#[tokio::test(flavor = "current_thread")]
async fn prove_it_immediate_handoff_drop_random_scenarios() {
    let seed = probe_seed();
    println!("PROBE_SEED seed={seed}");
    let mut rng = Rng::new(seed);
    let scenarios = 50usize;
    let mut exact_matches = 0usize;
    let mut waiter_empty_count = 0usize;

    for run in 1..=scenarios {
        let max = 1 + rng.range(3);
        let idle_count = 1 + rng.range(max);
        let pool = new_pool(max);
        pool.lock().online = true;
        let mut ids = Vec::with_capacity(idle_count);
        for _ in 0..idle_count {
            ids.push(inject_server(&pool));
        }
        let expected = *ids.last().expect("idle server");
        let before = pool.state();
        check_conservation(
            "immediate_random",
            "before",
            run,
            idle_count as u64,
            0,
            before.idle as u64,
            0,
            before.checked_out,
            before.total,
        );

        let request = Request::unrouted(FrontendPid::new());
        let waiting = Waiting::new(pool.clone(), &request).expect("enqueue checkout");
        let handoff = pool.state();
        if handoff.checked_out != 1 || handoff.waiting != 0 || handoff.idle != idle_count - 1 {
            println!(
                "LEAK_COUNTER n={} scenario=immediate_random phase=handoff run={run} checked_out={} waiting={} idle={} expected_idle={}",
                (handoff.checked_out as u64).abs_diff(1).max(1).max(handoff.waiting as u64),
                handoff.checked_out,
                handoff.waiting,
                handoff.idle,
                idle_count - 1
            );
            panic!(
                "INVARIANT VIOLATED: immediate handoff run={run} checked_out={} waiting={} idle={} expected_idle={}",
                handoff.checked_out, handoff.waiting, handoff.idle, idle_count - 1
            );
        }
        drop(waiting);

        let after = pool.state();
        if !pool.lock().waiting.is_empty() || after.waiting != 0 {
            println!(
                "LEAK_COUNTER n={} scenario=immediate_random phase=waiter run={run} waiting={}",
                (after.waiting as u64).max(1),
                after.waiting
            );
            panic!(
                "INVARIANT VIOLATED: waiter remains registered after immediate drop run={run} waiting={}",
                after.waiting
            );
        }
        waiter_empty_count += 1;

        let idle_after = idle_ids(&pool);
        let matches = idle_after.iter().filter(|id| **id == expected).count();
        if matches != 1 || idle_after.len() != idle_count || after.checked_out != 0 {
            println!(
                "LEAK_COUNTER n={} scenario=immediate_random phase=idle run={run} idle_len={} matches={} checked_out={} expected={:?} idle_ids={:?}",
                (idle_after.len() as u64).abs_diff(idle_count as u64).max(1).max(after.checked_out as u64),
                idle_after.len(),
                matches,
                after.checked_out,
                expected,
                idle_after
            );
            panic!(
                "INVARIANT VIOLATED: exact immediate-handoff server not idle exactly once run={run} expected={:?} matches={} idle_len={} checked_out={}",
                expected, matches, idle_after.len(), after.checked_out
            );
        }
        exact_matches += 1;
        check_conservation(
            "immediate_random",
            "after",
            run,
            idle_count as u64,
            0,
            after.idle as u64,
            0,
            after.checked_out,
            after.total,
        );
    }

    println!("IMMEDIATE_RANDOM_SCENARIOS {scenarios}");
    println!("IMMEDIATE_RANDOM_EXACT_MATCHES {exact_matches}");
    println!("IMMEDIATE_RANDOM_WAITER_EMPTY {waiter_empty_count}");
    println!("CONSERVATION_LEAK_COUNTER n=0");
}
