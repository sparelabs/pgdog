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

/// Seeded pre-handoff cancellation of queued waiters. A waiter dropped while
/// still queued must be removed by both the polled wait-future guard path and
/// the unpolled `Waiting::drop` path, with no stale registration left behind
/// and all servers still conserved when holders are released.
#[tokio::test(flavor = "current_thread")]
async fn prove_it_pre_handoff_cancellation_removes_waiter() {
    let seed = probe_seed();
    println!("PROBE_SEED seed={seed}");
    let mut rng = Rng::new(seed);
    let scenarios = 50usize;
    let mut stale_free_count = 0usize;

    for run in 1..=scenarios {
        let max = 2 + rng.range(2);
        let pool = new_pool(max);
        pool.lock().online = true;
        let mut expected_ids = Vec::with_capacity(max);
        for _ in 0..max {
            expected_ids.push(inject_server(&pool));
        }
        let mut holders = Vec::with_capacity(max);
        for _ in 0..max {
            holders.push(take_guard(&pool));
        }
        let before = pool.state();
        check_conservation(
            "pre_handoff_cancel",
            "before",
            run,
            max as u64,
            max as u64,
            0,
            0,
            before.checked_out,
            before.total,
        );

        // Waiter A is polled, then its wait future and Waiting are dropped
        // while still queued (no server is released, so no hand-off).
        let request_a = Request::unrouted(FrontendPid::new());
        let id_a = request_a.id;
        let mut waiting_a = Waiting::new(pool.clone(), &request_a).expect("enqueue waiter A");
        // Waiter B is never polled; only Waiting::drop reclaims it.
        let request_b = Request::unrouted(FrontendPid::new());
        let id_b = request_b.id;
        let waiting_b = Waiting::new(pool.clone(), &request_b).expect("enqueue waiter B");

        {
            let guard = pool.lock();
            if guard.waiting.len() != 2
                || guard.waiting[0].request.id != id_a
                || guard.waiting[1].request.id != id_b
            {
                println!(
                    "LEAK_COUNTER n=1 scenario=pre_handoff_cancel phase=queued run={run} waiting={}",
                    guard.waiting.len()
                );
                panic!(
                    "INVARIANT VIOLATED: waiters not registered while queued run={run} waiting={}",
                    guard.waiting.len()
                );
            }
        }

        let mut wait_a = Box::pin(waiting_a.wait());
        if !futures::poll!(wait_a.as_mut()).is_pending() {
            println!("LEAK_COUNTER n=1 scenario=pre_handoff_cancel phase=poll run={run}");
            panic!("INVARIANT VIOLATED: queued waiter A not pending run={run}");
        }
        drop(wait_a);
        drop(waiting_a);

        {
            let guard = pool.lock();
            let stale_a = guard.waiting.iter().filter(|w| w.request.id == id_a).count();
            let has_b = guard.waiting.iter().filter(|w| w.request.id == id_b).count();
            if guard.waiting.len() != 1 || stale_a != 0 || has_b != 1 {
                println!(
                    "LEAK_COUNTER n={} scenario=pre_handoff_cancel phase=drop_a run={run} waiting={} stale_a={} has_b={}",
                    guard.waiting.len().abs_diff(1).max(1).max(stale_a),
                    guard.waiting.len(),
                    stale_a,
                    has_b
                );
                panic!(
                    "INVARIANT VIOLATED: stale or missing waiter after polled cancellation run={run} waiting={} stale_a={} has_b={}",
                    guard.waiting.len(), stale_a, has_b
                );
            }
            if guard.checked_out() != max {
                println!(
                    "LEAK_COUNTER n={} scenario=pre_handoff_cancel phase=drop_a_active run={run} checked_out={}",
                    (guard.checked_out() as u64).abs_diff(max as u64).max(1),
                    guard.checked_out()
                );
                panic!(
                    "INVARIANT VIOLATED: active count changed without hand-off run={run} checked_out={} expected={}",
                    guard.checked_out(), max
                );
            }
        }

        drop(waiting_b);
        let after_drops = pool.state();
        if !pool.lock().waiting.is_empty() || after_drops.waiting != 0 {
            println!(
                "LEAK_COUNTER n={} scenario=pre_handoff_cancel phase=drop_b run={run} waiting={}",
                (after_drops.waiting as u64).max(1),
                after_drops.waiting
            );
            panic!(
                "INVARIANT VIOLATED: stale waiter remains after unpolled drop run={run} waiting={}",
                after_drops.waiting
            );
        }
        check_conservation(
            "pre_handoff_cancel",
            "after_drop",
            run,
            max as u64,
            max as u64,
            0,
            0,
            after_drops.checked_out,
            after_drops.total,
        );
        stale_free_count += 1;

        drop(holders);
        let after = pool.state();
        let idle_after = idle_ids(&pool);
        let all_exact = expected_ids
            .iter()
            .all(|id| idle_after.iter().filter(|x| *x == id).count() == 1)
            && idle_after.len() == max
            && after.checked_out == 0;
        if !all_exact {
            println!(
                "LEAK_COUNTER n=1 scenario=pre_handoff_cancel phase=release run={run} idle_len={} expected_len={} checked_out={}",
                idle_after.len(),
                max,
                after.checked_out
            );
            panic!(
                "INVARIANT VIOLATED: servers not conserved after pre-handoff cancellation run={run} idle_len={} expected={} checked_out={}",
                idle_after.len(), max, after.checked_out
            );
        }
        check_conservation(
            "pre_handoff_cancel",
            "after",
            run,
            max as u64,
            0,
            after.idle as u64,
            0,
            after.checked_out,
            after.total,
        );
    }

    println!("PRE_HANDOFF_SCENARIOS {scenarios}");
    println!("PRE_HANDOFF_STALE_FREE {stale_free_count}");
    println!("CONSERVATION_LEAK_COUNTER n=0");
}
