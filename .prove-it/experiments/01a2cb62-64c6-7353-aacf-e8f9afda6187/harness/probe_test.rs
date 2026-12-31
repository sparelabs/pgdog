//! Temporary prove-it pool conservation oracle probe.
//! Injected into pgdog/src/backend/pool/mod.rs by harness/run.py and always
//! restored on exit.
//!
//! Goal: Establish baseline harness and pool slot-conservation oracle.
//! Predicate evaluated before and after each waiter-drop scenario:
//!   created == active + idle + closed
//! where `created` is the number of mock servers injected into the pool,
//! `active` is the oracle's count of live client holdings (Guard handles),
//! `idle` is pool.state().idle, and `closed` is the number of servers
//! deliberately closed/discarded by the fixture.
//! In addition we require pool.state().checked_out == active and
//! total == active + idle.
//!
//! All servers are in-process `Server::default()` mocks on
//! `Address::new_test()`; no network or PostgreSQL connection is opened.

use tokio::time::Instant;

use crate::backend::Server;
use crate::backend::pool::waiting::Waiting;
use crate::backend::pool::{Address, Config, Guard, Pool, PoolConfig, Request};
use crate::net::messages::FrontendPid;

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

fn inject_server(pool: &Pool) {
    pool.lock().put(Box::new(Server::default()), Instant::now());
}

fn take_guard(pool: &Pool) -> Option<Guard> {
    let request = Request::unrouted(FrontendPid::new());
    let mut inner = pool.lock();
    match inner.take(&request) {
        Ok(Some(server)) => Some(Guard::new(pool.clone(), server, Instant::now())),
        Ok(None) => None,
        Err(err) => panic!("SETUP FAILED: pool take failed: {err}"),
    }
}

#[allow(clippy::too_many_arguments)]
fn check_conservation(
    scenario: &str,
    phase: &str,
    run: usize,
    created: u64,
    active: u64,
    closed: u64,
    checked_out: usize,
    idle: usize,
    total: usize,
) {
    let idle_u = idle as u64;
    let rhs = active + idle_u + closed;
    println!(
        "CONSERVATION scenario={} phase={} run={} created={} active={} idle={} closed={} checked_out={} total={}",
        scenario, phase, run, created, active, idle_u, closed, checked_out, total
    );
    if created != rhs || checked_out != active as usize || total != (active + idle_u) as usize {
        let leak = (created.abs_diff(rhs)
            + (checked_out as u64).abs_diff(active)
            + (total as u64).abs_diff(active + idle_u))
        .max(1);
        println!(
            "LEAK_COUNTER n={} source={}_{} run={} created={} active={} idle={} closed={} checked_out={} total={}",
            leak, scenario, phase, run, created, active, idle_u, closed, checked_out, total
        );
        panic!(
            "INVARIANT VIOLATED: pool conservation failed scenario={} phase={} run={} created={} active={} idle={} closed={} checked_out={} total={}",
            scenario, phase, run, created, active, idle_u, closed, checked_out, total
        );
    }
}

/// Queued hand-off drop: fill every pool slot with a live Guard, enqueue a
/// waiter and poll it to Pending, release one holder so the server is handed
/// to the waiter's channel, then drop the waiter without polling again.
/// Conservation is checked before starting and after the waiter drop.
#[tokio::test(flavor = "current_thread")]
async fn prove_it_conservation_queued_handoff_drop() {
    let seed = probe_seed();
    println!("PROBE_SEED seed={seed}");
    let mut rng = Rng::new(seed);

    let runs = 100usize;
    let mut rows = 0usize;
    let mut created_total: u64 = 0;

    for run in 1..=runs {
        let max = 1 + rng.range(3); // 1..=3
        let pool = new_pool(max);
        pool.lock().online = true;

        let mut holders: Vec<Guard> = Vec::new();
        let mut created: u64 = 0;
        let closed: u64 = 0;
        for _ in 0..max {
            inject_server(&pool);
            created += 1;
            let holder = take_guard(&pool).expect("mock server available");
            holders.push(holder);
        }

        // Before the waiter-drop scenario: all created servers are live Guards.
        let before = pool.state();
        let active_before = holders.len() as u64;
        check_conservation(
            "queued_handoff_drop",
            "before",
            run,
            created,
            active_before,
            closed,
            before.checked_out,
            before.idle,
            before.total,
        );
        rows += 1;

        let request = Request::unrouted(FrontendPid::new());
        let mut waiting = Waiting::new(pool.clone(), &request).expect("enqueue checkout");
        let mut wait = Box::pin(waiting.wait());
        let pending = futures::poll!(wait.as_mut()).is_pending();
        if !pending {
            println!(
                "LEAK_COUNTER n=1 source=queued_wait_not_pending run={run}"
            );
            panic!(
                "INVARIANT VIOLATED: queued waiter run {run} was not pending with full pool"
            );
        }

        // Release one holder: server is handed off to the waiter channel.
        let holder = holders.pop().expect("holder available");
        drop(holder);
        let handoff = pool.state();
        if handoff.checked_out != max || handoff.waiting != 0 {
            let leak = (handoff.checked_out as u64)
                .abs_diff(max as u64)
                .max(1)
                .max(handoff.waiting as u64);
            println!(
                "LEAK_COUNTER n={} source=queued_handoff_state run={} checked_out={} waiting={} expected_checked_out={}",
                leak, run, handoff.checked_out, handoff.waiting, max
            );
            panic!(
                "INVARIANT VIOLATED: queued handoff run {run} expected checked_out={} waiting=0 got checked_out={} waiting={}",
                max, handoff.checked_out, handoff.waiting
            );
        }

        // Drop the pinned wait future and the Waiting handle (hand-off dropped).
        drop(wait);
        drop(waiting);

        // After the waiter-drop scenario: released server must be idle again.
        let after = pool.state();
        let active_after = holders.len() as u64;
        check_conservation(
            "queued_handoff_drop",
            "after",
            run,
            created,
            active_after,
            closed,
            after.checked_out,
            after.idle,
            after.total,
        );
        rows += 1;
        created_total += created;

        drop(holders);
    }

    println!("CONSERVATION_RUNS {runs}");
    println!("CONSERVATION_ROWS {rows}");
    println!("CONSERVATION_CREATED_TOTAL {created_total}");
    println!("CONSERVATION_LEAK_COUNTER n=0");
}

/// Immediate hand-off drop: an idle server is available when Waiting::new is
/// called, so it is assigned to the waiter immediately. The waiter is dropped
/// without ever polling its wait future. Conservation is checked before the
/// scenario and after the waiter drop.
#[tokio::test(flavor = "current_thread")]
async fn prove_it_conservation_immediate_handoff_drop() {
    let seed = probe_seed();
    println!("PROBE_SEED seed={seed}");
    let mut rng = Rng::new(seed);

    let runs = 100usize;
    let mut rows = 0usize;
    let mut created_total: u64 = 0;

    for run in 1..=runs {
        let max = 1 + rng.range(3); // 1..=3
        let idle_count = 1 + rng.range(max); // 1..=max
        let pool = new_pool(max);
        pool.lock().online = true;

        let mut created: u64 = 0;
        let closed: u64 = 0;
        let active: u64 = 0;
        for _ in 0..idle_count {
            inject_server(&pool);
            created += 1;
        }

        // Before the waiter-drop scenario: all created servers are idle.
        let before = pool.state();
        check_conservation(
            "immediate_handoff_drop",
            "before",
            run,
            created,
            active,
            closed,
            before.checked_out,
            before.idle,
            before.total,
        );
        rows += 1;

        let request = Request::unrouted(FrontendPid::new());
        let waiting = Waiting::new(pool.clone(), &request).expect("enqueue checkout");
        let handoff = pool.state();
        if handoff.checked_out != 1 || handoff.waiting != 0 {
            let leak = (handoff.checked_out as u64).abs_diff(1).max(1).max(handoff.waiting as u64);
            println!(
                "LEAK_COUNTER n={} source=immediate_handoff_state run={} checked_out={} waiting={}",
                leak, run, handoff.checked_out, handoff.waiting
            );
            panic!(
                "INVARIANT VIOLATED: immediate handoff run {run} expected checked_out=1 waiting=0 got checked_out={} waiting={}",
                handoff.checked_out, handoff.waiting
            );
        }

        // Drop the waiter without polling its wait future (immediate drop).
        drop(waiting);

        // After the waiter-drop scenario: all created servers must be idle.
        let after = pool.state();
        check_conservation(
            "immediate_handoff_drop",
            "after",
            run,
            created,
            active,
            closed,
            after.checked_out,
            after.idle,
            after.total,
        );
        rows += 1;
        created_total += created;
    }

    println!("CONSERVATION_RUNS {runs}");
    println!("CONSERVATION_ROWS {rows}");
    println!("CONSERVATION_CREATED_TOTAL {created_total}");
    println!("CONSERVATION_LEAK_COUNTER n=0");
}

/// In-process negative-control fixture: deliberately leak one taken server
/// (never checked back in, no live client Guard). The conservation predicate
/// `created == active + idle + closed` must evaluate false (1 != 0 + 0 + 0).
/// This proves the oracle predicate is not vacuous.
#[tokio::test(flavor = "current_thread")]
async fn prove_it_oracle_negative_control() {
    let seed = probe_seed();
    println!("PROBE_SEED seed={seed}");

    let pool = new_pool(1);
    pool.lock().online = true;
    inject_server(&pool);
    let created: u64 = 1;
    let active: u64 = 0;
    let closed: u64 = 0;

    let leaked = pool
        .lock()
        .take(&Request::default())
        .expect("take mock server")
        .expect("mock server available");
    // Deliberately leak the taken server: keep it checked out of the pool
    // while no client holds it and it is never checked back in.
    std::mem::forget(leaked);

    let state = pool.state();
    let idle = state.idle as u64;
    let rhs = active + idle + closed;
    let detected = created != rhs && state.checked_out == 1;

    println!(
        "NEGATIVE_CONTROL created={} active={} idle={} closed={} checked_out={}",
        created, active, idle, closed, state.checked_out
    );
    if !detected {
        panic!(
            "NEGATIVE_CONTROL_ORACLE_VACUOUS created={} active={} idle={} closed={} checked_out={} detected={}",
            created, active, idle, closed, state.checked_out, detected
        );
    }
    println!(
        "NEGATIVE_CONTROL_ORACLE_TRIGGERED leak_counter={}",
        created.saturating_sub(rhs)
    );
}
