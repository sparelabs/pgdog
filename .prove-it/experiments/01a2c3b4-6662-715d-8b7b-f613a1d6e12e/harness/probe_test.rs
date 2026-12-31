//! Temporary prove-it reference/oracle probe injected into
//! pgdog/src/backend/pool/mod.rs only after the pre-instrumentation primary
//! test result has been captured.
//! Restored on exit by harness/run.py and harness/run.sh.
//!
//! Requirements exercised:
//!  - ppw-a1 / pgdog-cancellation-checks-in-assigned-server.
//!  - Goal conditions: 1000 randomized occupy/release conservation trials on
//!    mock servers (created == active + idle + closed, |Taken| == active,
//!    zero drift) and 100/100 max=1 dropped-waiter-future check-in runs.
//! Zero network: mock Address::new_test() and in-process Server::default().

use tokio::time::Instant;

use crate::backend::pool::waiting::Waiting;
use crate::backend::pool::{Address, Config, Guard, Pool, PoolConfig, Request};
use crate::backend::Server;
use crate::net::messages::FrontendPid;
use crate::state::State;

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
    pool.lock()
        .put(Box::new(Server::default()), Instant::now());
}

fn take_guard(pool: &Pool) -> Option<Guard> {
    let mut inner = pool.lock();
    match inner.take(&Request::default()) {
        Ok(Some(server)) => Some(Guard::new(pool.clone(), server, Instant::now())),
        Ok(None) => None,
        Err(err) => panic!("SETUP FAILED: pool take failed: {err}"),
    }
}

fn close_idle(pool: &Pool) -> bool {
    let Some(mut guard) = take_guard(pool) else {
        return false;
    };
    guard.stats_mut().state(State::ForceClose);
    drop(guard);
    true
}

/// 1000 randomized occupy/release/close trials on mock in-process servers.
/// Every step checks conservation:
///   created == active + idle + closed   and   |Taken| == active
/// where active is the oracle's count of live checkouts and |Taken| is
/// pool.state().checked_out.
#[tokio::test(flavor = "current_thread")]
async fn prove_it_oracle_conservation_1000() {
    let seed = probe_seed();
    println!("PROBE_SEED seed={seed}");

    let mut rng = Rng::new(seed);
    let trials = 1000usize;
    let mut total_created: u64 = 0;
    let mut total_closed: u64 = 0;
    let mut total_checks: u64 = 0;
    let mut total_drift: u64 = 0;
    let mut leak_counter: u64 = 0;

    for trial in 1..=trials {
        let max = 1 + rng.range(3); // 1..=3
        let pool = new_pool(max);
        pool.lock().online = true;

        let mut created: u64 = 0;
        let mut closed: u64 = 0;
        let mut holders: Vec<Guard> = Vec::new();
        let steps = 2 + rng.range(6);

        for _step in 0..steps {
            match rng.range(5) {
                0 | 1 => {
                    // Occupy: ensure one mock server then take it.
                    if holders.len() < max {
                        if pool.lock().idle() == 0 {
                            inject_server(&pool);
                            created += 1;
                        }
                        if let Some(guard) = take_guard(&pool) {
                            holders.push(guard);
                        }
                    }
                }
                2 => {
                    // Release.
                    if let Some(guard) = holders.pop() {
                        drop(guard);
                    }
                }
                3 => {
                    // Close: mark a mock server error so check-in discards it.
                    if pool.lock().idle() > 0 {
                        if close_idle(&pool) {
                            closed += 1;
                        }
                    } else if let Some(mut guard) = holders.pop() {
                        guard.stats_mut().state(State::ForceClose);
                        drop(guard);
                        closed += 1;
                    }
                }
                _ => {
                    // Add an idle mock server while below max.
                    if pool.lock().total() < max {
                        inject_server(&pool);
                        created += 1;
                    }
                }
            }

            let state = pool.state();
            let taken = state.checked_out as u64;
            let idle = state.idle as u64;
            let active = holders.len() as u64;
            let rhs = active + idle + closed;
            total_checks += 1;

            if taken != active || created != rhs {
                let drift = taken.abs_diff(active) + created.abs_diff(rhs);
                let leak = (taken.saturating_sub(active))
                    .max(created.saturating_sub(rhs))
                    .max(1);
                total_drift += drift;
                leak_counter += leak;
                println!(
                    "LEAK_COUNTER n={} trial={} check={} taken={} active={} created={} idle={} closed={}",
                    leak, trial, total_checks, taken, active, created, idle, closed
                );
                panic!(
                    "INVARIANT VIOLATED: pool conservation drift trial={} taken={} active={} created={} idle={} closed={}",
                    trial, taken, active, created, idle, closed
                );
            }
        }

        // Drain this trial: release holders, then error-close every idle server.
        while let Some(guard) = holders.pop() {
            drop(guard);
        }
        loop {
            if pool.state().idle == 0 {
                break;
            }
            if !close_idle(&pool) {
                break;
            }
            closed += 1;
        }
        let state = pool.state();
        let taken = state.checked_out as u64;
        let idle = state.idle as u64;
        total_checks += 1;
        if taken != 0 || created != idle + closed {
            let leak = taken.max(created.saturating_sub(idle + closed)).max(1);
            total_drift += leak;
            leak_counter += leak;
            println!(
                "LEAK_COUNTER n={} trial={} drain=1 taken={} created={} idle={} closed={}",
                leak, trial, taken, created, idle, closed
            );
            panic!(
                "INVARIANT VIOLATED: oracle drain drift trial={} taken={} created={} idle={} closed={}",
                trial, taken, created, idle, closed
            );
        }
        total_created += created;
        total_closed += closed;
    }

    println!("ORACLE_TRIALS {trials}");
    println!("ORACLE_CHECKS {total_checks}");
    println!("ORACLE_DRIFT {total_drift}");
    println!(
        "ORACLE_CONSERVATION created={} active=0 idle=0 closed={}",
        total_created, total_closed
    );
    println!("ORACLE_LEAK_COUNTER n={leak_counter}");
    if total_drift != 0 || total_created != total_closed {
        println!("LEAK_COUNTER n={}", total_drift.max(1));
        panic!(
            "INVARIANT VIOLATED: oracle drift={} created={} closed={}",
            total_drift, total_created, total_closed
        );
    }
}

/// 100/100 max=1 runs: after the assigned server's waiter future is dropped,
/// observed state must be checked_out == 0 and idle == 1.
#[tokio::test(flavor = "current_thread")]
async fn prove_it_drop_100_max1() {
    let seed = probe_seed();
    println!("PROBE_SEED seed={seed}");

    let runs = 100usize;
    let mut ok = 0usize;
    let mut leak_counter: u64 = 0;
    let mut traces: Vec<String> = Vec::new();

    for run in 1..=runs {
        let pool = new_pool(1);
        let holder = {
            let mut inner = pool.lock();
            inner.online = true;
            inner.put(Box::new(Server::default()), Instant::now());
            let server = inner
                .take(&Request::default())
                .expect("take mock server")
                .expect("mock server available");
            Guard::new(pool.clone(), server, Instant::now())
        };

        let request = Request::unrouted(FrontendPid::new());
        let mut waiting = Waiting::new(pool.clone(), &request).expect("enqueue checkout");
        let mut receive = Box::pin(waiting.wait());
        let pending = futures::poll!(receive.as_mut()).is_pending();
        if !pending {
            leak_counter += 1;
            println!("LEAK_COUNTER n=1 source=poll_not_pending run={run}");
            panic!("INVARIANT VIOLATED: drop run {run} waiter was not pending before release");
        }

        drop(holder);
        let handoff = pool.state();
        let handoff_checked_out = handoff.checked_out;
        let handoff_waiting = handoff.waiting;

        // Drop the awaiting future after assignment but before its next poll,
        // then drop the Waiting handle (FORCE_RELOAD cancellation path).
        drop(receive);
        drop(waiting);

        let state = pool.state();
        let total = pool.lock().total();
        let good =
            state.checked_out == 0 && state.idle == 1 && total == 1 && state.waiting == 0;
        if good {
            ok += 1;
            traces.push(format!(
                "POLL_TRACE run={run} poll_before_drop=pending checked_out_handoff={handoff_checked_out} waiting_handoff={handoff_waiting} checked_out_drop={} idle_drop={} total_drop={total}",
                state.checked_out, state.idle
            ));
        } else {
            let leak = state
                .checked_out
                .saturating_add(total.saturating_sub(state.idle + state.checked_out))
                .max(1) as u64;
            leak_counter += leak;
            println!(
                "LEAK_COUNTER n={leak} source=drop_run run={run} checked_out={} idle={} total={total} waiting={}",
                state.checked_out, state.idle, state.waiting
            );
            panic!(
                "INVARIANT VIOLATED: drop run {run} expected checked_out=0 idle=1 total=1 got checked_out={} idle={} total={total} waiting={}",
                state.checked_out, state.idle, state.waiting
            );
        }
    }

    for trace in traces {
        println!("{trace}");
    }
    println!("DROP_RUNS {runs}");
    println!("DROP_OK {ok}/{runs} checked_out=0 idle=1");
    println!("DROP_LEAK_COUNTER n={leak_counter}");
}

/// 100/100 max=1 runs that isolate `WaitCancellationGuard::drop` from
/// `Waiting::drop`: after hand-off, drop ONLY the pinned `wait()` future while
/// keeping the `Waiting` handle alive, and require immediate check-in
/// (`checked_out == 0, idle == 1`) before `Waiting` is ever dropped.  This
/// kills mutants that invert the cancellation-guard `armed` condition, since
/// keeping `Waiting` alive prevents `Waiting::drop` from masking the leak.
#[tokio::test(flavor = "current_thread")]
async fn prove_it_wait_future_only_drop_100() {
    let seed = probe_seed();
    println!("PROBE_SEED seed={seed}");

    let runs = 100usize;
    let mut ok = 0usize;
    let mut leak_counter: u64 = 0;
    let mut traces: Vec<String> = Vec::new();

    for run in 1..=runs {
        let pool = new_pool(1);
        let holder = {
            let mut inner = pool.lock();
            inner.online = true;
            inner.put(Box::new(Server::default()), Instant::now());
            let server = inner
                .take(&Request::default())
                .expect("take mock server")
                .expect("mock server available");
            Guard::new(pool.clone(), server, Instant::now())
        };

        let request = Request::unrouted(FrontendPid::new());
        let mut waiting = Waiting::new(pool.clone(), &request).expect("enqueue checkout");
        let mut receive = Box::pin(waiting.wait());
        let pending = futures::poll!(receive.as_mut()).is_pending();
        if !pending {
            leak_counter += 1;
            println!("LEAK_COUNTER n=1 source=wait_future_poll_not_pending run={run}");
            panic!(
                "INVARIANT VIOLATED: wait-future-only run {run} waiter was not pending before release"
            );
        }

        drop(holder);
        let handoff = pool.state();
        let handoff_checked_out = handoff.checked_out;
        let handoff_waiting = handoff.waiting;

        // Drop ONLY the waiting future after assignment, keeping `Waiting`
        // alive.  Reclamation here must come from WaitCancellationGuard::drop.
        drop(receive);

        let after_future = pool.state();
        let after_future_total = pool.lock().total();
        let good = after_future.checked_out == 0
            && after_future.idle == 1
            && after_future_total == 1
            && after_future.waiting == 0;
        if !good {
            let leak = after_future
                .checked_out
                .saturating_add(
                    after_future_total
                        .saturating_sub(after_future.idle + after_future.checked_out),
                )
                .max(1) as u64;
            leak_counter += leak;
            println!(
                "LEAK_COUNTER n={leak} source=wait_future_only_drop run={run} checked_out={} idle={} total={after_future_total} waiting={}",
                after_future.checked_out, after_future.idle, after_future.waiting
            );
            panic!(
                "INVARIANT VIOLATED: wait-future-only drop run {run} expected checked_out=0 idle=1 total=1 waiting=0 immediately after future drop, got checked_out={} idle={} total={after_future_total} waiting={}",
                after_future.checked_out, after_future.idle, after_future.waiting
            );
        }

        // Dropping the now-disarmed `Waiting` must not double check in.
        drop(waiting);
        let final_state = pool.state();
        let final_total = pool.lock().total();
        if final_state.checked_out != 0
            || final_state.idle != 1
            || final_total != 1
            || final_state.waiting != 0
        {
            let leak = final_state
                .checked_out
                .saturating_add(
                    final_total.saturating_sub(final_state.idle + final_state.checked_out),
                )
                .max(1) as u64;
            leak_counter += leak;
            println!(
                "LEAK_COUNTER n={leak} source=wait_future_after_waiting_drop run={run} checked_out={} idle={} total={final_total} waiting={}",
                final_state.checked_out, final_state.idle, final_state.waiting
            );
            panic!(
                "INVARIANT VIOLATED: wait-future-only run {run} after dropping Waiting expected checked_out=0 idle=1 total=1 waiting=0, got checked_out={} idle={} total={final_total} waiting={}",
                final_state.checked_out, final_state.idle, final_state.waiting
            );
        }

        ok += 1;
        traces.push(format!(
            "WAIT_FUTURE_TRACE run={run} poll_before_drop=pending checked_out_handoff={handoff_checked_out} waiting_handoff={handoff_waiting} checked_out_future_drop={} idle_future_drop={} total_future_drop={after_future_total} checked_out_after_waiting_drop={} idle_after_waiting_drop={} total_after_waiting_drop={final_total}",
            after_future.checked_out,
            after_future.idle,
            final_state.checked_out,
            final_state.idle
        ));
    }

    for trace in traces {
        println!("{trace}");
    }
    println!("WAIT_FUTURE_RUNS {runs}");
    println!("WAIT_FUTURE_OK {ok}/{runs} checked_out=0 idle=1");
    println!("WAIT_FUTURE_LEAK_COUNTER n={leak_counter}");
}
