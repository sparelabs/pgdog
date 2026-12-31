//! Temporary prove-it probe for the zero-cloud guarded cancellation check-in
//! experiment. Injected as `pool::prove_it_zero_cloud_probe` and restored on
//! exit. All backend servers are in-process `Server::default()` mocks.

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

/// 1000 seeded occupy/release operations over an in-process mock pool.
/// Oracle: created == active + idle + closed, |Taken| == active, and zero drift.
#[tokio::test(flavor = "current_thread")]
async fn prove_it_oracle_1000_occupy_release() {
    let seed = probe_seed();
    println!("PROBE_SEED seed={seed}");

    let mut rng = Rng::new(seed);
    let max = 4 + rng.range(5); // 4..=8
    let pool = new_pool(max);
    pool.lock().online = true;

    let mut created: u64 = 0;
    let closed: u64 = 0;
    let mut guards: Vec<Guard> = Vec::new();
    let mut conservation_ok: usize = 0;
    let mut taken_ok: usize = 0;
    let mut drift_abs_sum: i64 = 0;
    let mut occupy_count: usize = 0;
    let mut release_count: usize = 0;

    for trial in 1..=1000usize {
        let occupy = if guards.is_empty() {
            true
        } else if guards.len() >= max {
            false
        } else {
            rng.range(2) == 0
        };

        let op;
        if occupy {
            if pool.state().idle == 0 && created < max as u64 {
                pool.lock().put(Box::new(Server::default()), Instant::now());
                created += 1;
            }
            if pool.state().idle > 0 {
                let request = Request::unrouted(FrontendPid::new());
                let server = pool
                    .lock()
                    .take(&request)
                    .expect("mock take result")
                    .expect("mock idle server available");
                guards.push(Guard::new(pool.clone(), server, Instant::now()));
                occupy_count += 1;
                op = "occupy";
            } else {
                // Pool is at max with no idle server; release instead.
                let idx = rng.range(guards.len());
                let guard = guards.swap_remove(idx);
                drop(guard);
                release_count += 1;
                op = "release";
            }
        } else {
            let idx = rng.range(guards.len());
            let guard = guards.swap_remove(idx);
            drop(guard);
            release_count += 1;
            op = "release";
        }

        let state = pool.state();
        let active = guards.len() as u64;
        let idle = state.idle as u64;
        let taken = pool.lock().checked_out() as u64;
        let expected_total = created - closed;
        let total = state.total as u64;
        let drift = total as i64 - expected_total as i64;
        drift_abs_sum += drift.abs();

        println!(
            "ORACLE_ROW trial={} op={} created={} active={} idle={} closed={} taken={} total={} drift={}",
            trial, op, created, active, idle, closed, taken, total, drift
        );

        let conservation = created == active + idle + closed;
        let taken_match = taken == active && state.checked_out as u64 == active;
        let drift_match = drift == 0 && total == expected_total;

        if !conservation || !taken_match || !drift_match {
            let lhs = created as i64;
            let rhs = (active + idle + closed) as i64;
            let leak = lhs.abs_diff(rhs)
                + taken.abs_diff(active)
                + state.checked_out.abs_diff(active as usize) as u64
                + drift.unsigned_abs()
                + 1;
            println!(
                "ORACLE_LEAK_COUNTER n={} trial={} created={} active={} idle={} closed={} taken={} checked_out={} total={} drift={}",
                leak,
                trial,
                created,
                active,
                idle,
                closed,
                taken,
                state.checked_out,
                total,
                drift
            );
            panic!(
                "INVARIANT VIOLATED: occupy/release oracle failed trial={trial} created={created} active={active} idle={idle} closed={closed} taken={taken} state_checked_out={} total={total} drift={drift}",
                state.checked_out
            );
        }

        conservation_ok += 1;
        if taken_match {
            taken_ok += 1;
        }
    }

    let final_state = pool.state();
    let final_drift = final_state.total as i64 - (created - closed) as i64;
    if final_drift != 0 {
        println!(
            "ORACLE_LEAK_COUNTER n={} phase=final created={} closed={} total={} drift={}",
            final_drift.unsigned_abs().max(1),
            created,
            closed,
            final_state.total,
            final_drift
        );
        panic!(
            "INVARIANT VIOLATED: final occupy/release drift={final_drift} created={created} closed={closed} total={}",
            final_state.total
        );
    }

    println!("ORACLE_TRIALS 1000");
    println!("ORACLE_CONSERVATION_OK {conservation_ok}");
    println!("ORACLE_TAKEN_OK {taken_ok}");
    println!("ORACLE_DRIFT {drift_abs_sum}");
    println!("ORACLE_LEAK_COUNTER n=0");
    println!("ORACLE_OCCUPY {occupy_count}");
    println!("ORACLE_RELEASE {release_count}");
}

async fn poll_traces_and_max1_state(seed: u64, enforce: bool) {
    let pool = new_pool(1);
    pool.lock().online = true;

    let holder = {
        let mut inner = pool.lock();
        inner.put(Box::new(Server::default()), Instant::now());
        let server = inner
            .take(&Request::default())
            .expect("take mock server")
            .expect("mock server available");
        Guard::new(pool.clone(), server, Instant::now())
    };

    let state = pool.state();
    println!(
        "POLL_TRACE seed={seed} stage=holder_occupied checked_out={} idle={} waiting={}",
        state.checked_out, state.idle, state.waiting
    );

    let request = Request::unrouted(FrontendPid::new());
    let mut waiting = Waiting::new(pool.clone(), &request).expect("enqueue checkout");
    let mut receive = Box::pin(waiting.wait());
    let pending = futures::poll!(receive.as_mut()).is_pending();
    let state = pool.state();
    println!(
        "POLL_TRACE seed={seed} stage=waiter_pending pending={} checked_out={} idle={} waiting={}",
        pending, state.checked_out, state.idle, state.waiting
    );
    if !pending {
        println!("LEAK_COUNTER n=1 seed={seed} stage=waiter_pending pending=0");
        panic!("INVARIANT VIOLATED: waiter future was not pending before hand-off");
    }

    drop(holder);
    let state = pool.state();
    println!(
        "POLL_TRACE seed={seed} stage=after_handoff checked_out={} idle={} waiting={}",
        state.checked_out, state.idle, state.waiting
    );

    drop(receive);
    let state = pool.state();
    println!(
        "POLL_TRACE seed={seed} stage=after_future_drop checked_out={} idle={} waiting={}",
        state.checked_out, state.idle, state.waiting
    );

    drop(waiting);
    let state = pool.state();
    println!(
        "POLL_TRACE seed={seed} stage=after_waiting_drop checked_out={} idle={} waiting={}",
        state.checked_out, state.idle, state.waiting
    );
    println!(
        "MAX1_RUN_STATE seed={seed} checked_out={} idle={}",
        state.checked_out, state.idle
    );

    if state.checked_out != 0 || state.idle != 1 {
        let leak = state.checked_out.abs_diff(0) as u64
            + state.idle.abs_diff(1) as u64
            + state.waiting as u64;
        println!(
            "LEAK_COUNTER n={} seed={seed} checked_out={} idle={} waiting={}",
            leak.max(1),
            state.checked_out,
            state.idle,
            state.waiting
        );
        if enforce {
            panic!(
                "INVARIANT VIOLATED: dropped waiter max=1 state checked_out={} idle={} waiting={}",
                state.checked_out, state.idle, state.waiting
            );
        }
    }
}

/// One max=1 dropped-assigned-waiter harness run with poll traces.
#[tokio::test(flavor = "current_thread")]
async fn prove_it_dropped_future_max1_state() {
    let seed = probe_seed();
    println!("PROBE_SEED seed={seed}");
    poll_traces_and_max1_state(seed, true).await;
}

/// Same scenario, also usable as the negative-control oracle on the reverted
/// build; it emits a non-zero LEAK_COUNTER and fails when check-in is absent.
#[tokio::test(flavor = "current_thread")]
async fn prove_it_negative_control_dropped_future_oracle() {
    let seed = probe_seed();
    println!("PROBE_SEED seed={seed}");
    poll_traces_and_max1_state(seed, true).await;
}
