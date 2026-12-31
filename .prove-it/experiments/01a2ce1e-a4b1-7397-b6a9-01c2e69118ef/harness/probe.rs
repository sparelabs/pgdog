//! prove-it M1.2 conservation probe (injected by harness; removed on exit).
//! Harness-side read-only oracle over mock (in-process) servers.
use std::future::Future;
use std::pin::Pin;

use tokio::time::Instant;

use super::{Error, Guard, Pool, Request, Waiting};
use crate::backend::Server;
use crate::backend::pool::{Address, Config, PoolConfig};
use crate::net::messages::FrontendPid;

type WaitFut = Pin<Box<dyn Future<Output = Result<(Guard, Instant), Error>>>>;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E3779B97F4A7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

fn seed() -> u64 {
    std::env::var("PROVE_IT_TRIAL_SEED")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0)
}

fn mock_pool(max: usize) -> Pool {
    let pool = Pool::new(&PoolConfig {
        address: Address::new_test(),
        config: Config {
            max,
            min: 0,
            ..Config::default()
        },
    });
    pool.lock().online = true;
    pool
}

fn waiter(pool: &Pool) -> WaitFut {
    let pool = pool.clone();
    Box::pin(async move {
        let request = Request::unrouted(FrontendPid::new());
        let mut w = Waiting::new(pool, &request)?;
        w.wait().await
    })
}

struct Snap {
    created: usize,
    active: usize,
    idle: usize,
    closed: usize,
    taken: usize,
    waiting: usize,
}

/// Read-only snapshot: active = guards held + assigned-but-unreceived waiters.
fn snap(pool: &Pool, created: usize, held: usize, pending: usize) -> Snap {
    let g = pool.lock();
    let taken = g.checked_out();
    let idle = g.idle();
    let waiting = g.waiting.len();
    drop(g);
    let assigned = pending.saturating_sub(waiting);
    let active = held + assigned;
    let closed = created as i64 - (taken + idle) as i64;
    Snap {
        created,
        active,
        idle,
        closed: closed.max(0) as usize,
        taken,
        waiting,
    }
}

fn check(trial: usize, step: &str, s: &Snap, quiescent: bool) -> Result<(), String> {
    let drift = s.created as i64 - (s.active + s.idle + s.closed) as i64;
    let leak = s.taken as i64 - s.active as i64;
    let bad_closed = s.closed != 0; // mock servers are never closed by the pool
    let bad_q = quiescent && (s.taken != 0 || s.waiting != 0 || s.idle != s.created);
    if drift != 0 || leak != 0 || bad_closed || bad_q {
        return Err(format!(
            "INVARIANT VIOLATED: conservation trial={} step={} created={} active={} idle={} closed={} taken={} waiting={} drift={} leak_counter={}",
            trial, step, s.created, s.active, s.idle, s.closed, s.taken, s.waiting, drift,
            (s.taken + s.closed) as i64 - s.active as i64
        ));
    }
    Ok(())
}

#[tokio::test]
async fn prove_it_m12_conservation_1000_trials() {
    let base = seed();
    let mut rng = Rng(base);
    let trials = 1000usize;
    let mut ops_total = 0usize;
    let mut cancels_after_assign = 0usize;
    let mut failures: Vec<String> = Vec::new();
    for trial in 0..trials {
        let max = 1 + rng.below(4);
        let pool = mock_pool(max);
        let created = 1 + rng.below(max);
        for _ in 0..created {
            pool.lock().put(Box::new(Server::default()), Instant::now());
        }
        let mut held: Vec<Guard> = Vec::new();
        let mut pending: Vec<WaitFut> = Vec::new();
        let steps = 5 + rng.below(30);
        let mut err: Option<String> = None;
        for step in 0..steps {
            ops_total += 1;
            let op = rng.below(4);
            let label;
            match op {
                0 => {
                    label = "occupy";
                    let mut f = waiter(&pool);
                    match futures::poll!(f.as_mut()) {
                        std::task::Poll::Ready(Ok((g, _))) => held.push(g),
                        std::task::Poll::Ready(Err(e)) => {
                            err = Some(format!("unexpected checkout error {:?}", e));
                        }
                        std::task::Poll::Pending => pending.push(f),
                    }
                }
                1 if !held.is_empty() => {
                    label = "release";
                    let i = rng.below(held.len());
                    drop(held.swap_remove(i));
                }
                2 if !pending.is_empty() => {
                    label = "cancel";
                    let i = rng.below(pending.len());
                    let waiting_before = pool.lock().waiting.len();
                    if waiting_before < pending.len() {
                        cancels_after_assign += 1;
                    }
                    drop(pending.swap_remove(i));
                }
                3 if !pending.is_empty() => {
                    label = "poll";
                    let i = rng.below(pending.len());
                    match futures::poll!(pending[i].as_mut()) {
                        std::task::Poll::Ready(Ok((g, _))) => {
                            drop(pending.swap_remove(i));
                            held.push(g);
                        }
                        std::task::Poll::Ready(Err(e)) => {
                            drop(pending.swap_remove(i));
                            err = Some(format!("unexpected wait error {:?}", e));
                        }
                        std::task::Poll::Pending => {}
                    }
                }
                _ => {
                    label = "noop";
                }
            }
            if err.is_some() {
                break;
            }
            let s = snap(&pool, created, held.len(), pending.len());
            if let Err(e) = check(trial, &format!("{}#{}", label, step), &s, false) {
                err = Some(e);
                break;
            }
        }
        // Quiescence: cancel every outstanding waiter, then release every guard.
        pending.clear();
        held.clear();
        if err.is_none() {
            let s = snap(&pool, created, 0, 0);
            if let Err(e) = check(trial, "quiescence", &s, true) {
                err = Some(e);
            }
        }
        if let Some(e) = err {
            failures.push(e);
        }
    }
    println!(
        "PROVE_IT_ORACLE trials={} ops={} cancels_after_assign={} failures={} seed={}",
        trials,
        ops_total,
        cancels_after_assign,
        failures.len(),
        base
    );
    if let Some(first) = failures.first() {
        panic!("{} (total failing trials: {})", first, failures.len());
    }
}

#[tokio::test]
async fn prove_it_m12_max1_drop_100_runs() {
    let runs = 100usize;
    let mut ok = 0usize;
    for run in 0..runs {
        let pool = mock_pool(1);
        let holder = {
            let mut inner = pool.lock();
            inner.put(Box::new(Server::default()), Instant::now());
            let server = inner
                .take(&Request::default())
                .expect("take mock server")
                .expect("mock server available");
            Guard::new(pool.clone(), server, Instant::now())
        };
        let request = Request::unrouted(FrontendPid::new());
        let mut waiting = Waiting::new(pool.clone(), &request).expect("enqueue");
        {
            let mut receive = Box::pin(waiting.wait());
            assert!(futures::poll!(receive.as_mut()).is_pending());
            drop(holder);
            let st = pool.state();
            assert_eq!(st.checked_out, 1, "setup: server should be assigned to waiter");
            assert_eq!(st.waiting, 0, "setup: waiter should be dequeued");
            drop(receive);
        }
        drop(waiting);
        let st = pool.state();
        if st.checked_out != 0 || st.idle != 1 {
            panic!(
                "INVARIANT VIOLATED: max1 run={} checked_out={} idle={} (expected 0/1) leak_counter={}",
                run, st.checked_out, st.idle, st.checked_out
            );
        }
        ok += 1;
    }
    println!("PROVE_IT_MAX1 runs={} ok={}", runs, ok);
    assert_eq!(ok, runs);
}
