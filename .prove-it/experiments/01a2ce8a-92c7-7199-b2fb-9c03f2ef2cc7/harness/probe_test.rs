// TEMPORARY prove-it probe (injected as a child module of waiting.rs).
// Tests Goal 01a2ce4a-5238-70cd-9b59-a30ef9480eb0 / requirement
// pgdog-cancellation-checks-in-assigned-server / world model ppw-a1.
// All servers are in-process mock servers; no network is used.

use std::sync::{Arc, Barrier, Mutex};
use std::time::Duration;

use super::*;
use crate::backend::pool::{Address, Config, PoolConfig};
use crate::net::messages::FrontendPid;
use tokio::sync::oneshot::{Receiver, channel};
use tokio::time::{Duration as TokioDuration, Instant as TokioInstant};

fn seed() -> u64 {
    let s = std::env::var("PROVE_IT_TRIAL_SEED")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    println!("PROBE_SEED seed={}", s);
    s
}

fn mock_pool() -> Pool {
    let pool = Pool::new(&PoolConfig {
        address: Address::new_test(),
        config: Config {
            max: 1,
            min: 0,
            ..Config::default()
        },
    });
    pool.lock().online = true;
    pool
}

fn race_spin(seed: u64, idx: u64) -> usize {
    let mixed = seed
        .wrapping_add(idx)
        .wrapping_mul(6_364_136_223_846_793_005)
        .rotate_left(17);
    ((mixed >> 33) % 4) as usize
}

fn sender_closed<T>(rx: &mut Receiver<T>) -> bool {
    match rx.try_recv() {
        Ok(_) => false,
        Err(e) => format!("{:?}", e).to_lowercase().contains("closed"),
    }
}

/// The assigned server must be reclaimed when the `wait` future is dropped
/// while its owning `Waiting` value is still alive. This directly exercises
/// `WaitCancellationGuard::drop`; dropping `Waiting` afterwards must not
/// double check the server in.
#[tokio::test]
async fn prove_it_wait_future_drop_reclaims_while_waiting_alive() {
    let s = seed();
    let iterations = 100usize;
    let mut ok = 0usize;

    for i in 0..iterations {
        let pool = mock_pool();
        let request = Request::unrouted(FrontendPid::new());
        let mut waiting = Waiting::new(pool.clone(), &request).expect("enqueue waiter");
        let mut wait = Box::pin(waiting.wait());
        assert!(
            futures::poll!(wait.as_mut()).is_pending(),
            "INVARIANT VIOLATED: fresh waiter did not pend before hand-off"
        );
        {
            let mut inner = pool.lock();
            inner.put(Box::new(Server::default()), TokioInstant::now());
            assert_eq!(
                inner.checked_out(),
                1,
                "INVARIANT VIOLATED: hand-off did not check the server out to the waiter"
            );
        }
        for _ in 0..race_spin(s, i as u64) {
            std::thread::yield_now();
        }
        // Drop ONLY the wait future; `waiting` stays alive so Waiting::drop
        // cannot mask a broken WaitCancellationGuard.
        drop(wait);
        let st = pool.state();
        if st.checked_out != 0 || st.idle != 1 || st.waiting != 0 || st.total != 1 {
            println!(
                "WAIT_FUTURE_DROP_FAIL iteration={} checked_out={} idle={} waiting={} total={}",
                i, st.checked_out, st.idle, st.waiting, st.total
            );
            assert_eq!(
                st.checked_out, 0,
                "INVARIANT VIOLATED: dropping wait future with Waiting alive left assigned server checked out (iteration {})",
                i
            );
            assert_eq!(
                st.idle, 1,
                "INVARIANT VIOLATED: cancelled waiter server was not returned to idle (iteration {})",
                i
            );
            assert_eq!(
                st.waiting, 0,
                "INVARIANT VIOLATED: cancelled waiter remained queued (iteration {})",
                i
            );
            assert_eq!(
                st.total, 1,
                "INVARIANT VIOLATED: pool conservation broken on cancellation (iteration {})",
                i
            );
        }
        // Now dropping the still-live Waiting must be a no-op (no double
        // check-in, no extra idle slot).
        drop(waiting);
        let st2 = pool.state();
        if st2.checked_out != 0 || st2.idle != 1 || st2.waiting != 0 || st2.total != 1 {
            println!(
                "WAIT_FUTURE_DROP_DOUBLE_FAIL iteration={} checked_out={} idle={} waiting={} total={}",
                i, st2.checked_out, st2.idle, st2.waiting, st2.total
            );
            assert_eq!(
                st2.idle, 1,
                "INVARIANT VIOLATED: dropping Waiting after cancellation double checked-in or leaked a server (iteration {})",
                i
            );
            assert_eq!(
                st2.checked_out, 0,
                "INVARIANT VIOLATED: server stayed checked out after Waiting drop (iteration {})",
                i
            );
            assert_eq!(
                st2.total, 1,
                "INVARIANT VIOLATED: pool conservation broken after Waiting drop (iteration {})",
                i
            );
        }
        ok += 1;
    }

    // Immediate hand-off (idle server assigned inside Waiting::new) followed by
    // dropping Waiting must also return the server to idle exactly once.
    let immediate = 25usize;
    let mut immediate_ok = 0usize;
    for i in 0..immediate {
        let pool = mock_pool();
        pool.lock()
            .put(Box::new(Server::default()), TokioInstant::now());
        assert_eq!(
            pool.state().idle,
            1,
            "INVARIANT VIOLATED: setup server not idle"
        );
        let request = Request::unrouted(FrontendPid::new());
        let waiting = Waiting::new(pool.clone(), &request).expect("enqueue waiter");
        assert_eq!(
            pool.state().checked_out,
            1,
            "INVARIANT VIOLATED: immediate hand-off did not check server out (iteration {})",
            i
        );
        drop(waiting);
        let st = pool.state();
        if st.checked_out != 0 || st.idle != 1 || st.waiting != 0 || st.total != 1 {
            println!(
                "IMMEDIATE_DROP_FAIL iteration={} checked_out={} idle={} waiting={} total={}",
                i, st.checked_out, st.idle, st.waiting, st.total
            );
            assert_eq!(
                st.idle, 1,
                "INVARIANT VIOLATED: immediate hand-off drop leaked/double-checked-in server (iteration {})",
                i
            );
            assert_eq!(
                st.checked_out, 0,
                "INVARIANT VIOLATED: immediate hand-off server stayed checked out (iteration {})",
                i
            );
            assert_eq!(
                st.total, 1,
                "INVARIANT VIOLATED: immediate hand-off pool conservation broken (iteration {})",
                i
            );
        }
        immediate_ok += 1;
    }

    println!("WAIT_FUTURE_DROP_ITERATIONS {}", iterations);
    println!("WAIT_FUTURE_DROP_IMMEDIATE {}", immediate);
    println!("WAIT_FUTURE_DROP_OK {}", ok + immediate_ok);
}

/// Concurrent cancellation racing with `Inner::put` hand-off under the same
/// pool lock must conserve the server slot exactly once (no leak, no double
/// check-in). Runs both cancellation modes for 100 seeded races each.
#[tokio::test]
async fn prove_it_concurrent_cancel_put_conservation() {
    let s = seed();
    let per_mode = 100usize;
    let mut trials = 0usize;
    let mut leaks = 0usize;

    // Mode 1: drop the whole Waiting value racing with Inner::put.
    for i in 0..per_mode {
        let pool = mock_pool();
        let request = Request::unrouted(FrontendPid::new());
        let waiting = Waiting::new(pool.clone(), &request).expect("enqueue waiter");
        let barrier = Barrier::new(2);
        let p_put = pool.clone();
        let spin_cancel = race_spin(s, i as u64);
        let spin_put = race_spin(s, 10_000 + i as u64);
        std::thread::scope(|scope| {
            let bar = &barrier;
            let h_cancel = scope.spawn(move || {
                bar.wait();
                for _ in 0..spin_cancel {
                    std::thread::yield_now();
                }
                drop(waiting);
            });
            let h_put = scope.spawn(move || {
                bar.wait();
                for _ in 0..spin_put {
                    std::thread::yield_now();
                }
                let mut inner = p_put.lock();
                inner.put(Box::new(Server::default()), TokioInstant::now());
            });
            h_cancel.join().expect("cancel thread");
            h_put.join().expect("put thread");
        });
        trials += 1;
        let st = pool.state();
        if st.checked_out != 0 || st.idle != 1 || st.waiting != 0 || st.total != 1 {
            leaks += 1;
            println!(
                "RACE_MODE1_FAIL iteration={} checked_out={} idle={} waiting={} total={}",
                i, st.checked_out, st.idle, st.waiting, st.total
            );
        }
    }

    // Mode 2: drop ONLY the pending wait future (WaitCancellationGuard armed)
    // racing with Inner::put, keeping Waiting alive until after conservation is
    // observed.
    for i in 0..per_mode {
        let pool = mock_pool();
        let request = Request::unrouted(FrontendPid::new());
        let mut waiting = Waiting::new(pool.clone(), &request).expect("enqueue waiter");
        let mut wait = Box::pin(waiting.wait());
        assert!(
            futures::poll!(wait.as_mut()).is_pending(),
            "INVARIANT VIOLATED: waiter did not pend in concurrent mode 2"
        );
        let barrier = Barrier::new(2);
        let p_put = pool.clone();
        let spin_cancel = race_spin(s, 20_000 + i as u64);
        let spin_put = race_spin(s, 30_000 + i as u64);
        std::thread::scope(|scope| {
            let bar = &barrier;
            let h_put = scope.spawn(move || {
                bar.wait();
                for _ in 0..spin_put {
                    std::thread::yield_now();
                }
                let mut inner = p_put.lock();
                inner.put(Box::new(Server::default()), TokioInstant::now());
            });
            barrier.wait();
            for _ in 0..spin_cancel {
                std::thread::yield_now();
            }
            drop(wait);
            h_put.join().expect("put thread");
        });
        trials += 1;
        let st = pool.state();
        if st.checked_out != 0 || st.idle != 1 || st.waiting != 0 || st.total != 1 {
            leaks += 1;
            println!(
                "RACE_MODE2_FAIL iteration={} checked_out={} idle={} waiting={} total={}",
                i, st.checked_out, st.idle, st.waiting, st.total
            );
        }
        drop(waiting);
        let st2 = pool.state();
        if st2.checked_out != 0 || st2.idle != 1 || st2.waiting != 0 || st2.total != 1 {
            leaks += 1;
            println!(
                "RACE_MODE2_POST_DROP_FAIL iteration={} checked_out={} idle={} waiting={} total={}",
                i, st2.checked_out, st2.idle, st2.waiting, st2.total
            );
        }
    }

    println!("RACE_TRIALS {}", trials);
    println!("RACE_OK {}", trials - leaks);
    println!("RACE_LEAK_COUNTER n={}", leaks);
    assert_eq!(
        leaks, 0,
        "INVARIANT VIOLATED: concurrent cancellation/Inner::put leaked or double-checked-in a server"
    );
}

/// `remove_waiter` by FrontendPid must remove the intended waiter even with
/// duplicate or reused request IDs.
#[test]
fn prove_it_remove_waiter_identity_duplicate_reused() {
    let _s = seed();
    let id_a = FrontendPid::new();
    let id_b = FrontendPid::new();
    let id_c = FrontendPid::new();
    let id_missing = FrontendPid::new();
    let mut cases = 0usize;

    // Case 1: middle removal with three distinct PIDs removes exactly the
    // target and leaves the other senders live/in order.
    let pool = mock_pool();
    let (tx_a, mut rx_a) = channel::<Result<Box<Server>, Error>>();
    let (tx_b, mut rx_b) = channel::<Result<Box<Server>, Error>>();
    let (tx_c, mut rx_c) = channel::<Result<Box<Server>, Error>>();
    {
        let mut inner = pool.lock();
        inner.waiting.push_back(Waiter {
            request: Request::unrouted(id_a),
            tx: tx_a,
        });
        inner.waiting.push_back(Waiter {
            request: Request::unrouted(id_b),
            tx: tx_b,
        });
        inner.waiting.push_back(Waiter {
            request: Request::unrouted(id_c),
            tx: tx_c,
        });
        inner.remove_waiter(id_b);
        let ids: Vec<i32> = inner.waiting.iter().map(|w| w.request.id.pid()).collect();
        assert_eq!(
            ids,
            vec![id_a.pid(), id_c.pid()],
            "INVARIANT VIOLATED: remove_waiter did not remove the intended middle waiter"
        );
    }
    assert!(
        sender_closed(&mut rx_b),
        "INVARIANT VIOLATED: target waiter sender still live"
    );
    assert!(
        !sender_closed(&mut rx_a),
        "INVARIANT VIOLATED: earlier unrelated waiter was removed"
    );
    assert!(
        !sender_closed(&mut rx_c),
        "INVARIANT VIOLATED: later unrelated waiter was removed"
    );
    cases += 1;

    // Case 2: duplicate request IDs: each remove call removes exactly one
    // matching entry and never removes a distinct-ID waiter.
    let pool = mock_pool();
    let (tx_a1, mut rx_a1) = channel::<Result<Box<Server>, Error>>();
    let (tx_b1, mut rx_b1) = channel::<Result<Box<Server>, Error>>();
    let (tx_a2, mut rx_a2) = channel::<Result<Box<Server>, Error>>();
    {
        let mut inner = pool.lock();
        inner.waiting.push_back(Waiter {
            request: Request::unrouted(id_a),
            tx: tx_a1,
        });
        inner.waiting.push_back(Waiter {
            request: Request::unrouted(id_b),
            tx: tx_b1,
        });
        inner.waiting.push_back(Waiter {
            request: Request::unrouted(id_a),
            tx: tx_a2,
        });
        inner.remove_waiter(id_a);
        assert_eq!(
            inner.waiting.len(),
            2,
            "INVARIANT VIOLATED: duplicate-ID removal removed wrong count"
        );
        assert_eq!(
            inner
                .waiting
                .iter()
                .filter(|w| w.request.id == id_b)
                .count(),
            1,
            "INVARIANT VIOLATED: duplicate-ID removal removed unrelated waiter"
        );
        assert_eq!(
            inner
                .waiting
                .iter()
                .filter(|w| w.request.id == id_a)
                .count(),
            1,
            "INVARIANT VIOLATED: duplicate-ID removal removed both matching waiters"
        );
        inner.remove_waiter(id_a);
        assert_eq!(
            inner.waiting.len(),
            1,
            "INVARIANT VIOLATED: second duplicate-ID removal failed"
        );
        assert_eq!(
            inner.waiting[0].request.id, id_b,
            "INVARIANT VIOLATED: surviving waiter is wrong"
        );
    }
    let a_closed = sender_closed(&mut rx_a1) as u8 + sender_closed(&mut rx_a2) as u8;
    assert_eq!(
        a_closed, 2,
        "INVARIANT VIOLATED: duplicate-ID waiters not both removed across two calls"
    );
    assert!(
        !sender_closed(&mut rx_b1),
        "INVARIANT VIOLATED: distinct-ID waiter was closed"
    );
    cases += 1;

    // Case 3: reused request ID: after removal, a new waiter reusing the same
    // PID is the intended target and only it is removed.
    let pool = mock_pool();
    let (tx_old, mut rx_old) = channel::<Result<Box<Server>, Error>>();
    {
        let mut inner = pool.lock();
        inner.waiting.push_back(Waiter {
            request: Request::unrouted(id_a),
            tx: tx_old,
        });
        inner.remove_waiter(id_a);
        assert!(
            inner.waiting.is_empty(),
            "INVARIANT VIOLATED: old reused-ID waiter not removed"
        );
    }
    assert!(
        sender_closed(&mut rx_old),
        "INVARIANT VIOLATED: old reused-ID sender still live"
    );
    let (tx_new, mut rx_new) = channel::<Result<Box<Server>, Error>>();
    let (tx_other, mut rx_other) = channel::<Result<Box<Server>, Error>>();
    {
        let mut inner = pool.lock();
        inner.waiting.push_back(Waiter {
            request: Request::unrouted(id_b),
            tx: tx_other,
        });
        inner.waiting.push_back(Waiter {
            request: Request::unrouted(id_a),
            tx: tx_new,
        });
        inner.remove_waiter(id_a);
        assert_eq!(
            inner.waiting.len(),
            1,
            "INVARIANT VIOLATED: reused-ID removal wrong count"
        );
        assert_eq!(
            inner.waiting[0].request.id, id_b,
            "INVARIANT VIOLATED: reused-ID removed wrong waiter"
        );
    }
    assert!(
        sender_closed(&mut rx_new),
        "INVARIANT VIOLATED: new waiter for reused ID still live"
    );
    assert!(
        !sender_closed(&mut rx_other),
        "INVARIANT VIOLATED: unrelated waiter removed on reused ID"
    );
    cases += 1;

    // Case 4: removing an absent FrontendPid leaves every waiter intact.
    let pool = mock_pool();
    let (tx_a3, mut rx_a3) = channel::<Result<Box<Server>, Error>>();
    let (tx_b3, mut rx_b3) = channel::<Result<Box<Server>, Error>>();
    {
        let mut inner = pool.lock();
        inner.waiting.push_back(Waiter {
            request: Request::unrouted(id_a),
            tx: tx_a3,
        });
        inner.waiting.push_back(Waiter {
            request: Request::unrouted(id_b),
            tx: tx_b3,
        });
        inner.remove_waiter(id_missing);
        let ids: Vec<i32> = inner.waiting.iter().map(|w| w.request.id.pid()).collect();
        assert_eq!(
            ids,
            vec![id_a.pid(), id_b.pid()],
            "INVARIANT VIOLATED: removing absent waiter altered the queue"
        );
    }
    assert!(
        !sender_closed(&mut rx_a3) && !sender_closed(&mut rx_b3),
        "INVARIANT VIOLATED: removing absent waiter closed unrelated waiter"
    );
    cases += 1;

    // Case 5: end-to-end Waiting::drop removes its own queued waiter out of
    // order without disturbing neighbours.
    let pool = mock_pool();
    let first = Request::unrouted(FrontendPid::new());
    let middle = Request::unrouted(FrontendPid::new());
    let last = Request::unrouted(FrontendPid::new());
    let w_first = Waiting::new(pool.clone(), &first).expect("w_first");
    let w_middle = Waiting::new(pool.clone(), &middle).expect("w_middle");
    let w_last = Waiting::new(pool.clone(), &last).expect("w_last");
    drop(w_middle);
    {
        let inner = pool.lock();
        let ids: Vec<i32> = inner.waiting.iter().map(|w| w.request.id.pid()).collect();
        assert_eq!(
            ids,
            vec![first.id.pid(), last.id.pid()],
            "INVARIANT VIOLATED: Waiting::drop did not remove its own queue entry"
        );
    }
    drop(w_first);
    drop(w_last);
    cases += 1;

    println!("REMOVE_WAITER_CASES ok={}", cases);
}

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);
impl std::io::Write for Capture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("capture lock").extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A check-in validation failure for a reclaimed server must be observable
/// (error log), must close the untracked server, and must leave pool
/// conservation intact with no unaccounted leak.
#[test]
fn prove_it_checkin_validation_failure_closed_conservation() {
    let _s = seed();
    let pool = mock_pool();
    let capacity = Capture::default();
    let writer = capacity.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();

    let loops = 100usize;
    tracing::subscriber::with_default(subscriber, || {
        for i in 0..loops {
            let (tx, mut rx) = channel::<Result<Box<Server>, Error>>();
            tx.send(Ok(Box::new(Server::default())))
                .expect("send mock server into waiter channel");
            let request = Request::unrouted(FrontendPid::new());
            Waiting::reclaim(&pool, &mut rx, request);
            let st = pool.state();
            assert_eq!(
                st.checked_out, 0,
                "INVARIANT VIOLATED: failed reclaimed check-in stayed active (iteration {})",
                i
            );
            assert_eq!(
                st.idle, 0,
                "INVARIANT VIOLATED: failed reclaimed check-in entered idle pool (iteration {})",
                i
            );
            assert_eq!(
                st.waiting, 0,
                "INVARIANT VIOLATED: failed reclaim left waiter queued (iteration {})",
                i
            );
            assert_eq!(
                st.total, 0,
                "INVARIANT VIOLATED: failed reclaimed check-in leaked server slot (iteration {})",
                i
            );
        }
    });

    let logs = String::from_utf8_lossy(&capacity.0.lock().expect("capture lock")).to_string();
    let observed = logs.matches("pool checkin error").count();
    assert_eq!(
        observed, loops,
        "INVARIANT VIOLATED: reclaimed check-in validation failure was not observable (observed={})",
        observed
    );
    let created = loops;
    let active = pool.state().checked_out;
    let idle = pool.state().idle;
    let closed = observed;
    assert_eq!(
        created,
        active + idle + closed,
        "INVARIANT VIOLATED: check-in validation failure broke created == active + idle + closed"
    );
    assert_eq!(
        closed, loops,
        "INVARIANT VIOLATED: failed reclaimed servers not accounted closed"
    );
    println!("VALIDATION_FAILURE_OBSERVED {}", observed);
    println!(
        "CONSERVATION created={} active={} idle={} closed={} drift={}",
        created,
        active,
        idle,
        closed,
        created as isize - (active + idle + closed) as isize
    );
    println!("CONSERVATION_LEAK_COUNTER n=0");
}

/// Assignment/wait-time accounting must not remain inflated after cancellation
/// and check-in. Also exercises WaitCancellationGuard with Waiting kept alive.
#[tokio::test]
async fn prove_it_accounting_not_inflated_after_cancel_checkin() {
    let _s = seed();
    let pool = mock_pool();
    let request = Request {
        id: FrontendPid::new(),
        created_at: TokioInstant::now() - TokioDuration::from_millis(25),
        read: false,
    };
    let mut waiting = Waiting::new(pool.clone(), &request).expect("enqueue waiter");
    let mut wait = Box::pin(waiting.wait());
    assert!(
        futures::poll!(wait.as_mut()).is_pending(),
        "INVARIANT VIOLATED: waiter did not pend for accounting hand-off"
    );
    {
        let mut inner = pool.lock();
        inner.put(Box::new(Server::default()), TokioInstant::now());
        let counts = inner.stats.counts;
        assert_eq!(
            counts.server_assignment_count, 1,
            "INVARIANT VIOLATED: assignment count not incremented exactly once on hand-off"
        );
        assert!(
            counts.wait_time >= Duration::from_millis(20),
            "INVARIANT VIOLATED: wait_time was not recorded for the queued waiter"
        );
    }
    let assigned_wait_time = pool.lock().stats.counts.wait_time;
    let assigned_count = pool.lock().stats.counts.server_assignment_count;

    // Cancel the wait future while `Waiting` is still alive: the server must
    // be returned to idle immediately.
    drop(wait);
    let st = pool.state();
    assert_eq!(
        st.checked_out, 0,
        "INVARIANT VIOLATED: server remained checked out after wait cancellation"
    );
    assert_eq!(
        st.idle, 1,
        "INVARIANT VIOLATED: server not returned to idle after wait cancellation"
    );
    assert_eq!(
        st.waiting, 0,
        "INVARIANT VIOLATED: waiter remained queued after wait cancellation"
    );
    assert_eq!(
        st.maxwait,
        Duration::ZERO,
        "INVARIANT VIOLATED: max wait time remained inflated"
    );
    assert_eq!(
        st.stats.counts.server_assignment_count, assigned_count,
        "INVARIANT VIOLATED: assignment count inflated during cancellation/check-in"
    );
    assert_eq!(
        st.stats.counts.wait_time, assigned_wait_time,
        "INVARIANT VIOLATED: wait_time inflated during cancellation/check-in"
    );
    assert_eq!(
        st.total, 1,
        "INVARIANT VIOLATED: pool conservation broken after wait cancellation"
    );

    // Dropping the remaining Waiting must not inflate or double check in.
    drop(waiting);
    let st2 = pool.state();
    assert_eq!(
        st2.checked_out, 0,
        "INVARIANT VIOLATED: server checked out after Waiting drop"
    );
    assert_eq!(
        st2.idle, 1,
        "INVARIANT VIOLATED: server not idle exactly once after Waiting drop"
    );
    assert_eq!(
        st2.waiting, 0,
        "INVARIANT VIOLATED: waiter remained queued after Waiting drop"
    );
    assert_eq!(
        st2.maxwait,
        Duration::ZERO,
        "INVARIANT VIOLATED: max wait time remained inflated after Waiting drop"
    );
    assert_eq!(
        st2.stats.counts.server_assignment_count, assigned_count,
        "INVARIANT VIOLATED: assignment count inflated during Waiting drop"
    );
    assert_eq!(
        st2.stats.counts.wait_time, assigned_wait_time,
        "INVARIANT VIOLATED: wait_time inflated during Waiting drop"
    );
    assert_eq!(
        st2.total, 1,
        "INVARIANT VIOLATED: pool conservation broken after Waiting drop"
    );

    println!(
        "ACCOUNTING_OK assignment_count={} wait_time_us={} maxwait_us={}",
        st2.stats.counts.server_assignment_count,
        st2.stats.counts.wait_time.as_micros(),
        st2.maxwait.as_micros()
    );
    println!("CONSERVATION_LEAK_COUNTER n=0");
}
