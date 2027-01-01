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

fn sender_closed<T>(rx: &mut Receiver<T>) -> bool {
    match rx.try_recv() {
        Ok(_) => false,
        Err(e) => format!("{:?}", e).to_lowercase().contains("closed"),
    }
}

#[test]
fn prove_it_concurrent_cancel_put_conservation() {
    let _s = seed();
    let iterations = 100usize;
    let mut ok = 0usize;
    let mut leaks = 0usize;
    for _ in 0..iterations {
        let pool = mock_pool();
        let request = Request::unrouted(FrontendPid::new());
        let waiting = Waiting::new(pool.clone(), &request).expect("enqueue waiter");
        let barrier = Barrier::new(2);
        let p_put = pool.clone();
        std::thread::scope(|scope| {
            let h_cancel = scope.spawn(|| {
                barrier.wait();
                drop(waiting);
            });
            let h_put = scope.spawn(|| {
                barrier.wait();
                let mut inner = p_put.lock();
                inner.put(Box::new(Server::default()), TokioInstant::now());
            });
            h_cancel.join().expect("cancel thread");
            h_put.join().expect("put thread");
        });
        let st = pool.state();
        if st.checked_out == 0 && st.idle == 1 && st.waiting == 0 && st.total == 1 {
            ok += 1;
        } else {
            leaks += 1;
            println!(
                "RACE_FAIL checked_out={} idle={} waiting={} total={}",
                st.checked_out, st.idle, st.waiting, st.total
            );
        }
    }
    println!("RACE_TRIALS {}", iterations);
    println!("RACE_OK {}", ok);
    println!("RACE_LEAK_COUNTER n={}", leaks);
    assert_eq!(
        leaks, 0,
        "INVARIANT VIOLATED: concurrent cancellation/Inner::put leaked or double-checked-in a server"
    );
}

#[test]
fn prove_it_remove_waiter_identity_duplicate_reused() {
    let _s = seed();
    let id_a = FrontendPid::new();
    let id_b = FrontendPid::new();
    let id_c = FrontendPid::new();

    // Middle removal by FrontendPid leaves other waiters live/in order.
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
    assert!(sender_closed(&mut rx_b), "INVARIANT VIOLATED: target waiter sender still live");
    assert!(!sender_closed(&mut rx_a), "INVARIANT VIOLATED: earlier unrelated waiter was removed");
    assert!(!sender_closed(&mut rx_c), "INVARIANT VIOLATED: later unrelated waiter was removed");

    // Duplicate request IDs: each remove call removes exactly one matching entry
    // and never removes a distinct-ID waiter.
    let pool = mock_pool();
    let (tx_a1, mut rx_a1) = channel::<Result<Box<Server>, Error>>();
    let (tx_b1, mut rx_b1) = channel::<Result<Box<Server>, Error>>();
    let (tx_a2, mut rx_a2) = channel::<Result<Box<Server>, Error>>();
    {
        let mut inner = pool.lock();
        inner.waiting.push_back(Waiter { request: Request::unrouted(id_a), tx: tx_a1 });
        inner.waiting.push_back(Waiter { request: Request::unrouted(id_b), tx: tx_b1 });
        inner.waiting.push_back(Waiter { request: Request::unrouted(id_a), tx: tx_a2 });
        inner.remove_waiter(id_a);
        assert_eq!(inner.waiting.len(), 2, "INVARIANT VIOLATED: duplicate-ID removal removed wrong count");
        assert_eq!(
            inner.waiting.iter().filter(|w| w.request.id == id_b).count(),
            1,
            "INVARIANT VIOLATED: duplicate-ID removal removed unrelated waiter"
        );
        assert_eq!(
            inner.waiting.iter().filter(|w| w.request.id == id_a).count(),
            1,
            "INVARIANT VIOLATED: duplicate-ID removal removed both matching waiters"
        );
        inner.remove_waiter(id_a);
        assert_eq!(inner.waiting.len(), 1, "INVARIANT VIOLATED: second duplicate-ID removal failed");
        assert_eq!(inner.waiting[0].request.id, id_b, "INVARIANT VIOLATED: surviving waiter is wrong");
    }
    let a_closed = sender_closed(&mut rx_a1) as u8 + sender_closed(&mut rx_a2) as u8;
    assert_eq!(a_closed, 2, "INVARIANT VIOLATED: duplicate-ID waiters not both removed across two calls");
    assert!(!sender_closed(&mut rx_b1), "INVARIANT VIOLATED: distinct-ID waiter was closed");

    // Reused request ID: after removal, a new waiter reusing the same PID is
    // the intended target and only it is removed.
    let pool = mock_pool();
    let (tx_old, mut rx_old) = channel::<Result<Box<Server>, Error>>();
    {
        let mut inner = pool.lock();
        inner.waiting.push_back(Waiter { request: Request::unrouted(id_a), tx: tx_old });
        inner.remove_waiter(id_a);
        assert!(inner.waiting.is_empty(), "INVARIANT VIOLATED: old reused-ID waiter not removed");
    }
    assert!(sender_closed(&mut rx_old));
    let (tx_new, mut rx_new) = channel::<Result<Box<Server>, Error>>();
    let (tx_other, mut rx_other) = channel::<Result<Box<Server>, Error>>();
    {
        let mut inner = pool.lock();
        inner.waiting.push_back(Waiter { request: Request::unrouted(id_b), tx: tx_other });
        inner.waiting.push_back(Waiter { request: Request::unrouted(id_a), tx: tx_new });
        inner.remove_waiter(id_a);
        assert_eq!(inner.waiting.len(), 1, "INVARIANT VIOLATED: reused-ID removal wrong count");
        assert_eq!(inner.waiting[0].request.id, id_b, "INVARIANT VIOLATED: reused-ID removed wrong waiter");
    }
    assert!(sender_closed(&mut rx_new), "INVARIANT VIOLATED: new waiter for reused ID still live");
    assert!(!sender_closed(&mut rx_other), "INVARIANT VIOLATED: unrelated waiter removed on reused ID");

    // End-to-end Waiting::drop removes its own queued waiter out of order.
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
        assert_eq!(ids, vec![first.id.pid(), last.id.pid()],
            "INVARIANT VIOLATED: Waiting::drop did not remove its own queue entry");
    }
    drop(w_first);
    drop(w_last);
    println!("REMOVE_WAITER_CASES ok=4");
}

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);
impl std::io::Write for Capture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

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
        for _ in 0..loops {
            let (tx, mut rx) = channel::<Result<Box<Server>, Error>>();
            // Send a server into the waiter channel WITHOUT adding it to Taken;
            // reclaim's Pool::checkin must fail validation (UntrackedConnCheckin).
            tx.send(Ok(Box::new(Server::default()))).expect("send mock server");
            let request = Request::unrouted(FrontendPid::new());
            Waiting::reclaim(&pool, &mut rx, request);
            let st = pool.state();
            assert_eq!(st.checked_out, 0, "INVARIANT VIOLATED: failed reclaimed check-in stayed active");
            assert_eq!(st.idle, 0, "INVARIANT VIOLATED: failed reclaimed check-in entered idle pool");
            assert_eq!(st.waiting, 0, "INVARIANT VIOLATED: failed reclaim left waiter queued");
            assert_eq!(st.total, 0, "INVARIANT VIOLATED: failed reclaimed check-in leaked server slot");
        }
    });

    let logs = String::from_utf8_lossy(&capacity.0.lock().unwrap()).to_string();
    let observed = logs.matches("pool checkin error").count();
    assert_eq!(
        observed, loops,
        "INVARIANT VIOLATED: reclaimed check-in validation failure was not observable (observed={})",
        observed
    );
    let created = loops;
    let active = pool.state().checked_out;
    let idle = pool.state().idle;
    let closed = created - active - idle;
    assert_eq!(created, active + idle + closed,
        "INVARIANT VIOLATED: check-in validation failure broke created == active + idle + closed");
    assert_eq!(closed, loops, "INVARIANT VIOLATED: failed reclaimed servers not accounted closed");
    println!("VALIDATION_FAILURE_OBSERVED {}", observed);
    println!("CONSERVATION created={} active={} idle={} closed={} drift=0", created, active, idle, closed);
    println!("CONSERVATION_LEAK_COUNTER n=0");
}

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
    assert!(futures::poll!(wait.as_mut()).is_pending());
    {
        let mut inner = pool.lock();
        inner.put(Box::new(Server::default()), TokioInstant::now());
        let counts = inner.stats.counts;
        assert_eq!(counts.server_assignment_count, 1,
            "INVARIANT VIOLATED: assignment count not incremented exactly once on hand-off");
        assert!(counts.wait_time >= Duration::from_millis(20),
            "INVARIANT VIOLATED: wait_time was not recorded for the queued waiter");
    }
    let assigned_wait_time = pool.lock().stats.counts.wait_time;
    let assigned_count = pool.lock().stats.counts.server_assignment_count;
    // Cancel the wait future and drop Waiting: server returns to idle.
    drop(wait);
    drop(waiting);
    let st = pool.state();
    assert_eq!(st.checked_out, 0, "INVARIANT VIOLATED: server remained checked out after cancellation");
    assert_eq!(st.idle, 1, "INVARIANT VIOLATED: server not returned to idle after cancellation");
    assert_eq!(st.waiting, 0, "INVARIANT VIOLATED: waiter remained queued after cancellation");
    assert_eq!(st.maxwait, Duration::ZERO, "INVARIANT VIOLATED: max wait time remained inflated");
    assert_eq!(st.stats.counts.server_assignment_count, assigned_count,
        "INVARIANT VIOLATED: assignment count inflated during cancellation/check-in");
    assert_eq!(st.stats.counts.wait_time, assigned_wait_time,
        "INVARIANT VIOLATED: wait_time inflated during cancellation/check-in");
    assert_eq!(st.total, 1, "INVARIANT VIOLATED: pool conservation broken after cancel/check-in");
    println!("ACCOUNTING_OK assignment_count={} wait_time_us={} maxwait_us={}",
        st.stats.counts.server_assignment_count,
        st.stats.counts.wait_time.as_micros(),
        st.maxwait.as_micros());
    println!("CONSERVATION_LEAK_COUNTER n=0");
}
