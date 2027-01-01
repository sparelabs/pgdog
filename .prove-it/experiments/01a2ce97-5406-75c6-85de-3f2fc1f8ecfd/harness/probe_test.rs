// TEMPORARY prove-it probe (injected as a child module of waiting.rs).
// Tests Goal 01a2c961-93ab-74e3-8097-eeba2c137bec / requirement
// pgdog-dropped-waiter-checks-in-server / world model ppw-a1.
// All servers are in-process mock servers; no network is used.

use super::*;
use crate::backend::pool::{Address, Config, PoolConfig};
use crate::net::messages::{BackendKeyData, BackendPid, FrontendPid};
use tokio::time::Instant as TokioInstant;

#[derive(Clone, Debug, PartialEq, Eq)]
struct ServerIdentity {
    ptr: usize,
    id: BackendPid,
    key: BackendKeyData,
}

fn identity(server: &Server) -> ServerIdentity {
    ServerIdentity {
        ptr: server as *const Server as usize,
        id: server.id(),
        key: server.key().clone(),
    }
}

fn seed() -> u64 {
    let s = std::env::var("PROVE_IT_TRIAL_SEED")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    println!("PROBE_SEED seed={}", s);
    s
}

fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn make_pool(max: usize) -> Pool {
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

fn put_servers(pool: &Pool, count: usize) -> Vec<ServerIdentity> {
    let mut ids = Vec::with_capacity(count);
    let mut inner = pool.lock();
    for _ in 0..count {
        let server = Box::new(Server::default());
        ids.push(identity(server.as_ref()));
        inner.put(server, TokioInstant::now());
    }
    ids
}

fn put_one_and_take(pool: &Pool) -> (Guard, ServerIdentity) {
    let now = TokioInstant::now();
    let server = Box::new(Server::default());
    let expected = identity(server.as_ref());
    {
        let mut inner = pool.lock();
        inner.put(server, now);
    }
    let taken = {
        let mut inner = pool.lock();
        match inner.take(&Request::default()) {
            Ok(Some(server)) => server,
            _ => panic!("INVARIANT VIOLATED: could not take setup server for queued test"),
        }
    };
    (Guard::new(pool.clone(), taken, now), expected)
}

fn idle_identities_locked(inner: &crate::backend::pool::inner::Inner) -> Vec<ServerIdentity> {
    inner
        .idle_conns()
        .iter()
        .map(|server| identity(server.as_ref()))
        .collect()
}

fn idle_identities(pool: &Pool) -> Vec<ServerIdentity> {
    let inner = pool.lock();
    idle_identities_locked(&inner)
}

fn assert_same_identities(expected: &[ServerIdentity], actual: &[ServerIdentity], context: &str) {
    if expected.len() != actual.len() {
        println!(
            "IDENTITY_MISMATCH {} expected_len={} actual_len={}",
            context,
            expected.len(),
            actual.len()
        );
        assert_eq!(
            expected.len(),
            actual.len(),
            "INVARIANT VIOLATED: idle pool size mismatch after {}: expected {} got {}",
            context,
            expected.len(),
            actual.len()
        );
    }
    for want in expected {
        let count = actual.iter().filter(|got| *got == want).count();
        if count != 1 {
            println!(
                "IDENTITY_MISMATCH {} ptr={} id={} count={}",
                context, want.ptr, want.id, count
            );
            assert_eq!(
                count, 1,
                "INVARIANT VIOLATED: exact server (ptr {}, id {}) appears {} times in idle pool after {}",
                want.ptr, want.id, count, context
            );
        }
    }
}

fn find_handed_off(
    all: &[ServerIdentity],
    still_idle: &[ServerIdentity],
    context: &str,
) -> ServerIdentity {
    let missing: Vec<ServerIdentity> = all
        .iter()
        .filter(|want| !still_idle.iter().any(|idle| idle == *want))
        .cloned()
        .collect();
    if missing.len() != 1 {
        println!(
            "HANDOFF_IDENTITY_FAIL {} missing={} all={} still_idle={}",
            context,
            missing.len(),
            all.len(),
            still_idle.len()
        );
        assert_eq!(
            missing.len(),
            1,
            "INVARIANT VIOLATED: immediate hand-off must remove exactly one exact server from idle ({})",
            context
        );
    }
    missing[0].clone()
}

/// Drop a `Waiting` that received an immediate hand-off during `Waiting::new`.
/// Verify the exact handed-off server is back in idle, active returns to the
/// pre-checkout value, no waiter remains registered, and conservation holds.
#[tokio::test]
async fn prove_it_immediate_handoff_drop_exact_server_conservation() {
    let s = seed();
    let mut rng = s;
    let iterations = 100usize;
    let mut ok = 0usize;
    let mut total_created = 0usize;
    let mut total_active = 0usize;
    let mut total_idle = 0usize;

    for i in 0..iterations {
        let n = 1 + (splitmix64(&mut rng) % 4) as usize;
        let pool = make_pool(8);
        let pre_active = pool.state().checked_out;
        let pre_idle = pool.state().idle;
        if pre_active != 0 || pre_idle != 0 {
            panic!(
                "INVARIANT VIOLATED: fresh pool not empty before immediate hand-off test (iteration {})",
                i
            );
        }

        let all = put_servers(&pool, n);
        total_created += n;
        let pre_checkout_active = pool.state().checked_out;
        let pre_checkout_idle = pool.state().idle;
        if pre_checkout_active != pre_active || pre_checkout_idle != pre_idle + n {
            println!(
                "IMMEDIATE_SETUP_FAIL iteration={} active={} idle={} n={}",
                i, pre_checkout_active, pre_checkout_idle, n
            );
            assert_eq!(
                pre_checkout_active, pre_active,
                "INVARIANT VIOLATED: active count changed while seeding idle servers (iteration {})",
                i
            );
            assert_eq!(
                pre_checkout_idle,
                pre_idle + n,
                "INVARIANT VIOLATED: idle server seeding mismatch (iteration {})",
                i
            );
        }

        let request = Request::unrouted(FrontendPid::new());
        let waiting = match Waiting::new(pool.clone(), &request) {
            Ok(waiting) => waiting,
            Err(err) => panic!(
                "INVARIANT VIOLATED: immediate Waiting::new failed at iteration {}: {:?}",
                i, err
            ),
        };

        let mid = pool.state();
        if mid.checked_out != pre_checkout_active + 1
            || mid.idle != pre_checkout_idle - 1
            || mid.waiting != 0
        {
            println!(
                "IMMEDIATE_MID_FAIL iteration={} active={} idle={} waiting={}",
                i, mid.checked_out, mid.idle, mid.waiting
            );
            assert_eq!(
                mid.checked_out,
                pre_checkout_active + 1,
                "INVARIANT VIOLATED: immediate hand-off did not check out one server (iteration {})",
                i
            );
            assert_eq!(
                mid.idle,
                pre_checkout_idle - 1,
                "INVARIANT VIOLATED: immediate hand-off did not remove one idle server (iteration {})",
                i
            );
            assert_eq!(
                mid.waiting, 0,
                "INVARIANT VIOLATED: immediate hand-off waiter remained queued (iteration {})",
                i
            );
        }

        let idle_after_new = idle_identities(&pool);
        let handed_off = find_handed_off(
            &all,
            &idle_after_new,
            &format!("immediate hand-off iteration {}", i),
        );

        // Drop the waiter that received the immediate hand-off.
        drop(waiting);

        // Observe all state immediately after the drop under one pool lock.
        let (active, idle, waiting_len, total, idle_set, queue_empty) = {
            let guard = pool.lock();
            let active = guard.checked_out();
            let idle = guard.idle();
            let waiting_len = guard.waiting.len();
            let total = guard.total();
            let idle_set = idle_identities_locked(&guard);
            (
                active,
                idle,
                waiting_len,
                total,
                idle_set,
                guard.waiting.is_empty(),
            )
        };

        if active != pre_checkout_active
            || idle != pre_checkout_idle
            || waiting_len != 0
            || !queue_empty
            || total != active + idle
        {
            println!(
                "IMMEDIATE_AFTER_FAIL iteration={} active={} idle={} waiting={} total={} queue_empty={}",
                i, active, idle, waiting_len, total, queue_empty
            );
            assert_eq!(
                active, pre_checkout_active,
                "INVARIANT VIOLATED: active count did not return to pre-checkout value after immediate drop (iteration {})",
                i
            );
            assert_eq!(
                idle, pre_checkout_idle,
                "INVARIANT VIOLATED: idle count did not return to pre-checkout value after immediate drop (iteration {})",
                i
            );
            assert_eq!(
                waiting_len, 0,
                "INVARIANT VIOLATED: waiter remained registered after immediate drop (iteration {})",
                i
            );
            assert!(
                queue_empty,
                "INVARIANT VIOLATED: waiter queue not empty after immediate drop (iteration {})",
                i
            );
            assert_eq!(
                total,
                active + idle,
                "INVARIANT VIOLATED: pool total mismatch after immediate drop (iteration {})",
                i
            );
        }

        if !idle_set.contains(&handed_off) {
            println!(
                "IMMEDIATE_IDENTITY_MISSING iteration={} ptr={} id={}",
                i, handed_off.ptr, handed_off.id
            );
            panic!(
                "INVARIANT VIOLATED: exact immediately handed-off server (ptr {}, id {}) is not in the idle pool after waiter drop (iteration {})",
                handed_off.ptr, handed_off.id, i
            );
        }
        assert_same_identities(
            &all,
            &idle_set,
            &format!("immediate waiter drop iteration {}", i),
        );

        let created = n;
        let closed = 0usize;
        let drift = created as isize - (active + idle + closed) as isize;
        if closed != 0 || drift != 0 || active != pre_active {
            println!(
                "CONSERVATION_IMMEDIATE_FAIL iteration={} created={} active={} idle={} closed={} drift={}",
                i, created, active, idle, closed, drift
            );
            assert_eq!(
                drift, 0,
                "INVARIANT VIOLATED: conservation created == active + idle + closed failed after immediate drop (iteration {}, drift {})",
                i, drift
            );
            assert_eq!(
                active, pre_active,
                "INVARIANT VIOLATED: active count did not return to pre-active value (iteration {})",
                i
            );
        }
        total_active += active;
        total_idle += idle;
        ok += 1;
    }

    println!("IMMEDIATE_DROP_TRIALS {}", iterations);
    println!("IMMEDIATE_DROP_OK {}", ok);
    println!("IMMEDIATE_DROP_LEAK_COUNTER n={}", iterations - ok);
    println!(
        "CONSERVATION_IMMEDIATE created={} active={} idle={} closed=0 drift={}",
        total_created,
        total_active,
        total_idle,
        total_created as isize - (total_active + total_idle) as isize
    );
}

/// Queued cancellation (waiter removed while queued, before any server is
/// assigned) and queued hand-off (holder drops, server is sent to a queued
/// waiter, then Waiting is dropped). Both must remove the waiter and conserve
/// the exact server.
#[tokio::test]
async fn prove_it_queued_drop_cancel_and_handoff_conservation() {
    let _s = seed();
    let iterations = 25usize;
    let mut cancel_ok = 0usize;
    let mut handoff_ok = 0usize;
    let mut total_created = 0usize;
    let mut total_active = 0usize;
    let mut total_idle = 0usize;

    for i in 0..iterations {
        // Subcase A: waiter is cancelled while still queued behind holder.
        {
            let pool = make_pool(2);
            let (holder, expected) = put_one_and_take(&pool);
            let request = Request::unrouted(FrontendPid::new());
            let waiting = match Waiting::new(pool.clone(), &request) {
                Ok(waiting) => waiting,
                Err(err) => panic!(
                    "INVARIANT VIOLATED: queued Waiting::new failed at iteration {}: {:?}",
                    i, err
                ),
            };
            let queued = pool.state();
            if queued.checked_out != 1 || queued.idle != 0 || queued.waiting != 1 {
                println!(
                    "QUEUED_CANCEL_SETUP_FAIL iteration={} active={} idle={} waiting={}",
                    i, queued.checked_out, queued.idle, queued.waiting
                );
                assert_eq!(
                    queued.waiting, 1,
                    "INVARIANT VIOLATED: queued waiter was not registered before cancellation (iteration {})",
                    i
                );
            }
            let pre_active = queued.checked_out;
            drop(waiting);
            {
                let guard = pool.lock();
                let active = guard.checked_out();
                let idle = guard.idle();
                let total = guard.total();
                let waiting_len = guard.waiting.len();
                let queue_empty = guard.waiting.is_empty();
                total_created += 1;
                if active != pre_active
                    || idle != 0
                    || total != 1
                    || waiting_len != 0
                    || !queue_empty
                {
                    println!(
                        "QUEUED_CANCEL_AFTER_FAIL iteration={} active={} idle={} total={} waiting={} queue_empty={}",
                        i, active, idle, total, waiting_len, queue_empty
                    );
                    assert!(
                        queue_empty,
                        "INVARIANT VIOLATED: queued waiter remained registered after Waiting drop (iteration {})",
                        i
                    );
                    assert_eq!(
                        waiting_len, 0,
                        "INVARIANT VIOLATED: queued waiter count nonzero after Waiting drop (iteration {})",
                        i
                    );
                    assert_eq!(
                        active, pre_active,
                        "INVARIANT VIOLATED: held server active count changed by queued cancellation (iteration {})",
                        i
                    );
                    assert_eq!(
                        idle, 0,
                        "INVARIANT VIOLATED: queued cancellation unexpectedly returned held server to idle (iteration {})",
                        i
                    );
                    assert_eq!(
                        total, 1,
                        "INVARIANT VIOLATED: queued cancellation broke pool conservation (iteration {})",
                        i
                    );
                }
                let drift = 1isize - (active + idle) as isize;
                if drift != 0 {
                    panic!(
                        "INVARIANT VIOLATED: queued cancellation conservation drift {} (iteration {})",
                        drift, i
                    );
                }
            }
            drop(holder);
            {
                let guard = pool.lock();
                let active = guard.checked_out();
                let idle = guard.idle();
                let total = guard.total();
                let queue_empty = guard.waiting.is_empty();
                let idle_set = idle_identities_locked(&guard);
                if active != 0 || idle != 1 || total != 1 || !queue_empty {
                    println!(
                        "QUEUED_CANCEL_RELEASE_FAIL iteration={} active={} idle={} total={} queue_empty={}",
                        i, active, idle, total, queue_empty
                    );
                    assert_eq!(
                        active, 0,
                        "INVARIANT VIOLATED: holder server remained active after release (iteration {})",
                        i
                    );
                    assert_eq!(
                        idle, 1,
                        "INVARIANT VIOLATED: holder server not returned to idle after release (iteration {})",
                        i
                    );
                    assert!(
                        queue_empty,
                        "INVARIANT VIOLATED: waiter queue not empty after holder release (iteration {})",
                        i
                    );
                }
                assert_same_identities(
                    std::slice::from_ref(&expected),
                    &idle_set,
                    &format!("queued cancel release iteration {}", i),
                );
                let drift = 1isize - (active + idle) as isize;
                if drift != 0 {
                    panic!(
                        "INVARIANT VIOLATED: queued release conservation drift {} (iteration {})",
                        drift, i
                    );
                }
                total_active += active;
                total_idle += idle;
            }
            cancel_ok += 1;
        }

        // Subcase B: queued hand-off is sent to the waiter's channel, then the
        // Waiting value is dropped without ever polling the wait future.
        {
            let pool = make_pool(2);
            let (holder, expected) = put_one_and_take(&pool);
            let request = Request::unrouted(FrontendPid::new());
            let waiting = match Waiting::new(pool.clone(), &request) {
                Ok(waiting) => waiting,
                Err(err) => panic!(
                    "INVARIANT VIOLATED: queued hand-off Waiting::new failed at iteration {}: {:?}",
                    i, err
                ),
            };
            let queued = pool.state();
            if queued.waiting != 1 || queued.checked_out != 1 {
                println!(
                    "QUEUED_HANDOFF_SETUP_FAIL iteration={} active={} idle={} waiting={}",
                    i, queued.checked_out, queued.idle, queued.waiting
                );
                assert_eq!(
                    queued.waiting, 1,
                    "INVARIANT VIOLATED: queued hand-off waiter not queued (iteration {})",
                    i
                );
            }
            let pre_active = queued.checked_out;
            drop(holder);
            let after_handoff = pool.state();
            if after_handoff.checked_out != pre_active
                || after_handoff.idle != 0
                || after_handoff.waiting != 0
            {
                println!(
                    "QUEUED_HANDOFF_MID_FAIL iteration={} active={} idle={} waiting={}",
                    i, after_handoff.checked_out, after_handoff.idle, after_handoff.waiting
                );
                assert_eq!(
                    after_handoff.checked_out,
                    pre_active,
                    "INVARIANT VIOLATED: queued hand-off did not keep server active (iteration {})",
                    i
                );
                assert_eq!(
                    after_handoff.idle, 0,
                    "INVARIANT VIOLATED: queued hand-off left server idle (iteration {})",
                    i
                );
                assert_eq!(
                    after_handoff.waiting, 0,
                    "INVARIANT VIOLATED: queued hand-off waiter remained queued (iteration {})",
                    i
                );
            }
            let pre_checkout_active = after_handoff.checked_out;
            drop(waiting);
            {
                let guard = pool.lock();
                let active = guard.checked_out();
                let idle = guard.idle();
                let total = guard.total();
                let waiting_len = guard.waiting.len();
                let queue_empty = guard.waiting.is_empty();
                let idle_set = idle_identities_locked(&guard);
                total_created += 1;
                if active != 0
                    || idle != 1
                    || total != 1
                    || waiting_len != 0
                    || !queue_empty
                {
                    println!(
                        "QUEUED_HANDOFF_AFTER_FAIL iteration={} active={} idle={} total={} waiting={} queue_empty={}",
                        i, active, idle, total, waiting_len, queue_empty
                    );
                    assert_eq!(
                        active, 0,
                        "INVARIANT VIOLATED: active count did not return to pre-checkout value after queued hand-off drop (iteration {})",
                        i
                    );
                    assert_eq!(
                        idle, 1,
                        "INVARIANT VIOLATED: queued hand-off server not returned to idle after drop (iteration {})",
                        i
                    );
                    assert!(
                        queue_empty,
                        "INVARIANT VIOLATED: waiter remained registered after queued hand-off drop (iteration {})",
                        i
                    );
                    assert_eq!(
                        total,
                        active + idle,
                        "INVARIANT VIOLATED: pool total mismatch after queued hand-off drop (iteration {})",
                        i
                    );
                }
                assert!(
                    idle_set.contains(&expected),
                    "INVARIANT VIOLATED: exact queued handed-off server (ptr {}, id {}) missing from idle after drop (iteration {})",
                    expected.ptr, expected.id, i
                );
                assert_same_identities(
                    std::slice::from_ref(&expected),
                    &idle_set,
                    &format!("queued handoff drop iteration {}", i),
                );
                assert_eq!(
                    active, 0,
                    "INVARIANT VIOLATED: active count did not match pre-checkout value (iteration {})",
                    i
                );
                let drift = 1isize - (active + idle) as isize;
                if drift != 0 {
                    panic!(
                        "INVARIANT VIOLATED: queued hand-off conservation drift {} (iteration {})",
                        drift, i
                    );
                }
                total_active += active;
                total_idle += idle;
            }
            let _ = pre_checkout_active;
            handoff_ok += 1;
        }
    }

    println!("QUEUED_CANCEL_TRIALS {}", iterations);
    println!("QUEUED_HANDOFF_TRIALS {}", iterations);
    println!("QUEUED_DROP_OK {}", cancel_ok + handoff_ok);
    println!(
        "QUEUED_DROP_LEAK_COUNTER n={}",
        (2 * iterations) - (cancel_ok + handoff_ok)
    );
    println!(
        "CONSERVATION_QUEUED created={} active={} idle={} closed=0 drift={}",
        total_created,
        total_active,
        total_idle,
        total_created as isize - (total_active + total_idle) as isize
    );
}

/// Dropping only the `wait` future while the owning `Waiting` stays alive must
/// reclaim an already-sent queued hand-off, then dropping `Waiting` must not
/// double check in or leak the server.
#[tokio::test]
async fn prove_it_queued_wait_future_drop_reclaims_exact_server() {
    let _s = seed();
    let iterations = 25usize;
    let mut ok = 0usize;
    let mut total_created = 0usize;
    let mut total_active = 0usize;
    let mut total_idle = 0usize;

    for i in 0..iterations {
        let pool = make_pool(2);
        let (holder, expected) = put_one_and_take(&pool);
        let request = Request::unrouted(FrontendPid::new());
        let mut waiting = match Waiting::new(pool.clone(), &request) {
            Ok(waiting) => waiting,
            Err(err) => panic!(
                "INVARIANT VIOLATED: wait-future Waiting::new failed at iteration {}: {:?}",
                i, err
            ),
        };
        let mut wait = Box::pin(waiting.wait());
        let polled = futures::poll!(wait.as_mut());
        if !polled.is_pending() {
            panic!(
                "INVARIANT VIOLATED: queued wait future did not pend before hand-off (iteration {})",
                i
            );
        }
        drop(holder);
        {
            let state = pool.state();
            if state.checked_out != 1 || state.idle != 0 || state.waiting != 0 {
                println!(
                    "WAIT_FUTURE_HANDOFF_FAIL iteration={} active={} idle={} waiting={}",
                    i, state.checked_out, state.idle, state.waiting
                );
                assert_eq!(
                    state.checked_out, 1,
                    "INVARIANT VIOLATED: queued hand-off did not check out server (iteration {})",
                    i
                );
                assert_eq!(
                    state.waiting, 0,
                    "INVARIANT VIOLATED: queued hand-off waiter remained queued (iteration {})",
                    i
                );
            }
        }

        // Drop ONLY the wait future; Waiting remains alive, so this exercises
        // WaitCancellationGuard rather than Waiting::drop.
        drop(wait);
        {
            let guard = pool.lock();
            let active = guard.checked_out();
            let idle = guard.idle();
            let total = guard.total();
            let queue_empty = guard.waiting.is_empty();
            let idle_set = idle_identities_locked(&guard);
            total_created += 1;
            if active != 0 || idle != 1 || total != 1 || !queue_empty {
                println!(
                    "WAIT_FUTURE_DROP_FAIL iteration={} active={} idle={} total={} queue_empty={}",
                    i, active, idle, total, queue_empty
                );
                assert_eq!(
                    active, 0,
                    "INVARIANT VIOLATED: wait future drop did not return assigned server to idle (iteration {})",
                    i
                );
                assert_eq!(
                    idle, 1,
                    "INVARIANT VIOLATED: wait future drop idle count wrong (iteration {})",
                    i
                );
                assert!(
                    queue_empty,
                    "INVARIANT VIOLATED: wait future drop left waiter registered (iteration {})",
                    i
                );
            }
            assert_same_identities(
                std::slice::from_ref(&expected),
                &idle_set,
                &format!("wait-future drop iteration {}", i),
            );
            let drift = 1isize - (active + idle) as isize;
            if drift != 0 {
                panic!(
                    "INVARIANT VIOLATED: wait-future drop conservation drift {} (iteration {})",
                    drift, i
                );
            }
            total_active += active;
            total_idle += idle;
        }

        // Dropping the still-live Waiting must not double check in.
        drop(waiting);
        {
            let guard = pool.lock();
            let active = guard.checked_out();
            let idle = guard.idle();
            let total = guard.total();
            let queue_empty = guard.waiting.is_empty();
            let idle_set = idle_identities_locked(&guard);
            if active != 0 || idle != 1 || total != 1 || !queue_empty {
                println!(
                    "WAIT_FUTURE_POST_DROP_FAIL iteration={} active={} idle={} total={} queue_empty={}",
                    i, active, idle, total, queue_empty
                );
                assert_eq!(
                    idle, 1,
                    "INVARIANT VIOLATED: dropping Waiting after wait-future reclaim double checked in or leaked server (iteration {})",
                    i
                );
                assert_eq!(
                    active, 0,
                    "INVARIANT VIOLATED: server stayed active after Waiting drop (iteration {})",
                    i
                );
            }
            assert_same_identities(
                std::slice::from_ref(&expected),
                &idle_set,
                &format!("wait-future post-drop iteration {}", i),
            );
        }
        ok += 1;
    }

    println!("QUEUED_WAIT_FUTURE_TRIALS {}", iterations);
    println!("QUEUED_WAIT_FUTURE_OK {}", ok);
    println!("QUEUED_WAIT_FUTURE_LEAK_COUNTER n={}", iterations - ok);
    println!(
        "CONSERVATION_WAIT_FUTURE created={} active={} idle={} closed=0 drift={}",
        total_created,
        total_active,
        total_idle,
        total_created as isize - (total_active + total_idle) as isize
    );
}
