//! Injected by harness/run.sh (proof-of-It, hypothesis 01a2a2aa-abd0-755e-b576-66604c903711).
//! Falsifies ppw-a1: a frontend waiter cancelled after a backend server has
//! been assigned to its slot must have that server checked back in
//! immediately — no leaked slot, pool conservation preserved.
//! Zero egress: pure in-process pool logic with mock addresses.
use crate::backend::pool::Pool;
use crate::net::messages::FrontendPid;

#[tokio::test(flavor = "current_thread")]
async fn prove_it_invariant_cancel_after_assignment_checks_in() {
    // Replicates waiting.rs::test_cancellation_checks_in_an_assigned_server
    // (max: 1, min: 0) plus explicit conservation checks.
    let pool = Pool::new(&crate::backend::pool::PoolConfig {
        address: crate::backend::pool::Address::new_test(),
        config: crate::backend::pool::Config {
            max: 1,
            min: 0,
            ..Default::default()
        },
    });
    pool.launch();

    // Occupy the single connection with a holder client.
    let holder = pool
        .get(&crate::backend::pool::request::Request::default())
        .await
        .expect("occupy the pool");

    // A second frontend enqueues a checkout waiter that stays pending:
    // no idle connection, pool already at max.
    let request = crate::backend::pool::request::Request::unrouted(FrontendPid::new());
    let mut waiting = crate::backend::pool::waiting::Waiting::new(pool.clone(), &request)
        .expect("enqueue checkout");
    let mut receive = Box::pin(waiting.wait());
    assert!(
        futures::poll!(receive.as_mut()).is_pending(),
        "waiter must be pending while the pool is occupied"
    );

    // The holder releases: the pool checks the server back in and hands it
    // to the waiting waiter immediately (assignment happens before the next
    // poll of the frontend future, as a higher-priority FORCE_RELOAD
    // cancellation would observe).
    drop(holder);
    let state = pool.state();
    assert_eq!(
        state.checked_out, 1,
        "assigned server must be handed to the waiter, not left idle: checked_out={} idle={}",
        state.checked_out, state.idle
    );
    assert_eq!(state.waiting, 0, "waiter must have been served");

    // Cancel: drop the awaiting receive future after assignment but before
    // its next poll. The assigned server MUST be checked back in.
    drop(receive);
    drop(waiting);
    let state = pool.state();
    assert_eq!(
        state.checked_out, 0,
        "ppw-a1 violated: cancelled waiter leaked its assigned server slot: checked_out={}",
        state.checked_out
    );
    assert_eq!(
        state.idle, 1,
        "ppw-a1 violated: cancelled waiter did not check its assigned server back in: idle={}",
        state.idle
    );
    // Conservation: active + idle must equal the pool total (zero leaks).
    let total = pool.lock().total();
    assert_eq!(
        total, state.checked_out + state.idle,
        "ppw-a1 violated: pool conservation failed: total={} != active({}) + idle({})",
        total, state.checked_out, state.idle
    );
}
