
// ---- prove-it injected probe (experiment 01a2ceb0-b60c-722d-a194-47d6161ebe5f) ----
#[cfg(test)]
mod prove_it_capacity_stress_probe_01a2ceb0 {
    use super::*;
    use crate::backend::pool::{Address, Config, PoolConfig};
    use crate::net::messages::FrontendPid;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::time::{Duration, timeout};

    const MAX: usize = 4;
    const ITERS: usize = 200;

    struct Prng(u64);
    impl Prng {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }
        fn below(&mut self, n: u64) -> u64 {
            if n == 0 { 0 } else { self.next() % n }
        }
    }

    type WaitFut = Pin<Box<dyn Future<Output = Result<(Guard, Instant), Error>> + Send>>;

    enum Pending {
        // Waiter registered but never polled (immediate or queued hand-off may land in it).
        Unpolled(Waiting),
        // Waiter whose wait future has been polled at least once.
        Polled(WaitFut),
    }

    fn counts(pool: &Pool) -> (usize, usize, usize, usize) {
        let g = pool.lock();
        let closed = g.errors + g.force_close + g.out_of_sync;
        (g.checked_out(), g.idle(), closed, g.waiting.len())
    }

    fn check_conservation(pool: &Pool, created: usize, iter: usize, phase: &str) {
        let (active, idle, closed, _) = counts(pool);
        if created != active + idle + closed {
            panic!(
                "INVARIANT VIOLATED: conservation created({created}) != active({active}) + idle({idle}) + closed({closed}) at iter {iter} phase {phase}"
            );
        }
    }

    fn check_end(pool: &Pool, created: usize, baseline_capacity: usize, prev_capacity: &mut usize, iter: usize, phase: &str) {
        check_conservation(pool, created, iter, phase);
        let (active, idle, closed, waiting) = counts(pool);
        if active != 0 {
            panic!(
                "INVARIANT VIOLATED: orphaned server slot: {active} server(s) still checked out with no live holder at end of iter {iter} phase {phase}"
            );
        }
        if waiting != 0 {
            panic!("INVARIANT VIOLATED: orphaned waiter: {waiting} waiter(s) remain queued at end of iter {iter} phase {phase}");
        }
        let capacity = active + idle;
        if capacity < *prev_capacity || capacity < baseline_capacity || closed != 0 {
            panic!(
                "INVARIANT VIOLATED: capacity decreased: usable {capacity} (prev {prev_capacity}, baseline {baseline_capacity}, closed {closed}) at iter {iter} phase {phase}"
            );
        }
        *prev_capacity = capacity;
    }

    fn poll_once(fut: &mut WaitFut) -> std::task::Poll<Result<(Guard, Instant), Error>> {
        let waker = futures::task::noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        fut.as_mut().poll(&mut cx)
    }

    fn polled(pool: &Pool) -> WaitFut {
        let pool = pool.clone();
        Box::pin(async move {
            let request = Request::unrouted(FrontendPid::new());
            let mut waiting = Waiting::new(pool, &request)?;
            waiting.wait().await
        })
    }

    /// Obtain all MAX servers through the public waiter path; returns guards.
    async fn checkout_max(pool: &Pool) -> Vec<Guard> {
        let mut guards = Vec::new();
        for i in 0..MAX {
            let request = Request::unrouted(FrontendPid::new());
            let mut waiting = Waiting::new(pool.clone(), &request).expect("enqueue checkout");
            match timeout(Duration::from_millis(500), waiting.wait()).await {
                Ok(Ok((g, _))) => guards.push(g),
                other => panic!(
                    "INVARIANT VIOLATED: capacity reduced: checkout #{} of {MAX} failed ({:?})",
                    i + 1,
                    other.map(|r| r.map(|_| ()))
                ),
            }
        }
        guards
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn prove_it_racing_drops_preserve_pool_capacity() {
        let seed: u64 = std::env::var("PROVE_IT_TRIAL_SEED")
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(1);
        println!("PROVE_IT_SEED={seed}");
        let mut rng = Prng(seed);

        let pool = Pool::new(&PoolConfig {
            address: Address::new_test(),
            config: Config { max: MAX, min: 0, ..Config::default() },
        });
        pool.lock().online = true;
        for _ in 0..MAX {
            pool.lock().put(Box::new(Server::default()), Instant::now());
        }
        let created = MAX;

        // Baseline: the pool can hand out MAX servers.
        let baseline = checkout_max(&pool).await;
        let baseline_capacity = baseline.len();
        drop(baseline);
        let mut prev_capacity = 0usize;
        check_end(&pool, created, baseline_capacity, &mut prev_capacity, 0, "baseline");
        println!("PROVE_IT_BASELINE_CAPACITY={baseline_capacity}");

        let mut queued_handoffs_dropped = 0usize;
        let mut immediate_handoffs_dropped = 0usize;
        let mut iterations = 0usize;

        for iter in 1..=ITERS {
            // ---- Phase A: seeded interleaving (single task) ----
            let mut holders: Vec<Guard> = Vec::new();
            let mut pending: Vec<Pending> = Vec::new();
            let steps = 20 + rng.below(20) as usize;
            for _ in 0..steps {
                match rng.below(5) {
                    0 => {
                        // New unpolled waiter: immediate hand-off if idle, else queued.
                        let had_idle = pool.lock().idle() > 0;
                        let request = Request::unrouted(FrontendPid::new());
                        let w = Waiting::new(pool.clone(), &request).expect("enqueue");
                        if had_idle { immediate_handoffs_dropped += 1; }
                        pending.push(Pending::Unpolled(w));
                    }
                    1 => {
                        let mut f = polled(&pool);
                        match poll_once(&mut f) {
                            std::task::Poll::Ready(Ok((g, _))) => {
                                if rng.below(2) == 0 { holders.push(g) } else { drop(g) }
                            }
                            std::task::Poll::Ready(Err(e)) => panic!("unexpected checkout error {e:?}"),
                            std::task::Poll::Pending => pending.push(Pending::Polled(f)),
                        }
                    }
                    2 => {
                        // Release a holder: queued hand-off to the next waiter.
                        if !holders.is_empty() {
                            let i = rng.below(holders.len() as u64) as usize;
                            drop(holders.swap_remove(i));
                        }
                    }
                    3 => {
                        // Drop (disconnect) a random pending waiter.
                        if !pending.is_empty() {
                            let i = rng.below(pending.len() as u64) as usize;
                            match pending.swap_remove(i) {
                                Pending::Unpolled(w) => drop(w),
                                Pending::Polled(f) => drop(f),
                            }
                            queued_handoffs_dropped += 1;
                        }
                    }
                    _ => {
                        // Poll a random polled waiter; receive if assigned.
                        if !pending.is_empty() {
                            let i = rng.below(pending.len() as u64) as usize;
                            if let Pending::Polled(f) = &mut pending[i] {
                                if let std::task::Poll::Ready(r) = poll_once(f) {
                                    pending.swap_remove(i);
                                    let (g, _) = r.expect("checkout");
                                    holders.push(g);
                                }
                            }
                        }
                    }
                }
                check_conservation(&pool, created, iter, "A-step");
            }
            // Tear down in random order: interleave releasing holders (which hands
            // servers to still-queued waiters) with dropping those waiters.
            while !holders.is_empty() || !pending.is_empty() {
                if !holders.is_empty() && (pending.is_empty() || rng.below(2) == 0) {
                    let i = rng.below(holders.len() as u64) as usize;
                    drop(holders.swap_remove(i));
                } else {
                    let i = rng.below(pending.len() as u64) as usize;
                    match pending.swap_remove(i) {
                        Pending::Unpolled(w) => drop(w),
                        Pending::Polled(f) => drop(f),
                    }
                    queued_handoffs_dropped += 1;
                }
                check_conservation(&pool, created, iter, "A-teardown");
            }
            check_end(&pool, created, baseline_capacity, &mut prev_capacity, iter, "A-end");

            // ---- Phase B: real multi-threaded race of aborts vs wakeups ----
            let held = checkout_max(&pool).await;
            let n_waiters = 2 + rng.below(8) as usize;
            let received = Arc::new(AtomicUsize::new(0));
            let mut tasks = Vec::new();
            for _ in 0..n_waiters {
                let p = pool.clone();
                let rcv = received.clone();
                let hold_yields = rng.below(4);
                let to_us = 1 + rng.below(300);
                tasks.push(tokio::spawn(async move {
                    let request = Request::unrouted(FrontendPid::new());
                    let mut waiting = Waiting::new(p, &request).expect("enqueue");
                    if let Ok(Ok((g, _))) = timeout(Duration::from_micros(to_us), waiting.wait()).await {
                        rcv.fetch_add(1, Ordering::Relaxed);
                        for _ in 0..hold_yields { tokio::task::yield_now().await; }
                        drop(g);
                    }
                }));
            }
            let mut releasers = Vec::new();
            for g in held {
                let y = rng.below(6);
                releasers.push(tokio::spawn(async move {
                    for _ in 0..y { tokio::task::yield_now().await; }
                    drop(g);
                }));
            }
            let mut abort_order: Vec<usize> = (0..tasks.len()).collect();
            for i in (1..abort_order.len()).rev() {
                let j = rng.below(i as u64 + 1) as usize;
                abort_order.swap(i, j);
            }
            for idx in abort_order.iter().take(tasks.len() / 2) {
                for _ in 0..rng.below(3) { tokio::task::yield_now().await; }
                tasks[*idx].abort();
            }
            for r in releasers { r.await.expect("releaser task"); }
            for t in tasks {
                if let Err(e) = t.await {
                    if !e.is_cancelled() { panic!("waiter task panicked: {e:?}"); }
                }
            }
            check_end(&pool, created, baseline_capacity, &mut prev_capacity, iter, "B-end");
            iterations += 1;
        }

        // Final: capacity equal to baseline and nothing orphaned.
        let after = checkout_max(&pool).await;
        let final_capacity = after.len();
        let idle_left = pool.lock().idle();
        drop(after);
        if final_capacity != baseline_capacity || idle_left != 0 {
            panic!("INVARIANT VIOLATED: capacity reduced: final {final_capacity} vs baseline {baseline_capacity}");
        }
        check_end(&pool, created, baseline_capacity, &mut prev_capacity, ITERS + 1, "final");
        println!("PROVE_IT_ITERATIONS={iterations}");
        println!("PROVE_IT_QUEUED_OR_PENDING_DROPS={queued_handoffs_dropped}");
        println!("PROVE_IT_IMMEDIATE_HANDOFF_DROPS={immediate_handoffs_dropped}");
        println!("PROVE_IT_FINAL_CAPACITY={final_capacity}");
    }
}
