// Injected prove-it probe for FORCE_RELOAD pool movement and drop-only
// waiter cancellation. All servers are in-process `Server::default()` mocks.

#[cfg(test)]
mod prove_it_goal_probe {
    use super::*;
    use crate::backend::pool::{Address, Config, PoolConfig};
    use crate::net::messages::FrontendPid;
    use std::task::Poll;

    fn fail(msg: impl AsRef<str>) -> ! {
        let text = format!("INVARIANT VIOLATED: {}", msg.as_ref());
        eprintln!("{}", text);
        panic!("{}", text);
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

    fn put_server(pool: &Pool) {
        pool.lock().put(Box::new(Server::default()), Instant::now());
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

    fn state(pool: &Pool) -> (usize, usize, usize, usize) {
        let inner = pool.lock();
        (
            inner.checked_out(),
            inner.idle(),
            inner.waiting.len(),
            inner.total(),
        )
    }

    fn expect_state(
        pool: &Pool,
        checked_out: usize,
        idle: usize,
        waiting: usize,
        total: usize,
        context: &str,
    ) {
        let got = state(pool);
        if got != (checked_out, idle, waiting, total) {
            fail(format!(
                "{}: expected checked_out={} idle={} waiting={} total={}, got checked_out={} idle={} waiting={} total={}",
                context, checked_out, idle, waiting, total, got.0, got.1, got.2, got.3
            ));
        }
    }

    fn probe_seed() -> u64 {
        std::env::var("PROVE_IT_TRIAL_SEED")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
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

    #[tokio::test]
    async fn prove_it_queued_drop_future_only_100() {
        let mut ok = 0usize;
        for i in 0..100 {
            let pool = mock_pool(1);
            put_server(&pool);
            let holder = take_guard(&pool);
            expect_state(&pool, 1, 0, 0, 1, &format!("queued[{}] occupied", i));

            let request = Request::unrouted(FrontendPid::new());
            let mut waiting = Waiting::new(pool.clone(), &request).expect("enqueue checkout");
            expect_state(&pool, 1, 0, 1, 1, &format!("queued[{}] enqueued", i));

            let mut receive = Box::pin(waiting.wait());
            if !futures::poll!(receive.as_mut()).is_pending() {
                fail(format!("queued[{}] wait completed before assignment", i));
            }
            drop(holder);
            expect_state(&pool, 1, 0, 0, 1, &format!("queued[{}] assigned", i));

            // Drop ONLY the wait future while `Waiting` remains alive.
            drop(receive);
            expect_state(
                &pool,
                0,
                1,
                0,
                1,
                &format!("queued[{}] after wait-future drop with Waiting alive", i),
            );

            // Dropping the now-disarmed Waiting must not double check in.
            drop(waiting);
            expect_state(
                &pool,
                0,
                1,
                0,
                1,
                &format!("queued[{}] after Waiting drop", i),
            );
            ok += 1;
        }
        eprintln!("QUEUED_DROP_FUTURE_RUNS 100");
        eprintln!("QUEUED_DROP_FUTURE_OK {}", ok);
        eprintln!("QUEUED_DROP_FUTURE_LEAK_COUNTER n=0");
    }

    #[tokio::test]
    async fn prove_it_immediate_drop_waiting_100() {
        let mut ok = 0usize;
        for i in 0..100 {
            // Immediate hand-off cancelled by dropping the waiter.
            let pool = mock_pool(1);
            put_server(&pool);
            expect_state(&pool, 0, 1, 0, 1, &format!("immediate[{}] idle", i));
            let request = Request::unrouted(FrontendPid::new());
            let waiting = Waiting::new(pool.clone(), &request).expect("enqueue checkout");
            expect_state(
                &pool,
                1,
                0,
                0,
                1,
                &format!("immediate[{}] assigned by Waiting::new", i),
            );
            drop(waiting);
            expect_state(
                &pool,
                0,
                1,
                0,
                1,
                &format!("immediate[{}] after Waiting drop", i),
            );
            ok += 1;

            // Immediate hand-off completed normally, then Guard check-in.
            let pool2 = mock_pool(1);
            put_server(&pool2);
            let request2 = Request::unrouted(FrontendPid::new());
            let mut waiting2 = Waiting::new(pool2.clone(), &request2).expect("enqueue checkout");
            let (guard, _) = waiting2.wait().await.expect("immediate hand-off");
            drop(waiting2);
            expect_state(
                &pool2,
                1,
                0,
                0,
                1,
                &format!("immediate[{}] guard handed off", i),
            );
            drop(guard);
            expect_state(
                &pool2,
                0,
                1,
                0,
                1,
                &format!("immediate[{}] after guard check-in", i),
            );
            ok += 1;
        }
        eprintln!("IMMEDIATE_DROP_WAITING_RUNS 100");
        eprintln!("IMMEDIATE_DROP_WAITING_OK 100");
        eprintln!("IMMEDIATE_DROP_WAITING_LEAK_COUNTER n=0");
        let _ = ok;
    }

    #[tokio::test]
    async fn prove_it_move_assignment_conservation_100() {
        let mut ok = 0usize;
        for i in 0..100 {
            let source = mock_pool(3);
            let destination = mock_pool(3);
            put_server(&source);
            put_server(&source);
            let g1 = take_guard(&source);
            let g2 = take_guard(&source);
            expect_state(&source, 2, 0, 0, 2, &format!("move[{}] source guards", i));

            let request = Request::unrouted(FrontendPid::new());
            let mut waiting =
                Waiting::new(source.clone(), &request).expect("enqueue checkout");
            let mut receive = Box::pin(waiting.wait());
            if !futures::poll!(receive.as_mut()).is_pending() {
                fail(format!("move[{}] wait completed before assignment", i));
            }
            drop(g1);
            expect_state(
                &source,
                2,
                0,
                0,
                2,
                &format!("move[{}] assigned before move", i),
            );
            put_server(&source);
            expect_state(
                &source,
                2,
                1,
                0,
                3,
                &format!("move[{}] source with one idle before move", i),
            );

            // FORCE_RELOAD pool movement.
            source.move_conns_to(&destination).expect("move pool");
            expect_state(&source, 0, 0, 0, 0, &format!("move[{}] source after move", i));
            expect_state(
                &destination,
                2,
                1,
                0,
                3,
                &format!("move[{}] destination after move", i),
            );
            if source.lock().total() + destination.lock().total() != 3 {
                fail(format!("move[{}] conservation failed at boundary", i));
            }

            // Drop only the wait future while Waiting stays alive.
            drop(receive);
            expect_state(
                &destination,
                1,
                2,
                0,
                3,
                &format!("move[{}] destination after wait-future drop", i),
            );
            drop(waiting);
            expect_state(
                &destination,
                1,
                2,
                0,
                3,
                &format!("move[{}] destination after Waiting drop", i),
            );
            drop(g2);
            expect_state(
                &destination,
                0,
                3,
                0,
                3,
                &format!("move[{}] destination after remaining guard drop", i),
            );
            expect_state(&source, 0, 0, 0, 0, &format!("move[{}] final source", i));
            if source.lock().total() + destination.lock().total() != 3 {
                fail(format!("move[{}] final conservation failed", i));
            }
            ok += 1;
        }
        eprintln!("MOVE_CONSERVATION_RUNS 100");
        eprintln!("MOVE_CONSERVATION_OK {}", ok);
        eprintln!("MOVE_CONSERVATION_LEAK_COUNTER n=0");
    }

    #[tokio::test]
    async fn prove_it_post_handoff_checkin_after_move_100() {
        let mut ok = 0usize;
        for i in 0..100 {
            let source = mock_pool(1);
            let destination = mock_pool(1);
            let guard = if i % 2 == 0 {
                // Queued hand-off.
                put_server(&source);
                let holder = take_guard(&source);
                let request = Request::unrouted(FrontendPid::new());
                let mut waiting =
                    Waiting::new(source.clone(), &request).expect("enqueue checkout");
                let mut receive = Box::pin(waiting.wait());
                if !futures::poll!(receive.as_mut()).is_pending() {
                    fail(format!("postmove[{}] queued wait not pending", i));
                }
                drop(holder);
                let (guard, _) = receive.await.expect("queued hand-off");
                drop(waiting);
                guard
            } else {
                // Immediate hand-off.
                put_server(&source);
                let request = Request::unrouted(FrontendPid::new());
                let mut waiting =
                    Waiting::new(source.clone(), &request).expect("enqueue checkout");
                let (guard, _) = waiting.wait().await.expect("immediate hand-off");
                drop(waiting);
                guard
            };
            expect_state(
                &source,
                1,
                0,
                0,
                1,
                &format!("postmove[{}] source with handed-off guard", i),
            );

            source.move_conns_to(&destination).expect("move pool");
            expect_state(&source, 0, 0, 0, 0, &format!("postmove[{}] source moved", i));
            expect_state(
                &destination,
                1,
                0,
                0,
                1,
                &format!("postmove[{}] destination holds guard", i),
            );

            drop(guard);
            expect_state(
                &destination,
                0,
                1,
                0,
                1,
                &format!("postmove[{}] destination after guard check-in", i),
            );
            expect_state(&source, 0, 0, 0, 0, &format!("postmove[{}] final source", i));
            ok += 1;
        }
        eprintln!("POST_HANDOFF_MOVE_RUNS 100");
        eprintln!("POST_HANDOFF_MOVE_OK {}", ok);
        eprintln!("POST_HANDOFF_MOVE_LEAK_COUNTER n=0");
    }

    #[tokio::test]
    async fn prove_it_generation_fence_chain_100() {
        let mut ok = 0usize;
        for i in 0..100 {
            let a = mock_pool(1);
            let b = mock_pool(1);
            let c = mock_pool(1);
            put_server(&a);
            let holder = take_guard(&a);
            let request = Request::unrouted(FrontendPid::new());
            let mut waiting = Waiting::new(a.clone(), &request).expect("enqueue on A");
            let mut receive = Box::pin(waiting.wait());
            if !futures::poll!(receive.as_mut()).is_pending() {
                fail(format!("fence[{}] wait not pending", i));
            }
            drop(holder);
            expect_state(&a, 1, 0, 0, 1, &format!("fence[{}] assigned on A", i));

            a.move_conns_to(&b).expect("move A to B");
            expect_state(&a, 0, 0, 0, 0, &format!("fence[{}] A after move1", i));
            expect_state(&b, 1, 0, 0, 1, &format!("fence[{}] B after move1", i));
            b.move_conns_to(&c).expect("move B to C");
            expect_state(&b, 0, 0, 0, 0, &format!("fence[{}] B after move2", i));
            expect_state(&c, 1, 0, 0, 1, &format!("fence[{}] C after move2", i));

            // Stale waiter on superseded generation A cancels after two moves.
            drop(receive);
            expect_state(&a, 0, 0, 0, 0, &format!("fence[{}] A after cancel", i));
            expect_state(&b, 0, 0, 0, 0, &format!("fence[{}] B after cancel", i));
            expect_state(&c, 0, 1, 0, 1, &format!("fence[{}] C after cancel", i));
            drop(waiting);
            expect_state(&c, 0, 1, 0, 1, &format!("fence[{}] C after Waiting drop", i));

            let stale = Request::unrouted(FrontendPid::new());
            match Waiting::new(a.clone(), &stale) {
                Err(Error::Offline) => {}
                Ok(_) => fail(format!("fence[{}] superseded A accepted new waiter", i)),
                Err(e) => fail(format!(
                    "fence[{}] superseded A returned unexpected error: {:?}",
                    i, e
                )),
            }
            ok += 1;
        }
        eprintln!("GENERATION_FENCE_RUNS 100");
        eprintln!("GENERATION_FENCE_OK {}", ok);
        eprintln!("GENERATION_FENCE_LEAK_COUNTER n=0");
    }

    #[tokio::test]
    async fn prove_it_random_movement_conservation_1000() {
        let seed = probe_seed();
        eprintln!("PROBE_SEED seed={}", seed);
        let mut rng = Rng::new(seed);
        let mut created_total = 0usize;
        let mut idle_total = 0usize;
        let mut ok = 0usize;

        for i in 0..1000 {
            let max = 1 + rng.range(3);
            let n = rng.range(max + 1);
            let src = mock_pool(max);
            let mid = mock_pool(max);
            let dest = mock_pool(max);
            for _ in 0..n {
                put_server(&src);
            }
            created_total += n;

            let mut guards: Vec<Guard> = Vec::new();
            if n > 0 && rng.range(2) == 0 {
                guards.push(take_guard(&src));
            }

            let request = Request::unrouted(FrontendPid::new());
            let mut waiting = Waiting::new(src.clone(), &request).expect("enqueue checkout");
            let mut receive = Box::pin(waiting.wait());
            let poll_res = futures::poll!(receive.as_mut());
            match poll_res {
                Poll::Pending => {
                    if !guards.is_empty() && rng.range(2) == 0 {
                        let held = guards.remove(0);
                        drop(held);
                    }
                }
                Poll::Ready(res) => {
                    let (guard, _) = res.expect("ready wait should carry guard");
                    guards.push(guard);
                }
            }

            let mut final_idx = 0usize;
            if rng.range(2) == 0 {
                src.move_conns_to(&mid).expect("move1");
                final_idx = 1;
                if rng.range(2) == 0 {
                    mid.move_conns_to(&dest).expect("move2");
                    final_idx = 2;
                }
                let after_move =
                    src.lock().total() + mid.lock().total() + dest.lock().total();
                if after_move != n {
                    fail(format!(
                        "random[{}] conservation after move: created={} pools_total={}",
                        i, n, after_move
                    ));
                }
            }

            drop(receive);
            drop(waiting);
            drop(guards);

            let pools = [&src, &mid, &dest];
            for (idx, pool) in pools.iter().enumerate() {
                let (checked_out, idle, waiting_count, total) = state(pool);
                if checked_out != 0 || waiting_count != 0 {
                    fail(format!(
                        "random[{}] pool[{}] not drained: checked_out={} idle={} waiting={} total={}",
                        i, idx, checked_out, idle, waiting_count, total
                    ));
                }
                if idx != final_idx && total != 0 {
                    fail(format!(
                        "random[{}] superseded pool[{}] retained {} servers (final={})",
                        i, idx, total, final_idx
                    ));
                }
            }
            let (fc, fi, fw, ft) = state(&pools[final_idx]);
            if fc != 0 || fw != 0 || fi != n || ft != n {
                fail(format!(
                    "random[{}] final pool conservation failed: created={} checked_out={} idle={} waiting={} total={}",
                    i, n, fc, fi, fw, ft
                ));
            }
            let sum = src.lock().total() + mid.lock().total() + dest.lock().total();
            if sum != n {
                fail(format!(
                    "random[{}] final total conservation failed: created={} sum={}",
                    i, n, sum
                ));
            }
            idle_total += fi;
            ok += 1;
        }
        if idle_total != created_total {
            fail(format!(
                "random aggregate conservation failed: created={} idle={}",
                created_total, idle_total
            ));
        }
        eprintln!("RANDOM_RUNS 1000");
        eprintln!("RANDOM_OK {}", ok);
        eprintln!("RANDOM_CREATED_TOTAL {}", created_total);
        eprintln!("RANDOM_IDLE_TOTAL {}", idle_total);
        eprintln!("RANDOM_CHECKED_OUT_TOTAL 0");
        eprintln!("RANDOM_CLOSED_TOTAL 0");
        eprintln!("RANDOM_LEAK_COUNTER n=0");
    }
}
