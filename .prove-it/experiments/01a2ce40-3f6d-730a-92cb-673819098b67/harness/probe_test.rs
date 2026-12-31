//! Temporary prove-it M1.3 probe (injected as `pool::prove_it_m13_probe`;
//! restored on exit). All servers are in-process `Server::default()` mocks.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Instant as StdInstant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use tokio::time::Instant;

use crate::backend::Server;
use crate::backend::pool::waiting::Waiting;
use crate::backend::pool::{Address, Config, Error, Guard, Pool, PoolConfig, Request};
use crate::net::messages::FrontendPid;

const DEFAULT_COMMIT: &str = "e51f3d6caa34a75537b860e289af6cd63d48af8e";
const SOURCE_COMMIT: &str = "20c05dde";
const DEFAULT_DIGEST: &str =
    "sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7";

fn env_or(name: &str, default: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.to_string())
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

fn snapshot(pool: &Pool) -> Value {
    let (checked_out, idle, waiting, total, taken_set) = {
        let g = pool.lock();
        let mut set: Vec<i32> = g.cancel_keys().map(|k| k.pid()).collect();
        set.sort_unstable();
        (g.checked_out(), g.idle(), g.waiting.len(), g.total(), set)
    };
    let st = pool.state();
    json!({
        "checked_out": checked_out,
        "idle": idle,
        "waiting": waiting,
        "total": total,
        "taken_count": taken_set.len(),
        "taken_set": taken_set,
        "state_checked_out": st.checked_out,
        "state_idle": st.idle,
    })
}

fn u(v: &Value, key: &str) -> u64 {
    v.get(key).and_then(|x| x.as_u64()).unwrap_or(u64::MAX)
}

fn i(v: &Value, key: &str) -> i64 {
    v.get(key).and_then(|x| x.as_i64()).unwrap_or(i64::MIN)
}

struct TraceLog {
    start: StdInstant,
    wall_start_ns: u64,
    events: Mutex<Vec<Value>>,
    wakes: AtomicUsize,
}

impl TraceLog {
    fn new() -> Arc<Self> {
        let wall = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        Arc::new(Self {
            start: StdInstant::now(),
            wall_start_ns: wall,
            events: Mutex::new(Vec::new()),
            wakes: AtomicUsize::new(0),
        })
    }

    fn elapsed_ns(&self) -> u64 {
        self.start.elapsed().as_nanos() as u64
    }

    fn log(&self, event: &str, future: &str, state: Value, detail: Value) -> Value {
        let elapsed = self.elapsed_ns();
        let mut events = self.events.lock().unwrap();
        let seq = events.len() + 1;
        let entry = json!({
            "seq": seq,
            "event": event,
            "future": future,
            "elapsed_ns": elapsed,
            "wall_unix_ns": self.wall_start_ns.saturating_add(elapsed),
            "state": state,
            "detail": detail,
        });
        events.push(entry.clone());
        entry
    }

    fn events(&self) -> Vec<Value> {
        self.events.lock().unwrap().clone()
    }

    fn wakeups(&self) -> usize {
        self.wakes.load(Ordering::SeqCst)
    }
}

struct LogWaker(Arc<TraceLog>);
impl Wake for LogWaker {
    fn wake(self: Arc<Self>) {
        self.0.wakes.fetch_add(1, Ordering::SeqCst);
        self.0.log(
            "WAKE",
            "wait_future",
            Value::Null,
            json!({"waker": "prove_it_m13_tracing_waker"}),
        );
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.wakes.fetch_add(1, Ordering::SeqCst);
        self.0.log(
            "WAKE",
            "wait_future",
            Value::Null,
            json!({"waker": "prove_it_m13_tracing_waker"}),
        );
    }
}

fn run_window(seed: u64, run_idx: usize, enforce: bool) -> Value {
    let pool = mock_pool(1);

    // 1. Occupy the single max=1 slot with a mock server held by a Guard.
    let holder = {
        pool.lock().put(Box::new(Server::default()), Instant::now());
        let mut inner = pool.lock();
        let server = inner
            .take(&Request::default())
            .expect("take mock server")
            .expect("mock server available");
        Guard::new(pool.clone(), server, Instant::now())
    };
    let occupied = snapshot(&pool);
    let occupied_ok = u(&occupied, "checked_out") == 1
        && u(&occupied, "idle") == 0
        && u(&occupied, "waiting") == 0
        && u(&occupied, "total") == 1;

    // 2. Enqueue waiter (Waiting::new registers through Inner::add_waiter).
    let request = Request::unrouted(FrontendPid::new());
    let mut waiting = Waiting::new(pool.clone(), &request).expect("enqueue checkout");
    let enqueued = snapshot(&pool);
    let enqueued_ok = u(&enqueued, "waiting") == 1
        && u(&enqueued, "checked_out") == 1
        && u(&enqueued, "idle") == 0;

    let tracer = TraceLog::new();
    let waker = Waker::from(Arc::new(LogWaker(tracer.clone())));
    let mut cx = Context::from_waker(&waker);

    // 3. Poll wait() once to Pending; it registers the oneshot receiver.
    let mut receive = Box::pin(waiting.wait());
    let before_poll = snapshot(&pool);
    tracer.log(
        "POLL_START",
        "wait_future",
        before_poll.clone(),
        json!({"poll": 1}),
    );
    let poll_res = receive.as_mut().poll(&mut cx);
    let pending = matches!(poll_res, Poll::Pending);
    let after_poll = snapshot(&pool);
    tracer.log(
        "POLL_END",
        "wait_future",
        after_poll.clone(),
        json!({"poll": 1, "pending": pending}),
    );

    // 4. Drop holder; the assigned server is handed to the waiter (Taken),
    // waking the wait future without polling it again.
    tracer.log(
        "HANDOFF_DROP_HOLDER",
        "holder_guard",
        after_poll,
        json!({"action": "drop(holder)", "poll_count": 1}),
    );
    drop(holder);
    let pre_drop = snapshot(&pool);
    // Active guards after holder drop = 0; leak counter is |Taken| - active.
    let pre_leak = i(&pre_drop, "checked_out");
    tracer.log(
        "WINDOW_STATE_PRE_DROP",
        "pool",
        pre_drop.clone(),
        json!({
            "active_guards": 0,
            "leak_counter": pre_leak,
            "polls": 1,
            "pending_before_handoff": pending,
            "wakeups": tracer.wakeups(),
        }),
    );
    let pre_drop_ok = pending
        && u(&pre_drop, "checked_out") == 1
        && u(&pre_drop, "idle") == 0
        && u(&pre_drop, "waiting") == 0
        && u(&pre_drop, "taken_count") == 1
        && pre_leak == 1;

    // 5. Drop the wait() future BEFORE its next poll.
    tracer.log(
        "DROP_FUTURE",
        "wait_future",
        pre_drop.clone(),
        json!({
            "drop_point": "post_assignment_pre_next_poll",
            "polls": 1,
            "wakeups": tracer.wakeups(),
        }),
    );
    drop(receive);
    let after_future = snapshot(&pool);
    let future_leak = i(&after_future, "checked_out");
    tracer.log(
        "OBSERVE_AFTER_FUTURE_DROP",
        "pool",
        after_future.clone(),
        json!({
            "active_guards": 0,
            "leak_counter": future_leak,
            "waiting_owner_alive": true,
        }),
    );
    // Drop ONLY the wait() future while `Waiting` is still alive. The
    // WaitCancellationGuard must reclaim the already-assigned server here,
    // independently of Waiting::drop.
    drop(waiting);
    let post = snapshot(&pool);
    let post_leak = i(&post, "checked_out");
    tracer.log(
        "OBSERVE_AFTER_WAITING_DROP",
        "pool",
        post.clone(),
        json!({"active_guards": 0, "leak_counter": post_leak}),
    );

    let future_ok = u(&after_future, "checked_out") == 0
        && u(&after_future, "idle") == 1
        && u(&after_future, "waiting") == 0
        && u(&after_future, "taken_count") == 0
        && future_leak == 0;
    let post_ok = u(&post, "checked_out") == 0
        && u(&post, "idle") == 1
        && u(&post, "waiting") == 0
        && u(&post, "taken_count") == 0
        && post_leak == 0;
    let pass = occupied_ok && enqueued_ok && pre_drop_ok && future_ok && post_ok;
    let wakeups = tracer.wakeups();

    let window_state = json!({
        "occupied_max1": {
            "checked_out": occupied["checked_out"],
            "idle": occupied["idle"],
            "waiting": occupied["waiting"],
            "total": occupied["total"],
        },
        "waiter_enqueued_via_add_waiter": {
            "waiting": enqueued["waiting"],
            "checked_out": enqueued["checked_out"],
            "idle": enqueued["idle"],
        },
        "pre_drop": {
            "checked_out": pre_drop["checked_out"],
            "idle": pre_drop["idle"],
            "waiting": pre_drop["waiting"],
            "taken_count": pre_drop["taken_count"],
            "taken_set": pre_drop["taken_set"],
            "backend_in_taken": u(&pre_drop, "taken_count") == 1,
            "active_guards": 0,
            "leak_counter": pre_leak,
            "polls": 1,
            "pending_before_handoff": pending,
            "wakeups": wakeups,
        },
        "post_drop": {
            "checked_out": after_future["checked_out"],
            "idle": after_future["idle"],
            "waiting": after_future["waiting"],
            "taken_count": after_future["taken_count"],
            "taken_set": after_future["taken_set"],
            "leak_counter": future_leak,
            "waiting_owner_alive": true,
        },
        "after_waiting_drop": {
            "checked_out": post["checked_out"],
            "idle": post["idle"],
            "waiting": post["waiting"],
            "taken_count": post["taken_count"],
            "taken_set": post["taken_set"],
            "leak_counter": post_leak,
        },
    });

    let record = json!({
        "schema_version": 1,
        "run": run_idx,
        "seed": seed,
        "pass": pass,
        "world_model": "pgdog-pool-waiter-checkin-model",
        "commit_sha": env_or("PROVE_IT_COMMIT_SHA", DEFAULT_COMMIT),
        "source_commit": env_or("PROVE_IT_SOURCE_COMMIT", SOURCE_COMMIT),
        "image_digest": env_or("PROVE_IT_IMAGE_DIGEST", DEFAULT_DIGEST),
        "counts": {
            "created": 1,
            "active_guards": 0,
            "idle": u(&after_future, "idle"),
            "closed": 0,
            "taken_before_drop": u(&pre_drop, "taken_count"),
            "taken_after_drop": u(&after_future, "taken_count"),
            "taken_after_waiting_drop": u(&post, "taken_count"),
            "leak_counter_before_drop": pre_leak,
            "leak_counter_after_drop": future_leak,
            "leak_counter_after_waiting_drop": post_leak,
        },
        "taken_backend_set_before_drop": pre_drop["taken_set"],
        "taken_backend_set_after_drop": after_future["taken_set"],
        "taken_backend_set_after_waiting_drop": post["taken_set"],
        "leak_counter_before_drop": pre_leak,
        "leak_counter_after_drop": future_leak,
        "leak_counter_after_waiting_drop": post_leak,
        "window_state": window_state,
        "poll_trace": tracer.events(),
        "wall_clock": {
            "start_unix_ns": tracer.wall_start_ns,
            "duration_ns": tracer.elapsed_ns(),
        },
    });

    println!("M13_RECORD_JSON {}", serde_json::to_string(&record).unwrap());
    println!(
        "WINDOW_STATE seed={seed} run={run_idx} occupied_max=1 checked_out={} idle={} waiting={} taken={} leak_counter={} polls=1",
        u(&pre_drop, "checked_out"),
        u(&pre_drop, "idle"),
        u(&pre_drop, "waiting"),
        u(&pre_drop, "taken_count"),
        pre_leak
    );
    println!(
        "WINDOW_RESULT seed={seed} run={run_idx} checked_out={} idle={} waiting={} leak_counter={}",
        u(&after_future, "checked_out"),
        u(&after_future, "idle"),
        u(&after_future, "waiting"),
        future_leak
    );
    println!(
        "WINDOW_RESULT_AFTER_WAITING seed={seed} run={run_idx} checked_out={} idle={} waiting={} leak_counter={}",
        u(&post, "checked_out"),
        u(&post, "idle"),
        u(&post, "waiting"),
        post_leak
    );

    if !pass {
        let leak = (future_leak.unsigned_abs()
            + post_leak.unsigned_abs()
            + u(&after_future, "idle").abs_diff(1)
            + u(&post, "idle").abs_diff(1)
            + 1)
        .max(1);
        println!(
            "LEAK_COUNTER n={} seed={seed} run={run_idx} pre_drop_leak={} post_future_checked_out={} post_future_idle={} post_waiting_checked_out={} post_waiting_idle={}",
            leak,
            pre_leak,
            u(&after_future, "checked_out"),
            u(&after_future, "idle"),
            u(&post, "checked_out"),
            u(&post, "idle")
        );
        if enforce {
            panic!(
                "INVARIANT VIOLATED: m13 window run={run_idx} occupied_ok={occupied_ok} enqueued_ok={enqueued_ok} pre_drop_ok={pre_drop_ok} future_drop_ok={future_ok} post_waiting_ok={post_ok} pre_checked_out={} pre_taken={} pre_leak={pre_leak} future_checked_out={} future_idle={} future_taken={} post_waiting_checked_out={} post_waiting_idle={}",
                u(&pre_drop, "checked_out"),
                u(&pre_drop, "taken_count"),
                u(&after_future, "checked_out"),
                u(&after_future, "idle"),
                u(&after_future, "taken_count"),
                u(&post, "checked_out"),
                u(&post, "idle"),
            );
        }
    }
    record
}

/// One deterministic post-assignment/pre-next-poll window run with traces.
#[tokio::test(flavor = "current_thread")]
async fn prove_it_m13_window() {
    let seed = probe_seed();
    println!("PROBE_SEED seed={seed}");
    let idx = std::env::var("PROVE_IT_RUN_INDEX")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);
    run_window(seed, idx, true);
}

/// 1000 seeded randomized occupy/release trials on a mock backend.
/// Oracle: created == active + idle + closed and |Taken| == active, zero drift.
#[tokio::test(flavor = "current_thread")]
async fn prove_it_m13_oracle() {
    let seed = probe_seed();
    println!("PROBE_SEED seed={seed}");
    let mut rng = Rng::new(seed);
    let max = 4 + rng.range(5); // 4..=8
    let pool = mock_pool(max);

    let mut created: u64 = 0;
    let closed: u64 = 0;
    let mut guards: Vec<Guard> = Vec::new();
    let mut conservation_ok = 0usize;
    let mut taken_ok = 0usize;
    let mut drift_sum: i64 = 0;
    let mut occupy_count = 0usize;
    let mut release_count = 0usize;

    for trial in 1..=1000usize {
        let occupy = if guards.is_empty() {
            true
        } else if guards.len() >= max || created >= max as u64 {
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
                let idx = rng.range(guards.len());
                drop(guards.swap_remove(idx));
                release_count += 1;
                op = "release";
            }
        } else {
            let idx = rng.range(guards.len());
            drop(guards.swap_remove(idx));
            release_count += 1;
            op = "release";
        }

        let state = pool.state();
        let active = guards.len() as u64;
        let idle = state.idle as u64;
        let taken = pool.lock().checked_out() as u64;
        let total = state.total as u64;
        let expected_total = created - closed;
        let drift = total as i64 - expected_total as i64;
        drift_sum += drift.abs();
        let conservation = created == active + idle + closed;
        let taken_match = taken == active && state.checked_out as u64 == active;
        let drift_match = drift == 0;

        println!(
            "ORACLE_ROW trial={} op={} created={} active={} idle={} closed={} taken={} total={} drift={}",
            trial, op, created, active, idle, closed, taken, total, drift
        );

        if !(conservation && taken_match && drift_match) {
            let leak = created.abs_diff(active + idle + closed)
                + taken.abs_diff(active)
                + drift.unsigned_abs()
                + 1;
            println!(
                "ORACLE_LEAK_COUNTER n={} trial={} created={} active={} idle={} closed={} taken={} total={} drift={}",
                leak.max(1), trial, created, active, idle, closed, taken, total, drift
            );
            panic!(
                "INVARIANT VIOLATED: m13 occupy/release oracle trial={trial} created={created} active={active} idle={idle} closed={closed} taken={taken} total={total} drift={drift}"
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
            "INVARIANT VIOLATED: m13 occupy/release final drift={final_drift} created={created} closed={closed} total={}",
            final_state.total
        );
    }

    println!("ORACLE_TRIALS 1000");
    println!("ORACLE_CONSERVATION_OK {conservation_ok}");
    println!("ORACLE_TAKEN_OK {taken_ok}");
    println!("ORACLE_DRIFT {drift_sum}");
    println!("ORACLE_LEAK_COUNTER n=0");
    println!("ORACLE_OCCUPY {occupy_count}");
    println!("ORACLE_RELEASE {release_count}");
}
