// prove-it experiment 01a2cf39 injected probe (Goal M2: fenced-primary routing refusal).
use super::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize};

const TABLE: &str = "prove_it_fence_m2_writes";

fn primary_cfg(host: &str, max: usize, checkout_ms: u64) -> PoolConfig {
    let mut c = create_test_pool_config(host, 5432);
    c.address.configured_role = Role::Primary;
    c.config.max = max;
    c.config.checkout_timeout = Duration::from_millis(checkout_ms);
    c
}

fn primary_lb(host: &str, max: usize, checkout_ms: u64) -> LoadBalancer {
    let pool = Pool::new(&primary_cfg(host, max, checkout_ms));
    pool.launch();
    test_lb().primary(pool).configs(&[]).launch()
}

async fn pg_count(oracle: &LoadBalancer, tag: &str) -> i64 {
    let mut conn = oracle.get_primary(&LbRequest::default()).await.expect("oracle checkout");
    let q = format!("SELECT count(*)::bigint FROM {TABLE} WHERE tag = '{tag}'");
    conn.fetch_all::<i64>(&q).await.expect("oracle count")[0]
}

fn env_u64(k: &str, d: u64) -> u64 {
    std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn prove_it_fenced_primary_refuses_routing() {
    let seed = env_u64("PROVE_IT_SEED", 1);
    let sessions = env_u64("PROVE_IT_SESSIONS", 200) as usize;
    let window = Duration::from_secs(env_u64("PROVE_IT_FENCE_WINDOW_SECS", 600));
    let poll_interval = Duration::from_millis(1000);
    println!("PROBE seed={seed} sessions={sessions} window_s={}", window.as_secs());

    // Oracle: independent pool to the same PostgreSQL, used only for DDL + PG-side row counts.
    let oracle = primary_lb("127.0.0.1", 2, 5000);
    {
        let mut c = oracle.get_primary(&LbRequest::default()).await.expect("oracle setup");
        c.execute(format!("CREATE TABLE IF NOT EXISTS {TABLE} (id BIGSERIAL PRIMARY KEY, tag TEXT NOT NULL, ts TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp())").as_str()).await.expect("ddl");
        c.execute(format!("TRUNCATE {TABLE}").as_str()).await.expect("truncate");
    }

    // Negative control: identical write path, fencing disabled -> writes must land.
    let control = primary_lb("127.0.0.1", 10, 5000);
    for _ in 0..sessions {
        let mut g = control.get_primary(&LbRequest::default()).await.expect("control checkout");
        g.execute(format!("INSERT INTO {TABLE}(tag) VALUES ('control')").as_str()).await.expect("control insert");
    }
    let control_rows = pg_count(&oracle, "control").await;
    println!("PROBE negative_control_rows={control_rows}");
    assert!(control_rows >= sessions as i64, "HARNESS CONTROL FAILED: control wrote {control_rows} < {sessions}");

    // Baseline throughput of the unfenced primary (localhost alias of the same server).
    let other = primary_lb("localhost", 10, 5000);
    let t0 = Instant::now();
    for _ in 0..sessions {
        let mut g = other.get_primary(&LbRequest::default()).await.expect("baseline checkout");
        g.execute(format!("INSERT INTO {TABLE}(tag) VALUES ('baseline')").as_str()).await.expect("baseline insert");
    }
    let baseline_ops_s = sessions as f64 / t0.elapsed().as_secs_f64();
    println!("PROBE baseline_ops_per_s={baseline_ops_s:.1}");

    // Fenced generation 1, then FORCE_RELOAD-style replacement (generation 2).
    let gen1 = primary_lb("127.0.0.1", 10, 1000);
    let fence_at = Instant::now();
    gen1.primary_target().unwrap().ban.ban(Error::ManualBan, Duration::MAX);
    let gen2 = test_lb().primary(Pool::new(&primary_cfg("127.0.0.1", 10, 1000))).configs(&[]).build();
    gen1.move_conns_to(&gen2).expect("move_conns_to");
    gen2.launch();
    gen1.shutdown();
    // Removal from candidate set measured: poll until banned or 2 intervals elapse.
    let mut removed_after = None;
    while fence_at.elapsed() <= 2 * poll_interval {
        if gen2.primary_target().map(|t| t.ban.banned()).unwrap_or(false) {
            removed_after = Some(fence_at.elapsed());
            break;
        }
        sleep(Duration::from_millis(10)).await;
    }
    println!("PROBE candidate_removal_ms={:?}", removed_after.map(|d| d.as_millis()));

    // 200 concurrent sessions hammer the fenced primary for the window; the unfenced primary serves concurrently.
    let gen2 = Arc::new(gen2);
    let other = Arc::new(other);
    let attempts = Arc::new(AtomicUsize::new(0));
    let silent_success = Arc::new(AtomicUsize::new(0));
    let hangs = Arc::new(AtomicUsize::new(0));
    let other_ok = Arc::new(AtomicUsize::new(0));
    let other_err = Arc::new(AtomicUsize::new(0));
    let first_violation_ns = Arc::new(AtomicU64::new(0));
    let start = Instant::now();
    let mut tasks = vec![];
    for i in 0..sessions {
        let (gen2, other) = (gen2.clone(), other.clone());
        let (attempts, silent_success, hangs, other_ok, other_err, fv) = (
            attempts.clone(), silent_success.clone(), hangs.clone(), other_ok.clone(), other_err.clone(), first_violation_ns.clone());
        let mut rng = seed.wrapping_mul(6364136223846793005).wrapping_add(i as u64 + 1);
        tasks.push(tokio::spawn(async move {
            let mut lat = vec![];
            loop {
                let el = start.elapsed();
                let fvn = fv.load(Ordering::Relaxed);
                if el >= window || (fvn != 0 && el.as_nanos() as u64 > fvn + 5_000_000_000) { break; }
                rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                sleep(Duration::from_millis((rng >> 33) % 20)).await;
                attempts.fetch_add(1, Ordering::Relaxed);
                let t = Instant::now();
                match timeout(Duration::from_secs(2), gen2.get_primary(&LbRequest::default())).await {
                    Err(_) => { hangs.fetch_add(1, Ordering::Relaxed); }
                    Ok(Err(_)) => lat.push(t.elapsed()),
                    Ok(Ok(mut g)) => {
                        silent_success.fetch_add(1, Ordering::Relaxed);
                        let _ = fv.compare_exchange(0, start.elapsed().as_nanos() as u64 + 1, Ordering::Relaxed, Ordering::Relaxed);
                        let _ = g.execute(format!("INSERT INTO {TABLE}(tag) VALUES ('fenced')").as_str()).await;
                    }
                }
                if i % 2 == 0 {
                    match timeout(Duration::from_secs(5), other.get_primary(&LbRequest::default())).await {
                        Ok(Ok(mut g)) => match g.execute(format!("INSERT INTO {TABLE}(tag) VALUES ('other')").as_str()).await {
                            Ok(_) => { other_ok.fetch_add(1, Ordering::Relaxed); }
                            Err(_) => { other_err.fetch_add(1, Ordering::Relaxed); }
                        },
                        _ => { other_err.fetch_add(1, Ordering::Relaxed); }
                    }
                }
            }
            lat
        }));
    }
    let mut lats = vec![];
    for t in tasks { lats.extend(t.await.expect("session task panicked")); }
    let elapsed = start.elapsed();
    lats.sort();
    let p99 = lats.get(((lats.len() as f64 * 0.99).ceil() as usize).saturating_sub(1)).copied();
    let attempts = attempts.load(Ordering::Relaxed);
    let silent = silent_success.load(Ordering::Relaxed);
    let hangs = hangs.load(Ordering::Relaxed);
    let (other_ok, other_err) = (other_ok.load(Ordering::Relaxed), other_err.load(Ordering::Relaxed));
    let fenced_rows = pg_count(&oracle, "fenced").await;
    let other_ops_s = other_ok as f64 / elapsed.as_secs_f64();
    println!("PROBE fence_window_ms={} attempts={attempts} rejected={} silent_success={silent} hangs={hangs} p99_reject_ms={:?} pg_fenced_rows={fenced_rows} other_ok={other_ok} other_err={other_err} other_ops_per_s={other_ops_s:.1}",
        elapsed.as_millis(), lats.len(), p99.map(|d| d.as_millis()));

    assert!(attempts >= sessions, "HARNESS: too few attempts {attempts}");
    assert!(fenced_rows == 0, "INVARIANT VIOLATED: {fenced_rows} writes committed on fenced primary (PostgreSQL count), {silent}/{attempts} checkouts silently succeeded");
    assert!(silent == 0 && hangs == 0 && lats.len() == attempts, "INVARIANT VIOLATED: not all fenced attempts explicitly rejected: silent={silent} hangs={hangs} rejected={} attempts={attempts}", lats.len());
    assert!(p99.unwrap() <= Duration::from_millis(250), "INVARIANT VIOLATED: p99 rejection latency {:?} > 250ms", p99);
    assert!(removed_after.is_some(), "INVARIANT VIOLATED: fenced primary not removed from candidate set within 2 health-poll intervals");
    assert!(other_err == 0 && other_ok > 0, "INVARIANT VIOLATED: unfenced primary refused traffic during fence window: ok={other_ok} err={other_err}");

    // Unfence after reload: routing restored in-process (no restart).
    gen2.primary_target().unwrap().ban.unban(false, UnbanReason::Manual);
    let gen3 = test_lb().primary(Pool::new(&primary_cfg("127.0.0.1", 10, 1000))).configs(&[]).build();
    gen2.move_conns_to(&gen3).expect("move_conns_to unfence");
    gen3.launch();
    gen2.shutdown();
    let restored = match timeout(Duration::from_secs(5), gen3.get_primary(&LbRequest::default())).await {
        Ok(Ok(mut g)) => g.execute(format!("INSERT INTO {TABLE}(tag) VALUES ('unfenced')").as_str()).await.is_ok(),
        _ => false,
    };
    let unfenced_rows = pg_count(&oracle, "unfenced").await;
    println!("PROBE unfence_restored={restored} pg_unfenced_rows={unfenced_rows}");
    assert!(restored && unfenced_rows == 1, "INVARIANT VIOLATED: unfence+reload did not restore routing");
    println!("PROBE baseline_vs_window other_ops_per_s={other_ops_s:.1} baseline={baseline_ops_s:.1}");
    gen3.shutdown(); other.shutdown(); control.shutdown(); oracle.shutdown();
    println!("PROBE_RESULT_HELD");
}
