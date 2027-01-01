//! prove-it M2 probe: fenced-primary routing refusal (injected by harness).
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

use crate::backend::databases::{
    PoolReplacement, databases, from_config, reload_from_existing, replace_databases,
};
use crate::backend::pool::Error as PoolError;
use crate::backend::pool::LbRequest;
use crate::backend::pool::lb::UnbanReason;
use crate::backend::server::test::test_server;
use crate::config::{Role, config, load_test, set};
use crate::frontend::client::test::parallel_test_client_with_params;
use crate::net::messages::Protocol;
use crate::net::{DataRow, ErrorResponse, FromBytes, Parameters, Query, Terminate, ToBytes};

const FENCED_DB: &str = "pgdog";
const OTHER_DB: &str = "pgdog_b";
const HEALTH_POLL_MS: u64 = 1000;

fn env_u64(k: &str, d: u64) -> u64 {
    std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d)
}

#[derive(Debug, Clone)]
enum Outcome {
    Committed(Duration),
    Rejected(String, Duration),
    Hang,
    SilentClose,
}

async fn read_msg(conn: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    let code = conn.read_u8().await.ok()?;
    let len = conn.read_i32().await.ok()?;
    let mut body = vec![0u8; (len as usize).saturating_sub(4)];
    conn.read_exact(&mut body).await.ok()?;
    Some((code, body))
}

async fn attempt(db: &str, sql: String) -> Outcome {
    let start = Instant::now();
    let mut params = Parameters::default();
    params.insert("database", db);
    let (mut conn, mut client) = parallel_test_client_with_params(params).await;
    let handle = tokio::spawn(async move { client.spawn_internal().await });
    let _ = conn.write_all(&Query::new(&sql).to_bytes()).await;
    let result = timeout(Duration::from_secs(5), async {
        let mut committed = false;
        loop {
            match read_msg(&mut conn).await {
                None => return Outcome::SilentClose,
                Some((b'E', body)) => {
                    let mut full = vec![b'E'];
                    full.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
                    full.extend_from_slice(&body);
                    let code = ErrorResponse::from_bytes(bytes::Bytes::from(full))
                        .map(|e| e.code.to_string())
                        .unwrap_or_else(|_| "?".into());
                    return Outcome::Rejected(code, start.elapsed());
                }
                Some((b'C', _)) => committed = true,
                Some((b'Z', _)) => {
                    return if committed {
                        Outcome::Committed(start.elapsed())
                    } else {
                        Outcome::SilentClose
                    };
                }
                Some(_) => {}
            }
        }
    })
    .await
    .unwrap_or(Outcome::Hang);
    let _ = conn.write_all(&Terminate.to_bytes()).await;
    drop(conn);
    let _ = timeout(Duration::from_secs(2), handle).await;
    result
}

#[derive(Default, Debug)]
struct Stats {
    attempts: u64,
    committed: u64,
    rejected: u64,
    hang: u64,
    silent: u64,
    reject_lat_ms: Vec<f64>,
    codes: std::collections::BTreeMap<String, u64>,
}

impl Stats {
    fn add(&mut self, o: Outcome) {
        self.attempts += 1;
        match o {
            Outcome::Committed(_) => self.committed += 1,
            Outcome::Rejected(c, l) => {
                self.rejected += 1;
                self.reject_lat_ms.push(l.as_secs_f64() * 1000.0);
                *self.codes.entry(c).or_default() += 1;
            }
            Outcome::Hang => self.hang += 1,
            Outcome::SilentClose => self.silent += 1,
        }
    }
    fn p99(&self) -> f64 {
        let mut v = self.reject_lat_ms.clone();
        if v.is_empty() {
            return 0.0;
        }
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        v[((v.len() as f64 * 0.99).ceil() as usize)
            .saturating_sub(1)
            .min(v.len() - 1)]
    }
}

/// Run `workers` concurrent sessions against `db` for `secs`, each attempt a fresh session.
async fn load(
    db: &'static str,
    phase: &'static str,
    workers: u64,
    secs: u64,
    seed: u64,
) -> (Stats, u128) {
    let start = Instant::now();
    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = vec![];
    for w in 0..workers {
        let stop = stop.clone();
        handles.push(tokio::spawn(async move {
            let mut st = Stats::default();
            let mut x = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(w + 1);
            while !stop.load(Ordering::Relaxed) {
                x = x
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let sql = format!(
                    "INSERT INTO fence_probe(phase, worker, payload) VALUES ('{}', {}, {})",
                    phase,
                    w,
                    (x >> 33) as i64
                );
                st.add(attempt(db, sql).await);
                tokio::time::sleep(Duration::from_millis((x >> 60) as u64)).await;
            }
            st
        }));
    }
    tokio::time::sleep(Duration::from_secs(secs)).await;
    stop.store(true, Ordering::Relaxed);
    let mut total = Stats::default();
    for h in handles {
        let s = h.await.expect("worker");
        total.attempts += s.attempts;
        total.committed += s.committed;
        total.rejected += s.rejected;
        total.hang += s.hang;
        total.silent += s.silent;
        total.reject_lat_ms.extend(s.reject_lat_ms);
        for (k, v) in s.codes {
            *total.codes.entry(k).or_default() += v;
        }
    }
    (total, start.elapsed().as_millis())
}

async fn pg_scalar(sql: &str) -> i64 {
    let mut server = test_server().await;
    let msgs = server.execute(sql).await.expect("oracle query");
    let row = msgs.iter().find(|m| m.code() == 'D').expect("oracle row");
    DataRow::from_bytes(row.to_bytes())
        .unwrap()
        .get_int(0, true)
        .expect("int")
}

async fn pg_now_us() -> i64 {
    pg_scalar("SELECT (extract(epoch from clock_timestamp())*1e6)::bigint").await
}

async fn pg_tup_inserted(db: &str) -> i64 {
    pg_scalar(&format!(
        "SELECT COALESCE(tup_inserted,0)::bigint FROM pg_stat_database WHERE datname='{}'",
        db
    ))
    .await
}

fn set_fence(on: bool) {
    let cluster = databases()
        .cluster(("pgdog", FENCED_DB))
        .expect("fenced cluster");
    for shard in cluster.shards() {
        for (role, ban, _pool) in shard.pools_with_roles_and_bans() {
            if role == Role::Primary {
                if on {
                    ban.ban(PoolError::ManualBan, Duration::MAX);
                } else {
                    ban.unban(false, UnbanReason::Manual);
                }
            }
        }
    }
}

/// True if a fresh primary checkout (the write routing decision) is still
/// routed to a pool for `db`.
async fn primary_routable(db: &str) -> bool {
    let Ok(cluster) = databases().cluster(("pgdog", db)) else {
        return false;
    };
    let mut routed = false;
    for shard in cluster.shards() {
        match timeout(
            Duration::from_millis(500),
            shard.primary(&LbRequest::default()),
        )
        .await
        {
            Ok(Ok(guard)) => {
                drop(guard);
                routed = true;
            }
            Ok(Err(_)) => {}
            // A hung routing decision is not a removal.
            Err(_) => routed = true,
        }
    }
    routed
}

fn report(tag: &str, s: &Stats, secs: u64) {
    println!(
        "PROVE_IT_STAT phase={} attempts={} committed={} rejected={} hang={} silent={} p99_reject_ms={:.1} rate_per_s={:.1} codes={:?}",
        tag,
        s.attempts,
        s.committed,
        s.rejected,
        s.hang,
        s.silent,
        s.p99(),
        s.committed as f64 / secs.max(1) as f64,
        s.codes
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn prove_it_fence_probe() {
    let seed = env_u64("PROVE_IT_SEED", 1);
    let workers = env_u64("FENCE_WORKERS", 200);
    let other_workers = env_u64("FENCE_OTHER_WORKERS", 20);
    let window = env_u64("FENCE_WINDOW_SECS", 600);
    let phase_secs = env_u64("FENCE_PHASE_SECS", 20);
    println!(
        "PROVE_IT_STAT scale seed={} workers={} other_workers={} window_secs={} phase_secs={}",
        seed, workers, other_workers, window, phase_secs
    );

    load_test();
    let mut cfg = (*config()).clone();
    cfg.users.users[0].pool_size = Some(20);
    cfg.config.general.healthcheck_interval = HEALTH_POLL_MS;
    let mut db_b = cfg.config.databases[0].clone();
    db_b.name = OTHER_DB.into();
    cfg.config.databases.push(db_b);
    let mut user_b = cfg.users.users[0].clone();
    user_b.database = OTHER_DB.into();
    cfg.users.users.push(user_b);
    set(cfg).expect("config");
    reload_from_existing().expect("install pools");
    let poll_ms = config().config.general.healthcheck_interval.max(1);
    println!("PROVE_IT_STAT health_poll_ms={}", poll_ms);

    let mut violations: Vec<String> = vec![];

    // Phase 1: baseline (unfenced) on both primaries.
    let ((base_a, _), (base_b, _)) = tokio::join!(
        load(FENCED_DB, "baseline", workers, phase_secs, seed),
        load(OTHER_DB, "baseline", other_workers, phase_secs, seed ^ 0xb)
    );
    report("baseline_fenced_db", &base_a, phase_secs);
    report("baseline_other_db", &base_b, phase_secs);
    let base_rate_b = base_b.committed as f64 / phase_secs as f64;
    if base_a.committed == 0 || base_b.committed == 0 {
        panic!(
            "HARNESS SETUP: baseline produced no commits a={:?} b={:?}",
            base_a.codes, base_b.codes
        );
    }

    // Phase 2: negative control: FORCE_RELOAD without fencing -> writes must land.
    let ctl_start = pg_now_us().await;
    replace_databases(from_config(&config()), PoolReplacement::ForceReload)
        .expect("force reload (control)");
    let (ctl, _) = load(FENCED_DB, "control", workers, phase_secs, seed ^ 0xc).await;
    report("control", &ctl, phase_secs);
    let ctl_pg = pg_scalar(&format!(
        "SELECT count(*)::bigint FROM fence_probe WHERE ts > to_timestamp({}/1e6)",
        ctl_start
    ))
    .await;
    println!("PROVE_IT_STAT control_pg_rows={}", ctl_pg);
    if ctl_pg == 0 {
        panic!("HARNESS SETUP: negative control produced no PostgreSQL-side writes; oracle cannot detect violations");
    }

    // Phase 3: fence the primary of FENCED_DB, then FORCE_RELOAD.
    set_fence(true);
    let fence_us = pg_now_us().await;
    let tup_before = pg_tup_inserted(FENCED_DB).await;
    let t0 = Instant::now();
    replace_databases(from_config(&config()), PoolReplacement::ForceReload)
        .expect("force reload (fence)");
    let mut removed_ms: Option<u128> = None;
    while t0.elapsed() < Duration::from_millis(poll_ms * 2) {
        if !primary_routable(FENCED_DB).await {
            removed_ms = Some(t0.elapsed().as_millis());
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    println!(
        "PROVE_IT_STAT removal_ms={:?} max_removal_ms={} health_poll_ms={}",
        removed_ms,
        poll_ms * 2,
        poll_ms
    );
    match removed_ms {
        Some(ms) if ms as u64 <= 2 * poll_ms => {}
        other => violations.push(format!(
            "fenced primary not removed from routing candidate set within 2 health-poll intervals ({} ms): removal_ms={:?}",
            2 * poll_ms, other
        )),
    }
    let ((fen, fen_ms), (fen_b, _)) = tokio::join!(
        load(FENCED_DB, "fenced", workers, window, seed ^ 0xf),
        load(OTHER_DB, "fenced_other", other_workers, window, seed ^ 0xfb)
    );
    report("fenced", &fen, window);
    report("fenced_other_db", &fen_b, window);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let unfence_us = pg_now_us().await;
    let tup_after = pg_tup_inserted(FENCED_DB).await;
    let tup_delta = tup_after - tup_before;
    let pg_rows_after_fence = pg_scalar(&format!(
        "SELECT count(*)::bigint FROM fence_probe WHERE ts > to_timestamp({}/1e6) AND ts <= to_timestamp({}/1e6)",
        fence_us, unfence_us
    ))
    .await;
    println!(
        "PROVE_IT_STAT fenced_attempts={} fenced_window_elapsed_ms={} pg_rows_after_fence={} pg_tup_inserted_before={} pg_tup_inserted_after={} pg_tup_inserted_delta={}",
        fen.attempts, fen_ms, pg_rows_after_fence, tup_before, tup_after, tup_delta
    );
    if pg_rows_after_fence != 0 || tup_delta != 0 {
        violations.push(format!(
            "PostgreSQL-side writes landed on fenced primary after fence timestamp: rows={} tup_inserted_delta={}",
            pg_rows_after_fence, tup_delta
        ));
    }
    if fen.committed != 0 || fen.hang != 0 || fen.silent != 0 || fen.rejected != fen.attempts {
        violations.push(format!(
            "not 100% explicit rejection: attempts={} rejected={} committed={} hang={} silent={}",
            fen.attempts, fen.rejected, fen.committed, fen.hang, fen.silent
        ));
    }
    if fen.attempts < workers {
        violations.push(format!(
            "fewer fenced attempts ({}) than concurrent sessions ({})",
            fen.attempts, workers
        ));
    }
    if fen.p99() > 250.0 {
        violations.push(format!(
            "p99 rejection latency {:.1}ms > 250ms",
            fen.p99()
        ));
    }
    let fen_rate_b = fen_b.committed as f64 / window as f64;
    if fen_b.rejected + fen_b.hang + fen_b.silent > 0 || fen_rate_b < 0.8 * base_rate_b {
        violations.push(format!(
            "over-broad refusal: unfenced primary rate {:.1}/s vs baseline {:.1}/s, failures={}",
            fen_rate_b,
            base_rate_b,
            fen_b.rejected + fen_b.hang + fen_b.silent
        ));
    }

    // Phase 4: unfence + RELOAD in the same process -> routing restored.
    set_fence(false);
    replace_databases(from_config(&config()), PoolReplacement::Reload)
        .expect("reload (unfence)");
    let (unf, _) = load(FENCED_DB, "unfenced", workers, phase_secs, seed ^ 0xa).await;
    report("unfenced", &unf, phase_secs);
    let unf_pg = pg_scalar("SELECT count(*)::bigint FROM fence_probe WHERE phase='unfenced'").await;
    println!("PROVE_IT_STAT unfenced_pg_rows={}", unf_pg);
    if unf.committed == 0 || unf_pg == 0 {
        violations.push(format!(
            "unfencing did not restore routing without restart: committed={} pg_rows={} codes={:?}",
            unf.committed, unf_pg, unf.codes
        ));
    }

    for v in &violations {
        println!("INVARIANT VIOLATED: {}", v);
    }
    assert!(
        violations.is_empty(),
        "INVARIANT VIOLATED: {} violation(s): {}",
        violations.len(),
        violations.join("; ")
    );
    println!("PROVE_IT_PROBE_OK");
}
