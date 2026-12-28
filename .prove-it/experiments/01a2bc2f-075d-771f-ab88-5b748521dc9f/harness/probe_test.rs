// Temporary probe injected by harness/run.sh (proof-of-It M2 experiment,
// hypothesis 01a2bc0d-d9c5-7057-af0c-12638145b08e, requirement
// pgdog-abandoned-wal-stream-skips-recovery, World Model prm-a1).
//
// Verifies, against a local PostgreSQL backend:
//  * an abandoned CopyBoth WAL stream checks in synchronously:
//    pool.state().checked_out == 0 at the very next statement after drop,
//    with zero intervening awaits;
//  * the server-side wire capture of the abandoned backend contains no
//    recovery-class messages after the 'W' response (only connection
//    termination / EOF is allowed);
//  * Recovery::needed is false for the abandoned replication connection and
//    the synchronous check-in path is taken (no resync/rollback pipeline);
//  * 20x cycle + 50 runs across varied tokio worker counts complete with
//    zero flakes, zero leaked checkouts, no drift, and teardown p95 <= 250ms.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use pgdog_config::pooling::ConnectionRecovery;
use pgdog_config::{ServerAuth, ServerTls, TlsVerifyMode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::backend::pool::cleanup::Cleanup;
use crate::backend::pool::{Address, Config, Pool, PoolConfig, Request};
use crate::backend::server::test::{test_replication_server, test_server};
use crate::net::{Protocol, Query};

use super::Recovery;

static PROBE_ID: AtomicU64 = AtomicU64::new(0);

fn trial_seed() -> u64 {
    std::env::var("PROVE_IT_TRIAL_SEED")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0)
}

fn unique_tag(prefix: &str) -> String {
    let n = PROBE_ID.fetch_add(1, Ordering::SeqCst);
    let seed = trial_seed() & 0xffff_ffff;
    format!("m2_{}_{:x}_{:x}", prefix, seed, n)
}

#[derive(Clone, Debug, Default)]
struct ConnRecord {
    stream_sql: Option<String>,
    post_raw: Vec<u8>,
    client_closed_at: Option<Instant>,
}

type Shared = Arc<Mutex<HashMap<u64, ConnRecord>>>;

async fn start_proxy() -> (u16, Shared) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("probe setup: bind wire-capture proxy");
    let port = listener.local_addr().expect("probe setup: proxy addr").port();
    let shared: Shared = Arc::new(Mutex::new(HashMap::new()));
    let accept_shared = shared.clone();

    tokio::spawn(async move {
        loop {
            let (client, _) = match listener.accept().await {
                Ok(v) => v,
                Err(_) => break,
            };
            let id = {
                let mut map = accept_shared.lock().unwrap();
                let id = map.len() as u64 + 1;
                map.insert(id, ConnRecord::default());
                id
            };
            let conn_shared = accept_shared.clone();
            tokio::spawn(async move {
                proxy_conn(id, client, conn_shared).await;
            });
        }
    });

    (port, shared)
}

async fn proxy_conn(id: u64, client: TcpStream, shared: Shared) {
    let server = match TcpStream::connect("127.0.0.1:5432").await {
        Ok(server) => server,
        Err(_) => {
            let mut map = shared.lock().unwrap();
            if let Some(rec) = map.get_mut(&id) {
                rec.client_closed_at = Some(Instant::now());
            }
            return;
        }
    };

    let (mut cr, mut cw) = client.into_split();
    let (mut sr, mut sw) = server.into_split();

    let c2s_shared = shared.clone();
    let c2s = async move {
        let mut buf: Vec<u8> = Vec::new();
        let mut startup_done = false;
        let mut stream_started = false;
        let mut forward_ok = true;
        let mut chunk = [0u8; 8192];

        loop {
            let n = match cr.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            };
            let bytes = &chunk[..n];

            if stream_started {
                let mut map = c2s_shared.lock().unwrap();
                if let Some(rec) = map.get_mut(&id) {
                    rec.post_raw.extend_from_slice(bytes);
                }
            } else {
                buf.extend_from_slice(bytes);
                if !startup_done {
                    while !startup_done && buf.len() >= 4 {
                        let len = i32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
                        if len < 4 || len > 1_000_000 {
                            startup_done = true;
                            break;
                        }
                        let len = len as usize;
                        if buf.len() < len {
                            break;
                        }
                        buf.drain(..len);
                        startup_done = true;
                    }
                }
                if startup_done {
                    loop {
                        if buf.len() < 5 {
                            break;
                        }
                        let typ = buf[0];
                        let len = i32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]);
                        if len < 4 || len > 1_000_000 {
                            break;
                        }
                        let total = 1 + len as usize;
                        if buf.len() < total {
                            break;
                        }
                        let msg: Vec<u8> = buf.drain(..total).collect();
                        if typ == b'Q' {
                            let payload = if msg.len() > 5 {
                                &msg[5..msg.len().saturating_sub(1)]
                            } else {
                                &[][..]
                            };
                            let sql = String::from_utf8_lossy(payload).to_string();
                            if sql.to_ascii_uppercase().contains("START_REPLICATION") {
                                let rem: Vec<u8> = buf.drain(..).collect();
                                let mut map = c2s_shared.lock().unwrap();
                                if let Some(rec) = map.get_mut(&id) {
                                    rec.stream_sql = Some(sql);
                                    rec.post_raw.extend_from_slice(&rem);
                                }
                                stream_started = true;
                                break;
                            }
                        }
                    }
                }
            }

            if forward_ok && sw.write_all(bytes).await.is_err() {
                forward_ok = false;
            }
        }

        {
            let mut map = c2s_shared.lock().unwrap();
            if let Some(rec) = map.get_mut(&id) {
                rec.client_closed_at = Some(Instant::now());
            }
        }
        let _ = sw.shutdown().await;
    };

    let s2c = async move {
        let mut buf = [0u8; 8192];
        loop {
            let n = match sr.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            };
            if cw.write_all(&buf[..n]).await.is_err() {
                break;
            }
        }
        let _ = cw.shutdown().await;
    };

    tokio::join!(c2s, s2c);
}

fn proxy_address(port: u16) -> Address {
    Address {
        host: "127.0.0.1".into(),
        port,
        user: "pgdog".into(),
        passwords: vec!["pgdog".into()],
        database_name: "pgdog".into(),
        server_auth: ServerAuth::Password,
        tls: ServerTls {
            tls_verify: Some(TlsVerifyMode::Disabled),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn make_pool(port: u16) -> Pool {
    let pool = Pool::new(&PoolConfig {
        address: proxy_address(port),
        config: Config {
            max: 1,
            min: 0,
            replication_mode: true,
            connection_recovery: ConnectionRecovery::Recover,
            checkout_timeout: Duration::from_secs(10),
            rollback_timeout: Duration::from_millis(1000),
            ..Config::default()
        },
    });
    pool.launch();
    pool
}

async fn abandon_once(
    pool: &Pool,
    shared: &Shared,
    tag: &str,
    pub_name: &str,
) -> Duration {
    let slot = format!("m2s_{}", tag);
    let mut guard = pool
        .get(&Request::default())
        .await
        .expect("probe setup: checkout replication guard");
    guard
        .execute_checked(format!(
            "CREATE_REPLICATION_SLOT {slot} TEMPORARY LOGICAL pgoutput"
        ))
        .await
        .expect("probe setup: create temporary logical slot");
    guard
        .send(
            &vec![Query::new(format!(
                "START_REPLICATION SLOT {slot} LOGICAL 0/0 (proto_version '1', publication_names '{pub_name}')"
            ))
            .into()]
            .into(),
        )
        .await
        .expect("probe setup: send START_REPLICATION");
    let msg = guard
        .read()
        .await
        .expect("probe setup: read CopyBoth response");
    assert_eq!(
        msg.code(),
        'W',
        "INVARIANT VIOLATED: expected 'W' CopyBoth response, got '{}'",
        msg.code()
    );
    assert!(
        guard.needs_drain(),
        "INVARIANT VIOLATED: WAL stream did not enter needs_drain state after 'W'"
    );

    let drop_at = Instant::now();
    drop(guard);
    // The very next synchronous statement after guard drop, with ZERO awaits:
    let immediate = pool.state();
    assert_eq!(
        immediate.checked_out, 0,
        "INVARIANT VIOLATED: pool.state().checked_out == {} at the very next synchronous statement after guard drop (expected 0; synchronous check-in required)",
        immediate.checked_out
    );

    let deadline = Instant::now() + Duration::from_secs(3);
    let (rec, closed_at) = loop {
        let found = {
            let map = shared.lock().unwrap();
            map.values()
                .find(|r| {
                    r.stream_sql
                        .as_deref()
                        .map(|s| s.contains(&slot))
                        .unwrap_or(false)
                })
                .cloned()
        };
        if let Some(rec) = found {
            if let Some(closed_at) = rec.client_closed_at {
                break (rec, closed_at);
            }
        }
        if Instant::now() >= deadline {
            panic!(
                "INVARIANT VIOLATED: abandoned backend socket did not close within 3000ms after guard drop (slot={slot})"
            );
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    };

    let post = &rec.post_raw;
    let termination_only =
        post.is_empty() || post.as_slice() == b"X\x00\x00\x00\x04";
    if !termination_only {
        panic!(
            "INVARIANT VIOLATED: recovery-class or non-termination traffic on abandoned backend after guard drop ({} bytes): {:?}",
            post.len(),
            String::from_utf8_lossy(post)
        );
    }

    let st = pool.state();
    assert_eq!(
        st.checked_out, 0,
        "INVARIANT VIOLATED: leaked checkout after abandoned WAL teardown (checked_out={})",
        st.checked_out
    );
    assert_eq!(
        st.idle, 0,
        "INVARIANT VIOLATED: abandoned replication connection was parked idle (idle={})",
        st.idle
    );
    assert_eq!(
        st.total, 0,
        "INVARIANT VIOLATED: abandoned replication connection was retained in the pool (total={})",
        st.total
    );
    assert_eq!(
        st.re_synced, 0,
        "INVARIANT VIOLATED: recovery/resync pipeline ran on abandoned WAL stream (re_synced={})",
        st.re_synced
    );
    assert_eq!(
        st.force_close, 0,
        "INVARIANT VIOLATED: unexpected force_close path taken (force_close={})",
        st.force_close
    );
    assert_eq!(
        st.out_of_sync, 0,
        "INVARIANT VIOLATED: abandoned WAL check-in reported out_of_sync={}",
        st.out_of_sync
    );
    assert_eq!(
        st.errors, 0,
        "INVARIANT VIOLATED: abandoned WAL teardown flagged errors={}",
        st.errors
    );

    closed_at.duration_since(drop_at)
}

fn p95_and_max(mut samples: Vec<Duration>) -> (Duration, Duration) {
    samples.sort();
    let n = samples.len();
    let idx = ((0.95 * n as f64).ceil() as usize)
        .saturating_sub(1)
        .min(n.saturating_sub(1));
    (samples[idx], *samples.last().expect("samples non-empty"))
}

async fn run_batch(label: &str, worker_threads: usize, count: usize) {
    let (port, shared) = start_proxy().await;
    let mut admin = test_server().await;
    let pub_name = format!("m2p_{}", unique_tag(label));
    admin
        .execute_checked(format!("CREATE PUBLICATION {pub_name}"))
        .await
        .expect("probe setup: create publication");

    let pool = make_pool(port);
    let mut durations = Vec::with_capacity(count);
    let mut baseline: Option<(usize, usize, usize, usize, usize, usize, usize)> = None;

    for idx in 1..=count {
        let tag = unique_tag(label);
        let elapsed = abandon_once(&pool, &shared, &tag, &pub_name).await;
        let st = pool.state();
        let tuple = (
            st.checked_out,
            st.idle,
            st.total,
            st.re_synced,
            st.force_close,
            st.out_of_sync,
            st.errors,
        );
        match baseline {
            None => baseline = Some(tuple),
            Some(base) => {
                if tuple != base {
                    panic!(
                        "INVARIANT VIOLATED: drift between iterations at label={label} idx={idx}: got {tuple:?}, baseline {base:?}"
                    );
                }
            }
        }
        durations.push(elapsed);
        println!(
            "M2_ITERATION label={} idx={} worker_threads={} checked_out=0 post_violations=0 close_ms={:.3}",
            label,
            idx,
            worker_threads,
            elapsed.as_secs_f64() * 1000.0
        );
    }

    let _ = admin
        .execute_checked(format!("DROP PUBLICATION {pub_name}"))
        .await;

    let (p95, max) = p95_and_max(durations);
    let p95_ms = p95.as_secs_f64() * 1000.0;
    let max_ms = max.as_secs_f64() * 1000.0;
    assert!(
        p95 <= Duration::from_millis(250),
        "INVARIANT VIOLATED: teardown p95 {:.3}ms exceeds 250ms bound (n={count}, max={max_ms:.3}ms)",
        p95_ms
    );
    println!(
        "M2_BATCH name={} worker_threads={} count={} checked_out_zero={} post_violations=0 drift_violations=0 max_ms={:.3} p95_ms={:.3} p95_le_250=true",
        label, worker_threads, count, count, max_ms, p95_ms
    );
}

#[tokio::test]
async fn prove_it_m2_prm_a1_min_zero_no_idle_walsender() {
    for configured_min in [0usize, 1, 3, 7] {
        let pool = Pool::new(&PoolConfig {
            address: Address::new_test(),
            config: Config {
                max: 8,
                min: configured_min,
                replication_mode: true,
                connection_recovery: ConnectionRecovery::Recover,
                ..Config::default()
            },
        });
        let effective_min = pool.lock().min();
        assert_eq!(
            effective_min, 0,
            "INVARIANT VIOLATED: prm-a1 replication pool configured min={configured_min} has effective min()={effective_min}, expected 0"
        );
    }

    // Observable zero idle walsenders even with configured min=1: after
    // several maintenance ticks no idle replication connection may exist.
    let pool = Pool::new(&PoolConfig {
        address: Address::new_test(),
        config: Config {
            max: 1,
            min: 1,
            replication_mode: true,
            connection_recovery: ConnectionRecovery::Recover,
            ..Config::default()
        },
    });
    pool.launch();
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let st = pool.state();
    assert_eq!(
        st.idle, 0,
        "INVARIANT VIOLATED: prm-a1 replication pool retained idle walsender (idle={})",
        st.idle
    );
    assert_eq!(
        st.total, 0,
        "INVARIANT VIOLATED: prm-a1 replication pool opened idle walsender (total={})",
        st.total
    );
    assert_eq!(
        st.checked_out, 0,
        "INVARIANT VIOLATED: prm-a1 replication pool has checked_out={}",
        st.checked_out
    );
    println!(
        "M2_PRM_A1 min_zero=true configured_min_checked=0,1,3,7 idle_walsenders_zero=true total=0 idle=0"
    );
}

#[tokio::test]
async fn prove_it_m2_needed_predicate_false_for_abandoned_wal() {
    let mut admin = test_server().await;
    let pub_name = format!("m2p_{}", unique_tag("pred"));
    admin
        .execute_checked(format!("CREATE PUBLICATION {pub_name}"))
        .await
        .expect("predicate setup: create publication");

    let slot = format!("m2s_{}", unique_tag("pred"));
    let mut server = test_replication_server().await;
    server
        .execute_checked(format!(
            "CREATE_REPLICATION_SLOT {slot} TEMPORARY LOGICAL pgoutput"
        ))
        .await
        .expect("predicate setup: create temporary logical slot");
    server
        .send(
            &vec![Query::new(format!(
                "START_REPLICATION SLOT {slot} LOGICAL 0/0 (proto_version '1', publication_names '{pub_name}')"
            ))
            .into()]
            .into(),
        )
        .await
        .expect("predicate setup: send START_REPLICATION");
    let msg = server
        .read()
        .await
        .expect("predicate setup: read CopyBoth response");
    assert_eq!(
        msg.code(),
        'W',
        "INVARIANT VIOLATED: expected 'W' CopyBoth response, got '{}'",
        msg.code()
    );
    assert!(
        server.replication_mode(),
        "INVARIANT VIOLATED: abandoned WAL server is not flagged replication_mode"
    );
    assert!(
        server.needs_drain(),
        "INVARIANT VIOLATED: abandoned WAL server is not needs_drain after 'W'"
    );
    server.mark_dirty(true);

    let pool = Pool::new(&PoolConfig {
        address: Address::new_test(),
        config: Config {
            max: 1,
            min: 0,
            replication_mode: true,
            connection_recovery: ConnectionRecovery::Recover,
            ..Config::default()
        },
    });
    let cleanup = Cleanup::all();
    assert!(
        cleanup.needed(),
        "INVARIANT VIOLATED: predicate fixture cleanup expected to be needed"
    );
    let recovery = Recovery::new(Box::new(server), pool, cleanup);
    assert!(
        !recovery.needed,
        "INVARIANT VIOLATED: Recovery::needed predicate evaluated TRUE for abandoned replication WAL connection (replication_mode=true, needs_drain=true, dirty=true, cleanup needed); background recover/rollback/resync pipeline would be taken"
    );
    drop(recovery);

    let _ = admin
        .execute_checked(format!("DROP PUBLICATION {pub_name}"))
        .await;
    println!("M2_PREDICATE needed=false replication_mode=true needs_drain=true cleanup_needed=true");
}

#[tokio::test]
async fn prove_it_m2_cycle_20x() {
    // Default current_thread runtime: a spawned background recovery/check-in
    // task cannot run between `drop(guard)` and the next synchronous state
    // read, so this is a deterministic statement-ordering assertion.
    run_batch("cycle20", 1, 20).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn prove_it_m2_runs_w1() {
    run_batch("w1", 1, 13).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prove_it_m2_runs_w2() {
    run_batch("w2", 2, 13).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prove_it_m2_runs_w4() {
    run_batch("w4", 4, 12).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn prove_it_m2_runs_w8() {
    run_batch("w8", 8, 12).await;
}
