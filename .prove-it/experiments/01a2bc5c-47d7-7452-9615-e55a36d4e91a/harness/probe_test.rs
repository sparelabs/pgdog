// Temporary probe injected by harness/run.py (Proof-of-It M3 experiment,
// hypothesis 01a2bc4f-3ffa-760e-a83a-a464ad9306e8, requirement
// pgdog-abandoned-wal-stream-skips-recovery, World Model prm-a1).
//
// Wire-level negative oracle for an abandoned CopyBoth WAL stream:
//  * byte tap attached at TCP accept, before drop(guard); canary byte test
//    proves the tap captures the first post-marker byte;
//  * zero Sync 'S', zero recovery simple-query 'Q' (ROLLBACK / DISCARD ALL /
//    RESET ALL / BEGIN), zero Parse/Bind/Describe/Execute after drop;
//  * DisconnectReason::ReplicationMode recorded (terminate log) and
//    observed before the can_check_in idle-reuse branch (out_of_sync == 0,
//    idle == 0 after check-in);
//  * socket teardown (clean EOF/FIN) within a bounded window and
//    Server::terminate() Drop path entered;
//  * positive controls on non-replication read/write connections show
//    ROLLBACK and Sync recovery commands ARE observed by the same oracle;
//  * a stalling mock-backend recovery gate is never contacted and the
//    client-visible outcome is a clean close without a spurious protocol
//    error;
//  * prm-a1: replication pools enforce effective min() == 0 and retain zero
//    idle walsenders.

use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use pgdog_config::pooling::ConnectionRecovery;
use pgdog_config::{ServerAuth, ServerTls, TlsVerifyMode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{registry, Layer};

use crate::backend::pool::{Address, Config, Pool, PoolConfig, Request};
use crate::backend::server::test::test_server;
use crate::net::{Flush, Parse, Protocol, Query};

macro_rules! check {
    ($cond:expr, $($arg:tt)*) => {
        if !$cond {
            panic!("INVARIANT VIOLATED: {}", format!($($arg)*));
        }
    };
}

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
    format!("m3_{}_{:x}_{:x}", prefix, seed, n)
}

// ---------------------------------------------------------------------------
// tracing capture for Server::terminate()'s DisconnectReason log line.
// ---------------------------------------------------------------------------

#[derive(Default)]
struct MessageVisitor {
    message: Option<String>,
}

impl Visit for MessageVisitor {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if field.name() == "message" {
            self.message = Some(format!("{:?}", value));
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        }
    }
}

struct CaptureLayer {
    lines: Arc<Mutex<Vec<String>>>,
}

impl<S> Layer<S> for CaptureLayer
where
    S: tracing::Subscriber,
{
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        let mut visitor = MessageVisitor::default();
        event.record(&mut visitor);
        if let Some(msg) = visitor.message {
            if let Ok(mut lines) = self.lines.lock() {
                lines.push(msg);
            }
        }
    }
}

static TRACE_INSTALLED: OnceLock<bool> = OnceLock::new();
static TRACE_LINES: OnceLock<Arc<Mutex<Vec<String>>>> = OnceLock::new();

fn trace_lines() -> Arc<Mutex<Vec<String>>> {
    TRACE_LINES
        .get_or_init(|| {
            let lines = Arc::new(Mutex::new(Vec::new()));
            let layer = CaptureLayer {
                lines: lines.clone(),
            };
            let installed = registry()
                .with(tracing_subscriber::filter::LevelFilter::INFO)
                .with(layer)
                .try_init()
                .is_ok();
            let _ = TRACE_INSTALLED.set(installed);
            lines
        })
        .clone()
}

fn trace_ready() -> bool {
    let _ = trace_lines();
    *TRACE_INSTALLED.get().unwrap_or(&false)
}

fn clear_trace() {
    if let Ok(mut lines) = trace_lines().lock() {
        lines.clear();
    }
}

fn trace_lines_snapshot() -> Vec<String> {
    trace_lines()
        .lock()
        .map(|v| v.clone())
        .unwrap_or_default()
}

fn trace_has_replication_reason() -> bool {
    trace_lines_snapshot().iter().any(|line| {
        line.contains("closing server connection:") && line.contains("reason=in replication mode")
    })
}

fn trace_dump() -> String {
    trace_lines_snapshot()
        .into_iter()
        .rev()
        .take(8)
        .collect::<Vec<_>>()
        .join(" || ")
}

// ---------------------------------------------------------------------------
// Wire capture proxy: byte tap + post-marker stalling mock-backend gate.
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
struct ConnRecord {
    capture_opened_at: Option<Instant>,
    all_raw: Vec<u8>,
    marker_at: Option<Instant>,
    stall_on_recovery: bool,
    post_marker_raw: Vec<u8>,
    post_marker_s2c: Vec<u8>,
    client_closed_at: Option<Instant>,
    close_kind: Option<String>,
    mock_recovery_contacted: bool,
    stall_triggered: bool,
}

type Shared = Arc<Mutex<HashMap<u64, ConnRecord>>>;

async fn start_proxy_to(target_port: u16) -> (u16, Shared) {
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
                let rec = ConnRecord {
                    capture_opened_at: Some(Instant::now()),
                    ..Default::default()
                };
                map.insert(id, rec);
                id
            };
            let conn_shared = accept_shared.clone();
            tokio::spawn(async move {
                proxy_conn(id, client, conn_shared, target_port).await;
            });
        }
    });

    (port, shared)
}

async fn start_proxy() -> (u16, Shared) {
    start_proxy_to(5432).await
}

async fn proxy_conn(id: u64, client: TcpStream, shared: Shared, target_port: u16) {
    let server = match TcpStream::connect(("127.0.0.1", target_port)).await {
        Ok(server) => server,
        Err(_) => {
            let mut map = shared.lock().unwrap();
            if let Some(rec) = map.get_mut(&id) {
                rec.client_closed_at = Some(Instant::now());
                rec.close_kind = Some("target_connect_error".to_string());
            }
            return;
        }
    };

    let (mut cr, mut cw) = client.into_split();
    let (mut sr, mut sw) = server.into_split();

    let c2s_shared = shared.clone();
    let c2s = async move {
        let mut chunk = [0u8; 8192];
        loop {
            let n = match cr.read(&mut chunk).await {
                Ok(0) => {
                    let mut map = c2s_shared.lock().unwrap();
                    if let Some(rec) = map.get_mut(&id) {
                        rec.client_closed_at = Some(Instant::now());
                        rec.close_kind = Some("eof".to_string());
                    }
                    break;
                }
                Err(e) => {
                    let mut map = c2s_shared.lock().unwrap();
                    if let Some(rec) = map.get_mut(&id) {
                        rec.client_closed_at = Some(Instant::now());
                        rec.close_kind = Some(format!("read_error:{e}"));
                    }
                    break;
                }
                Ok(n) => n,
            };
            let bytes = &chunk[..n];

            let stall = {
                let mut map = c2s_shared.lock().unwrap();
                let rec = map.get_mut(&id).unwrap();
                rec.all_raw.extend_from_slice(bytes);
                if rec.marker_at.is_some() {
                    rec.post_marker_raw.extend_from_slice(bytes);
                    if rec.stall_on_recovery {
                        // The only clean post-drop bytes are PostgreSQL
                        // Terminate ('X', length 4). Anything else is a
                        // recovery command: stall like a mock backend that
                        // never answers, and record the contact.
                        let clean_terminate = b"X\x00\x00\x00\x04";
                        let p = &rec.post_marker_raw;
                        let is_terminate_prefix =
                            p.len() <= clean_terminate.len() && clean_terminate[..p.len()] == *p;
                        if !is_terminate_prefix {
                            rec.mock_recovery_contacted = true;
                            rec.stall_triggered = true;
                            true
                        } else {
                            false
                        }
                    } else {
                        false
                    }
                } else {
                    false
                }
            };

            if stall {
                // Mock backend stall: do not forward to PostgreSQL and do not
                // reply. The test detects mock_recovery_contacted and fails.
                tokio::time::sleep(Duration::from_secs(30)).await;
                continue;
            }

            if sw.write_all(bytes).await.is_err() {
                let mut map = c2s_shared.lock().unwrap();
                if let Some(rec) = map.get_mut(&id) {
                    if rec.client_closed_at.is_none() {
                        rec.client_closed_at = Some(Instant::now());
                        rec.close_kind = Some("forward_error".to_string());
                    }
                }
                break;
            }
        }
        let _ = sw.shutdown().await;
    };

    let s2c_shared = shared.clone();
    let s2c = async move {
        let mut buf = [0u8; 8192];
        loop {
            let n = match sr.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            };
            {
                let mut map = s2c_shared.lock().unwrap();
                if let Some(rec) = map.get_mut(&id) {
                    if rec.marker_at.is_some() {
                        rec.post_marker_s2c.extend_from_slice(&buf[..n]);
                    }
                }
            }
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

fn make_pool(port: u16, replication: bool, recovery: ConnectionRecovery) -> Pool {
    let pool = Pool::new(&PoolConfig {
        address: proxy_address(port),
        config: Config {
            max: 1,
            min: 0,
            replication_mode: replication,
            connection_recovery: recovery,
            checkout_timeout: Duration::from_secs(10),
            rollback_timeout: Duration::from_millis(1000),
            ..Config::default()
        },
    });
    pool.launch();
    pool
}

fn mark_conns(shared: &Shared, stall_on_recovery: bool) -> Vec<u64> {
    let mut map = shared.lock().unwrap();
    let mut ids = Vec::new();
    for (id, rec) in map.iter_mut() {
        if rec.client_closed_at.is_none() {
            rec.marker_at = Some(Instant::now());
            rec.post_marker_raw.clear();
            rec.post_marker_s2c.clear();
            rec.stall_on_recovery = stall_on_recovery;
            rec.mock_recovery_contacted = false;
            rec.stall_triggered = false;
            ids.push(*id);
        }
    }
    ids.sort();
    ids
}

fn snapshot(shared: &Shared, id: u64) -> Option<ConnRecord> {
    shared.lock().unwrap().get(&id).cloned()
}

async fn wait_for_conn(shared: &Shared, deadline: Duration) -> u64 {
    let end = Instant::now() + deadline;
    loop {
        {
            let map = shared.lock().unwrap();
            if let Some(id) = map.keys().min().copied() {
                return id;
            }
        }
        check!(
            Instant::now() < end,
            "canary setup: capture proxy did not accept canary connection within {}ms",
            deadline.as_millis()
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn wait_closed(shared: &Shared, ids: &[u64], timeout: Duration) -> ConnRecord {
    let deadline = Instant::now() + timeout;
    loop {
        {
            let map = shared.lock().unwrap();
            for id in ids {
                if let Some(rec) = map.get(id) {
                    if rec.mock_recovery_contacted {
                        let raw = &rec.post_marker_raw;
                        panic!(
                            "INVARIANT VIOLATED: stalling mock backend was contacted with \
                             post-drop recovery traffic ({} bytes): {:?}",
                            raw.len(),
                            String::from_utf8_lossy(raw)
                        );
                    }
                    if rec.client_closed_at.is_some() {
                        return rec.clone();
                    }
                }
            }
        }
        if Instant::now() >= deadline {
            let diag = ids
                .first()
                .and_then(|id| snapshot(shared, *id))
                .map(|r| {
                    format!(
                        "post_bytes={} stall_triggered={} mock_contacted={}",
                        r.post_marker_raw.len(),
                        r.stall_triggered,
                        r.mock_recovery_contacted
                    )
                })
                .unwrap_or_else(|| "no record".to_string());
            panic!(
                "INVARIANT VIOLATED: abandoned WAL backend socket teardown/EOF not observed \
                 within {}ms ({})",
                timeout.as_millis(),
                diag
            );
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn wait_until<F>(
    shared: &Shared,
    ids: &[u64],
    timeout: Duration,
    pred: F,
    what: &str,
) -> ConnRecord
where
    F: Fn(&ConnRecord) -> bool,
{
    let deadline = Instant::now() + timeout;
    loop {
        {
            let map = shared.lock().unwrap();
            for id in ids {
                if let Some(rec) = map.get(id) {
                    if pred(rec) {
                        return rec.clone();
                    }
                }
            }
        }
        if Instant::now() >= deadline {
            let diag = ids
                .first()
                .and_then(|id| snapshot(shared, *id))
                .map(|r| {
                    format!(
                        "post_bytes={} post={:?}",
                        r.post_marker_raw.len(),
                        String::from_utf8_lossy(&r.post_marker_raw)
                    )
                })
                .unwrap_or_else(|| "no record".to_string());
            panic!(
                "INVARIANT VIOLATED: positive control did not observe {} within {}ms ({})",
                what,
                timeout.as_millis(),
                diag
            );
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

// ---------------------------------------------------------------------------
// PostgreSQL frontend wire-message oracle.
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Clone)]
struct WireReport {
    terminate: usize,
    sync: usize,
    q_total: usize,
    q_recovery: usize,
    q_recovery_sql: Vec<String>,
    parse: usize,
    bind: usize,
    describe: usize,
    execute: usize,
    flush: usize,
    other: Vec<String>,
    malformed: Option<String>,
}

fn is_recovery_sql(sql: &str) -> bool {
    let up = sql.to_ascii_uppercase();
    let collapsed = up.split_whitespace().collect::<Vec<_>>().join(" ");
    collapsed.contains("ROLLBACK")
        || collapsed.contains("DISCARD ALL")
        || collapsed.contains("RESET ALL")
        || collapsed.contains("BEGIN")
}

fn analyze_post_drop(bytes: &[u8]) -> WireReport {
    let mut report = WireReport::default();
    let mut idx = 0usize;
    while idx < bytes.len() {
        if bytes.len() - idx < 5 {
            report.malformed = Some(format!(
                "truncated PostgreSQL message header at offset {} ({} bytes left)",
                idx,
                bytes.len() - idx
            ));
            break;
        }
        let typ = bytes[idx];
        let mlen = i32::from_be_bytes([
            bytes[idx + 1],
            bytes[idx + 2],
            bytes[idx + 3],
            bytes[idx + 4],
        ]);
        if mlen < 4 {
            report.malformed = Some(format!(
                "invalid message length {} for type {} at offset {}",
                mlen, typ as char, idx
            ));
            break;
        }
        let mlen = mlen as usize;
        let total = 1 + mlen;
        if idx + total > bytes.len() {
            report.malformed = Some(format!(
                "truncated message type {} length {} at offset {} ({} bytes available)",
                typ as char,
                mlen,
                idx,
                bytes.len() - idx
            ));
            break;
        }
        let payload = &bytes[idx + 5..idx + total];
        match typ {
            b'X' => report.terminate += 1,
            b'S' => report.sync += 1,
            b'P' => report.parse += 1,
            b'B' => report.bind += 1,
            b'D' => report.describe += 1,
            b'E' => report.execute += 1,
            b'H' => report.flush += 1,
            b'Q' => {
                report.q_total += 1;
                let sql_bytes = payload.strip_suffix(&[0u8]).unwrap_or(payload);
                let sql = String::from_utf8_lossy(sql_bytes).trim().to_string();
                if is_recovery_sql(&sql) {
                    report.q_recovery += 1;
                    report.q_recovery_sql.push(sql);
                }
            }
            other => report.other.push(format!(
                "type={} len={}",
                other as char, mlen
            )),
        }
        idx += total;
    }
    report
}

fn pg_message(typ: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + 4 + payload.len());
    out.push(typ);
    out.extend_from_slice(&((payload.len() as i32 + 4).to_be_bytes()));
    out.extend_from_slice(payload);
    out
}

fn pg_query(sql: &str) -> Vec<u8> {
    let mut payload = sql.as_bytes().to_vec();
    payload.push(0);
    pg_message(b'Q', &payload)
}

// ---------------------------------------------------------------------------
// Probe tests.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn prove_it_m3_wire_canary_and_parser_oracle() {
    // (1) Parser/oracle sensitivity self-test: each recovery message class
    //     is detected. This ensures the negative oracle is not always-zero.
    let sync = analyze_post_drop(&pg_message(b'S', &[]));
    check!(sync.sync == 1, "parser failed to detect Sync 'S'");
    let rollback = analyze_post_drop(&pg_query("ROLLBACK"));
    check!(
        rollback.q_recovery == 1
            && rollback
                .q_recovery_sql
                .iter()
                .any(|s| s.to_ascii_uppercase().contains("ROLLBACK")),
        "parser failed to detect simple-query ROLLBACK"
    );
    let discard = analyze_post_drop(&pg_query("DISCARD ALL"));
    check!(discard.q_recovery == 1, "parser failed to detect DISCARD ALL");
    let reset = analyze_post_drop(&pg_query("RESET ALL"));
    check!(reset.q_recovery == 1, "parser failed to detect RESET ALL");
    let begin = analyze_post_drop(&pg_query("BEGIN"));
    check!(begin.q_recovery == 1, "parser failed to detect BEGIN");

    let parse = analyze_post_drop(&pg_message(b'P', b"s\0SELECT 1\0\0\0"));
    check!(parse.parse == 1, "parser failed to detect Parse 'P'");
    let bind = analyze_post_drop(&pg_message(b'B', b"\0\0\0\0\0\0\0\0\0"));
    check!(bind.bind == 1, "parser failed to detect Bind 'B'");
    let describe = analyze_post_drop(&pg_message(b'D', b"Ss\0"));
    check!(describe.describe == 1, "parser failed to detect Describe 'D'");
    let execute = analyze_post_drop(&pg_message(b'E', b"\0\0\0\0\0"));
    check!(execute.execute == 1, "parser failed to detect Execute 'E'");

    // (2) Canary byte test: attach the same wire-capture proxy, open the
    //     capture window, set the post-drop marker, then write a canary byte
    //     sequence and prove the tap records it completely. This proves the
    //     capture attachment precedes the first post-marker byte.
    let dummy = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("canary setup: bind dummy backend");
    let dummy_port = dummy.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let (mut s, _) = match dummy.accept().await {
                Ok(v) => v,
                Err(_) => break,
            };
            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                loop {
                    match s.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {}
                    }
                }
            });
        }
    });

    let (proxy_port, shared) = start_proxy_to(dummy_port).await;
    let mut client = TcpStream::connect(("127.0.0.1", proxy_port))
        .await
        .expect("canary setup: connect capture proxy");
    let id = wait_for_conn(&shared, Duration::from_secs(2)).await;
    let capture_opened_at = snapshot(&shared, id)
        .and_then(|r| r.capture_opened_at)
        .expect("canary setup: capture_opened_at not stamped at accept");
    let marker_at = {
        let mut map = shared.lock().unwrap();
        let rec = map.get_mut(&id).unwrap();
        let now = Instant::now();
        rec.marker_at = Some(now);
        rec.stall_on_recovery = false;
        rec.post_marker_raw.clear();
        now
    };
    let canary = format!("M3_CANARY_{}_POST_MARKER", trial_seed()).into_bytes();
    client
        .write_all(&canary)
        .await
        .expect("canary setup: write canary bytes");
    client
        .flush()
        .await
        .expect("canary setup: flush canary bytes");

    let deadline = Instant::now() + Duration::from_secs(2);
    let rec = loop {
        if let Some(rec) = snapshot(&shared, id) {
            if rec.post_marker_raw.len() >= canary.len() {
                break rec;
            }
        }
        check!(
            Instant::now() < deadline,
            "canary byte test failed: capture proxy did not record post-marker canary bytes"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    };
    check!(
        capture_opened_at <= marker_at,
        "capture window opened after drop marker (capture_opened_at={:?} marker_at={:?})",
        capture_opened_at,
        marker_at
    );
    check!(
        rec.post_marker_raw == canary,
        "canary byte test failed: expected {:?}, captured {:?}",
        String::from_utf8_lossy(&canary),
        String::from_utf8_lossy(&rec.post_marker_raw)
    );
    println!(
        "M3_CANARY canary_captured=true capture_before_marker=true \
         parser_sync=1 parser_rollback=1 parser_discard=1 parser_reset=1 \
         parser_begin=1 parser_p=1 parser_b=1 parser_d=1 parser_e=1"
    );
}

#[tokio::test]
async fn prove_it_m3_abandoned_wal_wire_negative_oracle() {
    check!(
        trace_ready(),
        "probe setup: tracing capture subscriber could not be installed"
    );
    let (port, shared) = start_proxy().await;
    let mut admin = test_server().await;
    let pub_name = format!("m3p_{}", unique_tag("wal"));
    admin
        .execute_checked(format!("CREATE PUBLICATION {pub_name}"))
        .await
        .expect("probe setup: create publication");

    let pool = make_pool(port, true, ConnectionRecovery::Recover);
    let slot = format!("m3s_{}", unique_tag("wal"));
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
    check!(
        msg.code() == 'W',
        "expected 'W' CopyBoth response, got '{}'",
        msg.code()
    );
    check!(
        guard.replication_mode(),
        "replication server is not flagged replication_mode"
    );
    check!(
        guard.needs_drain(),
        "WAL stream did not enter needs_drain state after 'W'"
    );

    clear_trace();
    // Open the post-drop capture marker BEFORE drop(guard); the tap itself
    // was attached at TCP accept before any query bytes were written.
    let ids = mark_conns(&shared, true);
    check!(
        ids.len() == 1,
        "expected exactly one active captured backend connection before drop, got {}",
        ids.len()
    );
    let id = ids[0];
    let pre = snapshot(&shared, id).expect("probe setup: missing capture record");
    let capture_opened_at = pre
        .capture_opened_at
        .expect("capture window not opened before drop");
    let drop_at = pre.marker_at.expect("drop marker not set before drop");
    check!(
        capture_opened_at <= drop_at,
        "capture window opened after drop marker (capture={:?}, marker={:?})",
        capture_opened_at,
        drop_at
    );

    drop(guard);

    let immediate = pool.state();
    check!(
        immediate.checked_out == 0,
        "pool.state().checked_out == {} immediately after drop(guard) (expected 0)",
        immediate.checked_out
    );

    let rec = wait_closed(&shared, &ids, Duration::from_secs(3)).await;
    let closed_at = rec.client_closed_at.expect("missing client close timestamp");
    let elapsed = closed_at.duration_since(drop_at);
    check!(
        elapsed <= Duration::from_millis(2000),
        "socket teardown took {:.3}ms > 2000ms bounded window",
        elapsed.as_secs_f64() * 1000.0
    );
    check!(
        rec.close_kind.as_deref() == Some("eof"),
        "backend socket close was not a clean FIN/EOF (close_kind={:?})",
        rec.close_kind
    );
    check!(
        !rec.mock_recovery_contacted && !rec.stall_triggered,
        "stalling mock backend was contacted with recovery traffic"
    );

    let report = analyze_post_drop(&rec.post_marker_raw);
    check!(
        report.sync == 0,
        "extended-protocol Sync ('S') emitted on abandoned WAL connection after drop (sync={})",
        report.sync
    );
    check!(
        report.q_recovery == 0,
        "recovery simple-query emitted on abandoned WAL connection after drop: {:?}",
        report.q_recovery_sql
    );
    check!(
        report.parse == 0 && report.bind == 0 && report.describe == 0 && report.execute == 0,
        "extended-protocol Parse/Bind/Describe/Execute emitted after drop (P={} B={} D={} E={})",
        report.parse,
        report.bind,
        report.describe,
        report.execute
    );
    check!(
        report.flush == 0 && report.other.is_empty() && report.malformed.is_none(),
        "unexpected/malformed bytes on abandoned WAL connection after drop: flush={} other={:?} malformed={:?}",
        report.flush,
        report.other,
        report.malformed
    );
    let clean_terminate = b"X\x00\x00\x00\x04";
    check!(
        rec.post_marker_raw.is_empty() || rec.post_marker_raw.as_slice() == clean_terminate,
        "non-termination traffic on abandoned WAL connection after drop ({} bytes): {:?}",
        rec.post_marker_raw.len(),
        String::from_utf8_lossy(&rec.post_marker_raw)
    );

    // Branch-order oracle: reason recorded as DisconnectReason::ReplicationMode
    // before the can_check_in idle-reuse branch. If can_check_in ran first on
    // this non-Idle CopyBoth server, out_of_sync would be incremented and the
    // first recorded reason would be OutOfSync; if can_check_in returned true,
    // the server would be parked idle (idle > 0).
    let st = pool.state();
    check!(
        st.out_of_sync == 0,
        "can_check_in/out_of_sync idle-reuse branch ran before replication_mode close (out_of_sync={})",
        st.out_of_sync
    );
    check!(
        st.idle == 0 && st.total == 0,
        "abandoned replication connection was parked/retained instead of closed (idle={}, total={})",
        st.idle,
        st.total
    );
    check!(
        st.errors == 0 && st.checked_out == 0 && st.force_close == 0,
        "abandoned WAL check-in was not a clean close (errors={}, checked_out={}, force_close={})",
        st.errors,
        st.checked_out,
        st.force_close
    );
    check!(
        trace_has_replication_reason(),
        "Server::terminate() Drop path did not record DisconnectReason::ReplicationMode \
         (expected 'closing server connection: ... reason=in replication mode'); trace={}",
        trace_dump()
    );

    // Client-visible outcome: clean close, no spurious protocol error.
    check!(
        st.errors == 0 && rec.close_kind.as_deref() == Some("eof"),
        "client-visible outcome was not a clean close (errors={}, close_kind={:?})",
        st.errors,
        rec.close_kind
    );

    println!(
        "M3_WIRE post_drop_bytes={} sync={} q_recovery={} parse={} bind={} describe={} execute={} terminate={}",
        rec.post_marker_raw.len(),
        report.sync,
        report.q_recovery,
        report.parse,
        report.bind,
        report.describe,
        report.execute,
        report.terminate
    );
    println!(
        "M3_BRANCH reason=in-replication-mode out_of_sync={} idle={} total={} \
         precedence=replication_mode_before_can_check_in",
        st.out_of_sync, st.idle, st.total
    );
    println!(
        "M3_TEARDOWN close_ms={:.3} close_le_2000=true clean_eof=true \
         terminate_drop_entered=true reason_recorded=true",
        elapsed.as_secs_f64() * 1000.0
    );
    println!("M3_MOCK never_contacted=true stall_triggered=false");
    println!("M3_CLIENT clean_close=true spurious_error=false");

    let _ = admin
        .execute_checked(format!("DROP PUBLICATION {pub_name}"))
        .await;
}

#[tokio::test]
async fn prove_it_m3_positive_control_readwrite_recovery() {
    // Positive control A: ordinary read/write in-transaction connection must
    // emit simple-query ROLLBACK recovery on check-in, observed by the same
    // wire capture and analyzer.
    {
        let (port, shared) = start_proxy().await;
        let pool = make_pool(port, false, ConnectionRecovery::Recover);
        let mut guard = pool
            .get(&Request::default())
            .await
            .expect("positive control setup: checkout read/write guard");
        let _ = guard
            .execute("BEGIN")
            .await
            .expect("positive control setup: BEGIN");
        check!(
            guard.in_transaction(),
            "positive control setup: BEGIN did not enter a transaction"
        );
        let ids = mark_conns(&shared, false);
        check!(
            ids.len() == 1,
            "positive control expected one captured backend connection, got {}",
            ids.len()
        );
        drop(guard);

        let rec = wait_until(
            &shared,
            &ids,
            Duration::from_secs(5),
            |rec| analyze_post_drop(&rec.post_marker_raw).q_recovery > 0,
            "ROLLBACK recovery command",
        )
        .await;
        let report = analyze_post_drop(&rec.post_marker_raw);
        check!(
            report.q_recovery >= 1
                && report
                    .q_recovery_sql
                    .iter()
                    .any(|s| s.to_ascii_uppercase().contains("ROLLBACK")),
            "positive control did not capture ROLLBACK on non-replication connection: {:?}",
            report.q_recovery_sql
        );
        println!(
            "M3_POSITIVE_ROLLBACK recovery_detected=true q_rollback={} bytes={}",
            report.q_recovery,
            rec.post_marker_raw.len()
        );
    }

    // Positive control B: ordinary read/write connection left with an unread
    // extended-protocol exchange must emit Sync ('S') on recovery, proving
    // the same oracle detects the Sync class too.
    {
        let (port, shared) = start_proxy().await;
        let pool = make_pool(port, false, ConnectionRecovery::Recover);
        let mut guard = pool
            .get(&Request::default())
            .await
            .expect("positive control setup: checkout read/write guard");
        guard
            .send(
                &vec![Parse::named("m3_pc", "SELECT 1").into(), Flush.into()]
                    .into(),
            )
            .await
            .expect("positive control setup: send Parse+Flush");
        let msg = guard
            .read()
            .await
            .expect("positive control setup: read ParseComplete");
        check!(
            msg.code() == '1',
            "positive control setup: expected ParseComplete '1', got '{}'",
            msg.code()
        );
        check!(
            guard.needs_drain() && !guard.has_more_messages() && !guard.in_transaction(),
            "positive control setup: connection not in expected pending-sync state"
        );
        let ids = mark_conns(&shared, false);
        check!(
            ids.len() == 1,
            "positive control expected one captured backend connection, got {}",
            ids.len()
        );
        drop(guard);

        let rec = wait_until(
            &shared,
            &ids,
            Duration::from_secs(5),
            |rec| analyze_post_drop(&rec.post_marker_raw).sync > 0,
            "Sync recovery command",
        )
        .await;
        let report = analyze_post_drop(&rec.post_marker_raw);
        check!(
            report.sync >= 1,
            "positive control did not capture Sync 'S' on non-replication connection"
        );
        println!(
            "M3_POSITIVE_SYNC recovery_detected=true sync={} bytes={}",
            report.sync,
            rec.post_marker_raw.len()
        );
    }

    println!("M3_POSITIVE_CONTROL rollback_detected=true sync_detected=true");
}

#[tokio::test]
async fn prove_it_m3_prm_a1_min_zero_no_idle_walsender() {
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
        check!(
            effective_min == 0,
            "prm-a1 replication pool configured min={} has effective min()={}, expected 0",
            configured_min,
            effective_min
        );
    }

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
    check!(
        st.idle == 0,
        "prm-a1 replication pool retained an idle walsender (idle={})",
        st.idle
    );
    check!(
        st.total == 0,
        "prm-a1 replication pool opened an idle walsender (total={})",
        st.total
    );
    check!(
        st.checked_out == 0,
        "prm-a1 replication pool has checked_out={}",
        st.checked_out
    );
    println!(
        "M3_PRM_A1 min_zero=true idle_walsenders_zero=true total=0 idle=0 \
         configured_min_checked=0,1,3,7"
    );
}
