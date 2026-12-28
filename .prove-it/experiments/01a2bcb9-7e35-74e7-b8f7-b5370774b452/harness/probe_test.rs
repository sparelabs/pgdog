// Temporary probe injected by harness/run.py (Proof-of-It M3 experiment,
// hypothesis 01a2bc70-bd99-7637-ade9-864f5301341f, requirement
// pgdog-abandoned-wal-stream-skips-recovery, World Model prm-a1).
//
// Four tests:
//  1. Recovery::new needed-predicate matrix over all 16 combinations of
//     {in_transaction, cleanup.needed(), sync_prepared(), needs_drain()}
//     with replication_mode == true: needed must be false for every combo.
//  2. Mirror-image negative control with replication_mode == false: needed
//     must be true for every combo with any of the four triggers set, and
//     the full cleanup/rollback recovery pipeline must emit recovery
//     messages on the wire (ROLLBACK / cleanup SQL / pg_prepared_statements /
//     Sync), proving the skip is replication-scoped only.
//  3. is_force_close() == true yields needed == false for all 16 trigger
//     combinations with replication_mode == false.
//  4. A mock PostgreSQL backend that answers the replication connection with
//     a CopyBoth 'W' response records zero post-'W' protocol statements on
//     that connection across the full 16-combo matrix (only Terminate 'X'
//     is permitted after W).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use pgdog_config::pooling::ConnectionRecovery;
use pgdog_config::{ServerAuth, ServerTls, TlsVerifyMode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::backend::pool::cleanup::Cleanup;
use crate::backend::pool::{Address, Config, Pool, PoolConfig};
use crate::backend::{ConnectReason, Oids, Server, ServerOptions};
use crate::net::{Flush, Parse, Protocol, Query};

use super::Recovery;

macro_rules! check {
    ($cond:expr, $($arg:tt)*) => {
        if !$cond {
            panic!("INVARIANT VIOLATED: {}", format!($($arg)*));
        }
    };
}

fn trial_seed() -> u64 {
    std::env::var("PROVE_IT_TRIAL_SEED")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0)
}

fn pg_msg(code: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 5);
    out.push(code);
    out.extend_from_slice(&((payload.len() as i32 + 4).to_be_bytes()));
    out.extend_from_slice(payload);
    out
}

fn command_complete(tag: &str) -> Vec<u8> {
    let mut payload = tag.as_bytes().to_vec();
    payload.push(0);
    pg_msg(b'C', &payload)
}

fn ready_for_query(status: u8) -> Vec<u8> {
    pg_msg(b'Z', &[status])
}

#[derive(Clone, Debug)]
struct MsgRec {
    code: char,
    query: Option<String>,
}

#[derive(Clone, Debug, Default)]
struct ConnRecord {
    w_sent: bool,
    all_msgs: Vec<MsgRec>,
    post_w: Vec<MsgRec>,
    closed: bool,
}

#[derive(Clone)]
struct Mock {
    port: u16,
    records: Arc<Mutex<Vec<ConnRecord>>>,
}

async fn start_mock() -> Mock {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("probe setup: bind mock backend listener");
    let port = listener
        .local_addr()
        .expect("probe setup: mock listener address")
        .port();
    let records: Arc<Mutex<Vec<ConnRecord>>> = Arc::new(Mutex::new(Vec::new()));
    let accept_records = records.clone();
    tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                break;
            };
            let idx = {
                let mut guard = accept_records.lock().unwrap();
                guard.push(ConnRecord::default());
                guard.len() - 1
            };
            let conn_records = accept_records.clone();
            tokio::spawn(async move {
                let _ = handle_mock_conn(socket, conn_records.clone(), idx).await;
                if let Ok(mut guard) = conn_records.lock() {
                    if let Some(rec) = guard.get_mut(idx) {
                        rec.closed = true;
                    }
                }
            });
        }
    });
    Mock { port, records }
}

async fn handle_mock_conn(
    mut socket: TcpStream,
    records: Arc<Mutex<Vec<ConnRecord>>>,
    idx: usize,
) -> std::io::Result<()> {
    // Read startup message (may be preceded by SSLRequest, which we decline).
    loop {
        let mut len_buf = [0u8; 4];
        socket.read_exact(&mut len_buf).await?;
        let len = i32::from_be_bytes(len_buf) as usize;
        if !(8..=1_000_000).contains(&len) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid startup length",
            ));
        }
        let mut body = vec![0u8; len - 4];
        socket.read_exact(&mut body).await?;
        let code = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
        if code == 80877103 {
            socket.write_all(b"N").await?;
            socket.flush().await?;
            continue;
        }
        break;
    }

    let mut in_tx = false;

    // AuthenticationOk, BackendKeyData, ReadyForQuery('I').
    let mut handshake = Vec::new();
    handshake.extend_from_slice(&pg_msg(b'R', &[0, 0, 0, 0]));
    handshake.extend_from_slice(&pg_msg(b'K', &[0, 0, 0, 1, 0, 0, 0, 2]));
    handshake.extend_from_slice(&ready_for_query(b'I'));
    socket.write_all(&handshake).await?;
    socket.flush().await?;

    loop {
        let mut header = [0u8; 5];
        match socket.read_exact(&mut header).await {
            Ok(_) => {}
            Err(_) => break,
        }
        let code = header[0] as char;
        let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]);
        if len < 4 || len > 1_000_000 {
            break;
        }
        let mut payload = vec![0u8; (len - 4) as usize];
        if !payload.is_empty() {
            if socket.read_exact(&mut payload).await.is_err() {
                break;
            }
        }
        let query = if code == 'Q' {
            let text = String::from_utf8_lossy(&payload);
            Some(text.trim_end_matches('\0').to_string())
        } else {
            None
        };
        let record = MsgRec {
            code,
            query: query.clone(),
        };
        {
            let mut guard = records.lock().unwrap();
            if let Some(conn) = guard.get_mut(idx) {
                conn.all_msgs.push(record.clone());
                if conn.w_sent {
                    conn.post_w.push(record);
                }
            }
        }

        match code {
            'X' => break,
            'Q' => {
                let q = query.unwrap_or_default();
                let upper = q.to_ascii_uppercase();
                if upper.contains("START_REPLICATION") {
                    {
                        let mut guard = records.lock().unwrap();
                        if let Some(conn) = guard.get_mut(idx) {
                            conn.w_sent = true;
                        }
                    }
                    // CopyBothResponse 'W': format=0, num_columns=0.
                    let mut out = pg_msg(b'W', &[0, 0, 0]);
                    let postw = if upper.contains("POSTW=NONE") {
                        b'N'
                    } else if upper.contains("POSTW=T") {
                        b'T'
                    } else {
                        b'I'
                    };
                    if postw != b'N' {
                        if postw == b'T' {
                            in_tx = true;
                        } else {
                            in_tx = false;
                        }
                        out.extend_from_slice(&ready_for_query(postw));
                    }
                    socket.write_all(&out).await?;
                    socket.flush().await?;
                } else {
                    let tag = if upper.starts_with("BEGIN") {
                        in_tx = true;
                        "BEGIN"
                    } else if upper.starts_with("ROLLBACK") {
                        in_tx = false;
                        "ROLLBACK"
                    } else if upper.starts_with("COMMIT") {
                        in_tx = false;
                        "COMMIT"
                    } else if upper.starts_with("PREPARE") {
                        "PREPARE"
                    } else if upper.starts_with("DISCARD") {
                        "DISCARD ALL"
                    } else if upper.starts_with("DEALLOCATE") {
                        "DEALLOCATE ALL"
                    } else if upper.starts_with("RESET") {
                        "RESET"
                    } else if upper.starts_with("SET") {
                        "SET"
                    } else if upper.starts_with("SELECT") {
                        "SELECT 0"
                    } else {
                        "OK"
                    };
                    let status = if in_tx { b'T' } else { b'I' };
                    let mut out = command_complete(tag);
                    out.extend_from_slice(&ready_for_query(status));
                    socket.write_all(&out).await?;
                    socket.flush().await?;
                }
            }
            'S' => {
                let status = if in_tx { b'T' } else { b'I' };
                socket.write_all(&ready_for_query(status)).await?;
                socket.flush().await?;
            }
            'P' => {
                socket.write_all(&pg_msg(b'1', &[])).await?;
                socket.flush().await?;
            }
            'B' => {
                socket.write_all(&pg_msg(b'2', &[])).await?;
                socket.flush().await?;
            }
            'D' => {
                socket.write_all(&pg_msg(b'n', &[])).await?;
                socket.flush().await?;
            }
            'E' => {
                socket.write_all(&command_complete("SELECT 0")).await?;
                socket.flush().await?;
            }
            'H' => {
                socket.flush().await?;
            }
            _ => {
                socket.flush().await?;
            }
        }
    }
    Ok(())
}

fn mock_address(port: u16) -> Address {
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

async fn connect_mock(mock: &Mock, replication: bool) -> (Server, usize) {
    let idx = mock.records.lock().unwrap().len();
    let options = if replication {
        ServerOptions::new_replication()
    } else {
        ServerOptions::default()
    };
    let server = Server::connect(
        &mock_address(mock.port),
        options,
        ConnectReason::Other,
        Arc::new(Oids::default()),
    )
    .await
    .expect("probe setup: connect to mock backend");
    let mut spins = 0;
    while mock.records.lock().unwrap().len() <= idx {
        spins += 1;
        if spins > 400 {
            panic!("probe setup: mock backend did not record connection");
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    (server, idx)
}

async fn wait_closed(mock: &Mock, idx: usize, timeout_ms: u64) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
    loop {
        let closed = mock
            .records
            .lock()
            .unwrap()
            .get(idx)
            .map(|r| r.closed)
            .unwrap_or(false);
        if closed {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn make_pool(replication_mode: bool) -> Pool {
    Pool::new(&PoolConfig {
        address: Address::new_test(),
        config: Config {
            max: 1,
            min: 0,
            replication_mode,
            connection_recovery: ConnectionRecovery::Recover,
            checkout_timeout: Duration::from_secs(2),
            rollback_timeout: Duration::from_secs(2),
            ..Config::default()
        },
    })
}

fn cleanup_for(needed: bool) -> Cleanup {
    if needed {
        Cleanup::all()
    } else {
        Cleanup::none()
    }
}

/// Set sync_prepared first (so a later BEGIN's ReadyForQuery('T') cannot be
/// overwritten by an idle ReadyForQuery), then in_transaction, then leave a
/// simple query response unread to set needs_drain.
async fn setup_flags(server: &mut Server, it: bool, sync: bool, drain: bool) {
    if sync {
        server
            .execute("PREPARE p_probe AS SELECT 1")
            .await
            .expect("probe setup: PREPARE");
        check!(
            server.sync_prepared(),
            "probe setup: sync_prepared flag not set after PREPARE"
        );
    }
    if it {
        server.execute("BEGIN").await.expect("probe setup: BEGIN");
        check!(
            server.in_transaction(),
            "probe setup: in_transaction flag not set after BEGIN"
        );
    }
    if drain {
        server
            .send(
                &vec![
                    Parse::named("m3_drain", "SELECT 1").into(),
                    Flush.into(),
                ]
                .into(),
            )
            .await
            .expect("probe setup: send unread Parse+Flush");
        check!(
            server.needs_drain(),
            "probe setup: needs_drain flag not set after unread Parse+Flush"
        );
    }
}

fn combo_flags(mask: u8) -> (bool, bool, bool, bool) {
    (
        mask & 1 != 0,
        mask & 2 != 0,
        mask & 4 != 0,
        mask & 8 != 0,
    )
}

#[tokio::test]
async fn prove_it_m3_recovery_needed_matrix_replication_true() {
    let seed = trial_seed();
    let mock = start_mock().await;
    let pool = make_pool(true);
    let mut needed_false = 0usize;

    for mask in 0u8..16 {
        let (it, cleanup_needed, sync, drain) = combo_flags(mask);
        let (mut server, idx) = connect_mock(&mock, true).await;
        check!(
            server.replication_mode(),
            "probe setup: replication_mode false for mask={mask}"
        );
        setup_flags(&mut server, it, sync, drain).await;
        let cleanup = cleanup_for(cleanup_needed);
        check!(
            server.in_transaction() == it
                && cleanup.needed() == cleanup_needed
                && server.sync_prepared() == sync
                && server.needs_drain() == drain,
            "probe setup: trigger flags mismatch for mask={mask}: got it={} cleanup={} sync={} drain={}",
            server.in_transaction(),
            cleanup.needed(),
            server.sync_prepared(),
            server.needs_drain()
        );

        let recovery = Recovery::new(Box::new(server), pool.clone(), cleanup);
        check!(
            !recovery.needed,
            "replication_mode=true combo mask={mask} (in_transaction={it}, cleanup.needed()={cleanup_needed}, sync_prepared={sync}, needs_drain={drain}) produced needed=true"
        );
        needed_false += 1;
        drop(recovery);
        let _ = wait_closed(&mock, idx, 1000).await;
    }

    check!(
        needed_false == 16,
        "expected 16/16 replication matrix combos with needed=false, got {needed_false}"
    );
    println!("M3_SEED seed={seed}");
    println!(
        "M3_REPL_MATRIX combos=16 needed_false={needed_false} replication_true=true"
    );
}

#[tokio::test]
async fn prove_it_m3_non_replication_negative_control() {
    let seed = trial_seed();
    let mock = start_mock().await;
    let pool = make_pool(false);
    let mut triggered = 0usize;
    let mut needed_true = 0usize;
    let mut needed_false = 0usize;
    let mut rollback_cases = 0usize;
    let mut cleanup_cases = 0usize;
    let mut sync_cases = 0usize;
    let mut prepared_cases = 0usize;

    for mask in 0u8..16 {
        let (it, cleanup_needed, sync, drain) = combo_flags(mask);
        let any = it || cleanup_needed || sync || drain;
        let (mut server, idx) = connect_mock(&mock, false).await;
        check!(
            !server.replication_mode(),
            "probe setup: replication_mode true for non-replication mask={mask}"
        );
        setup_flags(&mut server, it, sync, drain).await;
        let cleanup = cleanup_for(cleanup_needed);
        check!(
            server.in_transaction() == it
                && cleanup.needed() == cleanup_needed
                && server.sync_prepared() == sync
                && server.needs_drain() == drain,
            "probe setup: trigger flags mismatch for non-replication mask={mask}: got it={} cleanup={} sync={} drain={}",
            server.in_transaction(),
            cleanup.needed(),
            server.sync_prepared(),
            server.needs_drain()
        );

        let recovery = Recovery::new(Box::new(server), pool.clone(), cleanup);
        if !any {
            check!(
                !recovery.needed,
                "replication_mode=false all-false combo mask=0 produced needed=true"
            );
            needed_false += 1;
            drop(recovery);
            let _ = wait_closed(&mock, idx, 1000).await;
            continue;
        }

        check!(
            recovery.needed,
            "replication_mode=false combo mask={mask} (in_transaction={it}, cleanup.needed()={cleanup_needed}, sync_prepared={sync}, needs_drain={drain}) produced needed=false; the skip must be replication-scoped only"
        );
        recovery.recover();
        let closed = wait_closed(&mock, idx, 3000).await;
        check!(
            closed,
            "replication_mode=false combo mask={mask} recovery did not complete/close within 3000ms"
        );

        let msgs = mock
            .records
            .lock()
            .unwrap()
            .get(idx)
            .unwrap()
            .all_msgs
            .clone();
        let rollback = msgs.iter().any(|m| {
            m.code == 'Q'
                && m.query
                    .as_deref()
                    .map(|q| q.to_ascii_uppercase().contains("ROLLBACK"))
                    .unwrap_or(false)
        });
        let cleanup_wire = msgs.iter().any(|m| {
            m.code == 'Q'
                && m.query
                    .as_deref()
                    .map(|q| {
                        let u = q.to_ascii_uppercase();
                        u.contains("DISCARD ALL")
                            || u.contains("RESET ALL")
                            || u.contains("SET SESSION AUTHORIZATION")
                            || u.contains("PG_ADVISORY_UNLOCK_ALL")
                            || u.contains("DEALLOCATE ALL")
                    })
                    .unwrap_or(false)
        });
        let sync_wire = msgs.iter().any(|m| m.code == 'S');
        let prepared_wire = msgs.iter().any(|m| {
            m.code == 'Q'
                && m.query
                    .as_deref()
                    .map(|q| q.to_ascii_uppercase().contains("PG_PREPARED_STATEMENTS"))
                    .unwrap_or(false)
        });

        if it {
            check!(
                rollback,
                "replication_mode=false combo mask={mask} in_transaction=true emitted no ROLLBACK recovery message on the wire"
            );
            rollback_cases += 1;
        }
        if cleanup_needed {
            check!(
                cleanup_wire,
                "replication_mode=false combo mask={mask} cleanup.needed()=true emitted no cleanup recovery query on the wire"
            );
            cleanup_cases += 1;
        }
        if sync {
            check!(
                prepared_wire,
                "replication_mode=false combo mask={mask} sync_prepared=true emitted no pg_prepared_statements recovery query on the wire"
            );
            prepared_cases += 1;
        }
        if drain {
            check!(
                sync_wire,
                "replication_mode=false combo mask={mask} needs_drain=true emitted no Sync recovery message on the wire"
            );
            sync_cases += 1;
        }
        check!(
            rollback || cleanup_wire || sync_wire || prepared_wire,
            "replication_mode=false combo mask={mask} emitted zero recovery messages on the wire"
        );

        triggered += 1;
        needed_true += 1;
    }

    check!(
        triggered == 15 && needed_true == 15 && needed_false == 1,
        "expected 15 triggered/needed=true combos and 1 all-false needed=false combo, got triggered={triggered} needed_true={needed_true} needed_false={needed_false}"
    );
    check!(
        rollback_cases == 8
            && cleanup_cases == 8
            && sync_cases == 8
            && prepared_cases == 8,
        "recovery wire message coverage mismatch: rollback={rollback_cases} cleanup={cleanup_cases} sync={sync_cases} prepared={prepared_cases}"
    );
    println!("M3_SEED seed={seed}");
    println!(
        "M3_NEG_MATRIX combos=16 triggered={triggered} needed_true={needed_true} needed_false={needed_false} rollback_cases={rollback_cases} cleanup_cases={cleanup_cases} sync_cases={sync_cases} prepared_cases={prepared_cases}"
    );
}

#[tokio::test]
async fn prove_it_m3_force_close_matrix() {
    let seed = trial_seed();
    let mock = start_mock().await;
    let pool = make_pool(false);
    let mut needed_false = 0usize;

    for mask in 0u8..16 {
        let (it, cleanup_needed, sync, drain) = combo_flags(mask);
        let (mut server, idx) = connect_mock(&mock, false).await;
        check!(
            !server.replication_mode(),
            "probe setup: replication_mode true for force-close mask={mask}"
        );
        setup_flags(&mut server, it, sync, drain).await;
        server.force_close();
        check!(
            server.is_force_close(),
            "probe setup: is_force_close false after force_close() for mask={mask}"
        );
        let cleanup = cleanup_for(cleanup_needed);
        check!(
            server.in_transaction() == it
                && cleanup.needed() == cleanup_needed
                && server.sync_prepared() == sync,
            "probe setup: trigger flags mismatch for force-close mask={mask}"
        );

        let recovery = Recovery::new(Box::new(server), pool.clone(), cleanup);
        check!(
            !recovery.needed,
            "is_force_close()=true combo mask={mask} (in_transaction={it}, cleanup.needed()={cleanup_needed}, sync_prepared={sync}, needs_drain={drain}, replication_mode=false) produced needed=true"
        );
        needed_false += 1;
        drop(recovery);
        let _ = wait_closed(&mock, idx, 1000).await;
    }

    check!(
        needed_false == 16,
        "expected 16/16 force-close combos with needed=false, got {needed_false}"
    );
    println!("M3_SEED seed={seed}");
    println!(
        "M3_FORCE_CLOSE_MATRIX combos=16 needed_false={needed_false} force_close=true"
    );
}

#[tokio::test]
async fn prove_it_m3_mock_zero_post_w_across_matrix() {
    let seed = trial_seed();
    let mock = start_mock().await;
    let pool = make_pool(true);
    let mut w_observed = 0usize;
    let mut post_w_statements = 0usize;
    let mut post_w_terminate = 0usize;

    for mask in 0u8..16 {
        let (it, cleanup_needed, sync, drain) = combo_flags(mask);
        let (mut server, idx) = connect_mock(&mock, true).await;
        check!(
            server.replication_mode(),
            "probe setup: replication_mode false for W-matrix mask={mask}"
        );

        // Setup non-W flags before the 'W' response.
        if sync {
            server
                .execute("PREPARE p_probe AS SELECT 1")
                .await
                .expect("probe setup: PREPARE");
            check!(
                server.sync_prepared(),
                "probe setup: sync_prepared not set for W-matrix mask={mask}"
            );
        }
        if it {
            server.execute("BEGIN").await.expect("probe setup: BEGIN");
            check!(
                server.in_transaction(),
                "probe setup: in_transaction not set for W-matrix mask={mask}"
            );
        }

        let postw = if drain {
            "NONE"
        } else if it {
            "T"
        } else {
            "I"
        };
        let tag = format!("m3slot_{:x}_{}", seed & 0xffff_ffff, mask);
        let query =
            format!("START_REPLICATION SLOT {tag} LOGICAL 0/0 (POSTW={postw})");
        server
            .send(&vec![Query::new(&query).into()].into())
            .await
            .expect("probe setup: send START_REPLICATION");
        let w_msg = tokio::time::timeout(Duration::from_secs(2), server.read())
            .await
            .expect("probe setup: timed out waiting for W")
            .expect("probe setup: read W response");
        check!(
            w_msg.code() == 'W',
            "expected 'W' CopyBoth response for W-matrix mask={mask}, got '{}'",
            w_msg.code()
        );
        if !drain {
            let z_msg = tokio::time::timeout(Duration::from_secs(2), server.read())
                .await
                .expect("probe setup: timed out waiting for post-W ReadyForQuery")
                .expect("probe setup: read post-W ReadyForQuery");
            check!(
                z_msg.code() == 'Z',
                "expected post-W ReadyForQuery for W-matrix mask={mask}, got '{}'",
                z_msg.code()
            );
        }

        let cleanup = cleanup_for(cleanup_needed);
        check!(
            server.replication_mode()
                && server.in_transaction() == it
                && cleanup.needed() == cleanup_needed
                && server.sync_prepared() == sync
                && server.needs_drain() == drain,
            "probe setup: W-matrix flags mismatch mask={mask}: replication={} it={} cleanup={} sync={} drain={}",
            server.replication_mode(),
            server.in_transaction(),
            cleanup.needed(),
            server.sync_prepared(),
            server.needs_drain()
        );

        let recovery = Recovery::new(Box::new(server), pool.clone(), cleanup);
        check!(
            !recovery.needed,
            "replication_mode=true W-matrix combo mask={mask} (in_transaction={it}, cleanup.needed()={cleanup_needed}, sync_prepared={sync}, needs_drain={drain}) produced needed=true after 'W'"
        );
        recovery.recover();
        let closed = wait_closed(&mock, idx, 3000).await;
        check!(
            closed,
            "W-matrix mask={mask} replication connection did not close within 3000ms after 'W'"
        );

        let rec = mock.records.lock().unwrap().get(idx).unwrap().clone();
        check!(
            rec.w_sent,
            "W-matrix mask={mask}: mock backend did not observe 'W'"
        );
        w_observed += 1;

        let mut stmts = 0usize;
        let mut terminates = 0usize;
        let mut codes = Vec::new();
        for msg in &rec.post_w {
            if msg.code == 'X' {
                terminates += 1;
            } else {
                stmts += 1;
                codes.push(format!("{}:{:?}", msg.code, msg.query));
            }
        }
        check!(
            stmts == 0,
            "mock backend recorded {} post-'W' protocol statement(s) on replication connection for W-matrix mask={mask}: {}",
            stmts,
            codes.join(", ")
        );
        check!(
            terminates <= 1,
            "mock backend recorded {} Terminate 'X' messages after 'W' for W-matrix mask={mask}",
            terminates
        );
        post_w_statements += stmts;
        post_w_terminate += terminates;
    }

    check!(
        w_observed == 16,
        "expected 'W' observed on 16/16 replication connections, got {w_observed}"
    );
    check!(
        post_w_statements == 0,
        "mock backend recorded {post_w_statements} post-'W' protocol statements across full matrix"
    );
    println!("M3_SEED seed={seed}");
    println!(
        "M3_MOCK_POST_W combos=16 w_observed={w_observed} post_w_statements={post_w_statements} post_w_terminate={post_w_terminate}"
    );
}
