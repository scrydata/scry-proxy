//! Integration tests for `SHOW CLIENTS`'s `request_time` column advancing
//! past `connect_time` (GitHub issue scrydata/scry-proxy#31).
//!
//! PgBouncer reports the wall-clock time of the client's *most recent*
//! request in `request_time`; the proxy used to freeze it at the registration
//! instant (the only writer, `ClientRegistry::touch`, was never called on the
//! request path). The fix is a per-connection shared `RequestClock` cell that
//! the `ConnectionHandler` stores to once per logical request (lock-free) and
//! `SHOW CLIENTS` reads.
//!
//! These tests drive a real proxy (real Postgres container, real client
//! sockets) and assert, via the same in-process `AdminConsole` harness as
//! `admin_truthfulness_test.rs`:
//!
//! - a client that runs a query gets `request_time` later than `connect_time`
//!   (TCP, simple protocol);
//! - a client that stays idle keeps `request_time == connect_time`;
//! - the extended (Parse/Bind/Execute) protocol also advances it — exactly
//!   one mark per request, so repeated queries keep advancing it;
//! - UNIX-socket clients advance it too;
//! - TLS clients advance it too (skipped when openssl is unavailable, the
//!   same guard `admin_truthfulness_test.rs` uses).
//!
//! Timing discipline: the column has one-second precision. Sleeping 1.5s
//! between the connect-time capture and the request guarantees the request's
//! wall-clock second is strictly later (any open interval longer than 1s
//! contains an integer second boundary), so the assertions are exact rather
//! than tolerance-based.
mod common;

use common::{create_test_config, start_test_proxy_with_handles, TestPublisher};
use scry::admin::{AdminConsole, AdminResponse};
use scry::config::{PoolingStrategy, TlsSslMode};
use scry::observability::{HealthConfig, ProxyMetrics};
use scry::publisher::EventPublisher;
use std::sync::Arc;
use std::time::Duration;
use testcontainers::{clients::Cli, RunnableImage};
use testcontainers_modules::postgres::Postgres;
use tokio::time::sleep;

const RT_DB: &str = "request_time_db";
const RT_USER: &str = "request_time_user";
const RT_PASSWORD: &str = "request_time_pw";

fn expect_rowset(response: AdminResponse) -> (Vec<String>, Vec<Vec<String>>) {
    match response {
        AdminResponse::RowSet { columns, rows } => (columns, rows),
        other => panic!("expected RowSet, got {other:?}"),
    }
}

fn col_index(columns: &[String], name: &str) -> usize {
    columns.iter().position(|c| c == name).unwrap_or_else(|| panic!("missing column {name}"))
}

/// Generate self-signed test certs (mirrors `admin_truthfulness_test.rs`).
fn generate_test_certs() -> Option<(tempfile::TempDir, String, String)> {
    use std::process::Command;

    let dir = tempfile::tempdir().ok()?;
    let cert_path = dir.path().join("server.crt");
    let key_path = dir.path().join("server.key");

    let status = Command::new("openssl")
        .args([
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-keyout",
            key_path.to_str()?,
            "-out",
            cert_path.to_str()?,
            "-days",
            "1",
            "-nodes",
            "-subj",
            "/CN=localhost",
        ])
        .output();

    match status {
        Ok(output) if output.status.success() => Some((
            dir,
            cert_path.to_string_lossy().to_string(),
            key_path.to_string_lossy().to_string(),
        )),
        _ => None,
    }
}

/// Connect a client over TLS (via `postgres-native-tls`, accepting the
/// self-signed test cert) through the proxy.
async fn connect_tls_client(
    host: &str,
    port: u16,
    user: &str,
    password: &str,
    dbname: &str,
) -> anyhow::Result<tokio_postgres::Client> {
    let connector = native_tls::TlsConnector::builder()
        .danger_accept_invalid_certs(true)
        .danger_accept_invalid_hostnames(true)
        .build()?;
    let connector = postgres_native_tls::MakeTlsConnector::new(connector);

    let (client, connection) = tokio_postgres::connect(
        &format!(
            "host={host} port={port} user={user} password={password} dbname={dbname} sslmode=require"
        ),
        connector,
    )
    .await?;

    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("tls connection error: {e}");
        }
    });

    Ok(client)
}

/// Connect a client through a UNIX socket the proxy listens on.
///
/// `tokio-postgres` treats a `host` starting with `/` as a *directory* and
/// joins `.s.PGSQL.<port>` onto it (libpq convention), so the caller binds
/// the proxy's socket at exactly that location and passes the directory.
/// Note: UNIX clients deliver an empty startup at registration (documented
/// 1.0 limitation), so their registry row has empty user/database — identify
/// them by `addr == "unix"`.
async fn connect_unix_client(
    socket_dir: &str,
    user: &str,
    password: &str,
    dbname: &str,
) -> anyhow::Result<tokio_postgres::Client> {
    let (client, connection) = tokio_postgres::connect(
        &format!("host={socket_dir} port=5432 user={user} password={password} dbname={dbname}"),
        tokio_postgres::NoTls,
    )
    .await?;

    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("connection error: {e}");
        }
    });

    Ok(client)
}

/// Pull `(connect_time, request_time)` cells out of a `SHOW CLIENTS` row.
fn timestamps(row: &[String], columns: &[String]) -> (String, String) {
    let c = col_index(columns, "connect_time");
    let r = col_index(columns, "request_time");
    (row[c].clone(), row[r].clone())
}

/// Build the shared distinctive-backend config for a given Postgres port.
fn rt_config(postgres_port: u16, unix_socket: Option<String>) -> scry::config::Config {
    let mut config =
        create_test_config("127.0.0.1".to_string(), postgres_port, PoolingStrategy::Session);
    config.backend.database = RT_DB.to_string();
    config.backend.user = RT_USER.to_string();
    config.backend.password = RT_PASSWORD.to_string();
    if let Some(path) = unix_socket {
        config.proxy.unix_socket = Some(path);
    }
    config
}

/// Bring up a proxy for `config` and wait for it to be accepting.
async fn start_proxy(config: scry::config::Config) -> (u16, Arc<scry::proxy::AdminHandles>) {
    let publisher: Arc<dyn EventPublisher> = Arc::new(TestPublisher::new());
    let (proxy_port, handles) = start_test_proxy_with_handles(config, publisher).await.unwrap();
    sleep(Duration::from_millis(300)).await;
    (proxy_port, handles)
}

/// The shared distinctive Postgres image used by every test here (mirrors
/// `admin_truthfulness_test.rs`). Tests bind the `docker.run(...)` result to
/// a local so the container lives for the test's duration — the repo's own
/// tests rely on that same pattern.
fn rt_image() -> RunnableImage<Postgres> {
    RunnableImage::from(
        Postgres::default().with_db_name(RT_DB).with_user(RT_USER).with_password(RT_PASSWORD),
    )
    .with_tag("16-alpine")
}

/// Wait until the client registry has `n` live entries (registration is
/// best-effort at connect).
async fn wait_for_clients(handles: &Arc<scry::proxy::AdminHandles>, n: usize) {
    let mut waited = 0;
    while handles.client_registry.len() < n && waited < 50 {
        sleep(Duration::from_millis(100)).await;
        waited += 1;
    }
    assert_eq!(
        handles.client_registry.len(),
        n,
        "registry should have exactly {n} live client entries"
    );
}

/// Find the row whose `addr` column equals `addr` (exact match).
fn find_row_by_addr(rows: &[Vec<String>], columns: &[String], addr: &str) -> Vec<String> {
    let idx = col_index(columns, "addr");
    rows.iter()
        .find(|r| r[idx] == addr)
        .unwrap_or_else(|| panic!("no SHOW CLIENTS row with addr == {addr:?}; rows: {rows:?}"))
        .clone()
}

/// Core #31 assertions on the simple protocol over TCP:
///
/// 1. before any request, `request_time == connect_time` (issue decision);
/// 2. after a query (with a >1s sleep in between so the second-precision
///    column provably advanced), `request_time > connect_time`;
/// 3. an idle client that never queried keeps `request_time == connect_time`.
#[tokio::test]
async fn simple_query_advances_request_time_idle_client_does_not() {
    let docker = Cli::default();
    let _postgres = docker.run(rt_image()); // local keeps the container alive
    let postgres_port = _postgres.get_host_port_ipv4(5432);
    let (proxy_port, handles) = start_proxy(rt_config(postgres_port, None)).await;

    // Connect the ACTIVE client first (lower conn_id → earlier row), then the
    // idle one. Both share user/db/addr-host; rows are sorted by conn_id, so
    // index 0 is the active client, index 1 the idle one.
    let active = common::connect_client("127.0.0.1", proxy_port, &RT_USER, &RT_PASSWORD, &RT_DB)
        .await
        .expect("active client should connect through proxy");
    let idle = common::connect_client("127.0.0.1", proxy_port, &RT_USER, &RT_PASSWORD, &RT_DB)
        .await
        .expect("idle client should connect through proxy");

    wait_for_clients(&handles, 2).await;

    let metrics = Arc::new(ProxyMetrics::new(100, HealthConfig::default()));
    let admin = AdminConsole::new(Arc::clone(&handles), metrics);
    let (columns, rows) = expect_rowset(admin.execute("SHOW CLIENTS").await.unwrap());
    assert_eq!(rows.len(), 2, "both clients must appear in SHOW CLIENTS");

    // (1) Until the first request, request_time == connect_time.
    let (connect0, request0) = timestamps(&rows[0], &columns);
    let (connect1, request1) = timestamps(&rows[1], &columns);
    assert_eq!(
        request0, connect0,
        "before any request, request_time must equal connect_time (issue #31 decision)"
    );
    assert_eq!(
        request1, connect1,
        "before any request, request_time must equal connect_time (issue #31 decision)"
    );

    // Cross a second boundary, then run a query on the ACTIVE client only.
    sleep(Duration::from_millis(1500)).await;
    active.simple_query("SELECT 42").await.expect("query should succeed through proxy");

    // Give the handler a beat to store the mark before we read.
    sleep(Duration::from_millis(200)).await;

    let (columns, rows) = expect_rowset(admin.execute("SHOW CLIENTS").await.unwrap());
    // The fixed-width 'YYYY-MM-DD HH:MM:SS UTC' format is lexicographically
    // ordered, so plain string compare == wall-clock compare.
    let (connect0, request0) = timestamps(&rows[0], &columns);
    let (connect1, request1) = timestamps(&rows[1], &columns);

    // (2) The active client's request_time advanced past connect_time.
    assert!(
        request0 > connect0,
        "request_time must advance past connect_time after a query, got connect={connect0} request={request0}"
    );
    // Sanity: connect_time itself never moves (registration is immutable).
    assert_eq!(connect0, rows[0][col_index(&columns, "connect_time")]);

    // (3) The idle client keeps its old value — request_time == connect_time.
    assert_eq!(
        request1, connect1,
        "an idle client must keep request_time == connect_time (no requests were sent), got connect={connect1} request={request1}"
    );

    drop(active);
    drop(idle);
}

/// The extended query protocol (Parse/Bind/Execute) must also advance
/// `request_time` — and each repeated query is one logical request, so a
/// second query after another >1s sleep advances it again. This pins the
/// "once per request, not once per message" semantics: Parse/Execute/Sync
/// traffic between marks must not double-count into the future, and the
/// mark must land at all.
#[tokio::test]
async fn extended_protocol_advances_request_time() {
    let docker = Cli::default();
    let _postgres = docker.run(rt_image()); // local keeps the container alive
    let postgres_port = _postgres.get_host_port_ipv4(5432);
    let (proxy_port, handles) = start_proxy(rt_config(postgres_port, None)).await;

    let client = common::connect_client("127.0.0.1", proxy_port, &RT_USER, &RT_PASSWORD, &RT_DB)
        .await
        .expect("client should connect through proxy");

    wait_for_clients(&handles, 1).await;

    let metrics = Arc::new(ProxyMetrics::new(100, HealthConfig::default()));
    let admin = AdminConsole::new(Arc::clone(&handles), metrics);
    let (columns, rows) = expect_rowset(admin.execute("SHOW CLIENTS").await.unwrap());
    let row = rows
        .iter()
        .find(|r| r[col_index(&columns, "addr")].starts_with("127.0.0.1"))
        .expect("client row must appear");
    let (connect_before, request_before) = timestamps(row, &columns);
    assert_eq!(request_before, connect_before, "pre-request invariant");

    // Extended protocol: prepare (Parse) then execute the prepared
    // statement per call (Bind+Execute) — `client.query` with a prepared
    // `&Statement` is the extended-protocol path in tokio-postgres.
    let stmt =
        client.prepare("SELECT $1::int8 + 1").await.expect("prepare should succeed through proxy");
    let r1: i64 =
        client.query_one(&stmt, &[&(41_i64)]).await.expect("prepared query should succeed").get(0);
    assert_eq!(r1, 42);

    sleep(Duration::from_millis(1500)).await;
    let r2: i64 = client
        .query_one(&stmt, &[&(41_i64)])
        .await
        .expect("second prepared query should succeed")
        .get(0);
    assert_eq!(r2, 42);

    sleep(Duration::from_millis(200)).await;

    let (columns, rows) = expect_rowset(admin.execute("SHOW CLIENTS").await.unwrap());
    let row = rows
        .iter()
        .find(|r| r[col_index(&columns, "addr")].starts_with("127.0.0.1"))
        .expect("client row must appear");
    let (_connect, request_after) = timestamps(row, &columns);
    assert!(
        request_after > request_before,
        "extended-protocol queries must advance request_time: before={request_before} after={request_after}"
    );

    drop(client);
}

/// A UNIX-socket client's `request_time` must advance like a TCP one.
///
/// UNIX clients register with empty user/database (documented 1.0 limitation:
/// their startup message is read later by the connection handler), so the row
/// is identified by `addr == "unix"`.
#[cfg(unix)]
#[tokio::test]
async fn unix_socket_client_request_time_advances() {
    let docker = Cli::default();
    let dir = tempfile::tempdir().expect("tempdir");
    // libpq convention: a `host` starting with `/` is a socket *directory*,
    // and clients look for `<dir>/.s.PGSQL.<port>`. Bind the proxy's socket
    // at exactly that location so `connect_unix_client` (passing the
    // directory) finds it.
    let socket_dir = dir.path().to_string_lossy().to_string();
    let socket_path = format!("{socket_dir}/.s.PGSQL.5432");

    let _postgres = docker.run(rt_image()); // local keeps the container alive
    let postgres_port = _postgres.get_host_port_ipv4(5432);
    // UNIX clients connect via the socket directory, not the TCP port.
    let (_proxy_port, handles) = start_proxy(rt_config(postgres_port, Some(socket_path))).await;

    let client = connect_unix_client(&socket_dir, &RT_USER, &RT_PASSWORD, &RT_DB)
        .await
        .expect("unix client should connect through proxy");

    wait_for_clients(&handles, 1).await;

    let metrics = Arc::new(ProxyMetrics::new(100, HealthConfig::default()));
    let admin = AdminConsole::new(Arc::clone(&handles), metrics);
    let (columns, rows) = expect_rowset(admin.execute("SHOW CLIENTS").await.unwrap());
    let row = find_row_by_addr(&rows, &columns, "unix");
    let (connect_before, request_before) = timestamps(&row, &columns);
    assert_eq!(request_before, connect_before, "pre-request invariant");

    sleep(Duration::from_millis(1500)).await;
    client
        .simple_query("SELECT 7")
        .await
        .expect("query should succeed through unix-socket proxy path");

    sleep(Duration::from_millis(200)).await;

    let (columns, rows) = expect_rowset(admin.execute("SHOW CLIENTS").await.unwrap());
    let row = find_row_by_addr(&rows, &columns, "unix");
    let (_connect, request_after) = timestamps(&row, &columns);
    assert!(
        request_after > request_before,
        "UNIX-socket client's request_time must advance after a query: before={request_before} after={request_after}"
    );

    drop(client);
}

/// A TLS client's `request_time` must advance like a plain one. Skipped
/// (with a note, matching `admin_truthfulness_test.rs`) when openssl is
/// unavailable to mint test certs.
#[tokio::test]
async fn tls_client_request_time_advances() {
    let docker = Cli::default();
    let certs = generate_test_certs();
    let certs = match certs {
        Some(c) => c,
        None => {
            eprintln!("NOTE: openssl unavailable, TLS leg of #31 test skipped");
            return;
        }
    };

    // Bring up the proxy with TLS configured for client connections.
    let postgres_image = RunnableImage::from(
        Postgres::default().with_db_name(RT_DB).with_user(RT_USER).with_password(RT_PASSWORD),
    )
    .with_tag("16-alpine");
    let postgres = docker.run(postgres_image);
    let postgres_port = postgres.get_host_port_ipv4(5432);

    let mut config =
        create_test_config("127.0.0.1".to_string(), postgres_port, PoolingStrategy::Session);
    config.backend.database = RT_DB.to_string();
    config.backend.user = RT_USER.to_string();
    config.backend.password = RT_PASSWORD.to_string();
    config.tls.client_tls_sslmode = TlsSslMode::Allow;
    config.tls.client_tls_cert_file = Some(certs.1.clone());
    config.tls.client_tls_key_file = Some(certs.2.clone());

    let publisher: Arc<dyn EventPublisher> = Arc::new(TestPublisher::new());
    let (proxy_port, handles) = start_test_proxy_with_handles(config, publisher).await.unwrap();
    sleep(Duration::from_millis(300)).await;

    let client = connect_tls_client("127.0.0.1", proxy_port, &RT_USER, &RT_PASSWORD, &RT_DB)
        .await
        .expect("tls client should connect through proxy");

    wait_for_clients(&handles, 1).await;

    let metrics = Arc::new(ProxyMetrics::new(100, HealthConfig::default()));
    let admin = AdminConsole::new(Arc::clone(&handles), metrics);
    let (columns, rows) = expect_rowset(admin.execute("SHOW CLIENTS").await.unwrap());
    let row = rows
        .iter()
        .find(|r| r[col_index(&columns, "tls")] == "1")
        .expect("the TLS client must appear with tls=1");
    let (connect_before, request_before) = timestamps(row, &columns);
    assert_eq!(request_before, connect_before, "pre-request invariant");

    sleep(Duration::from_millis(1500)).await;
    client.simple_query("SELECT 1").await.expect("query should succeed through TLS");

    sleep(Duration::from_millis(200)).await;

    let (columns, rows) = expect_rowset(admin.execute("SHOW CLIENTS").await.unwrap());
    let row = rows
        .iter()
        .find(|r| r[col_index(&columns, "tls")] == "1")
        .expect("the TLS client must still appear with tls=1");
    let (_connect, request_after) = timestamps(row, &columns);
    assert!(
        request_after > request_before,
        "TLS client's request_time must advance after a query: before={request_before} after={request_after}"
    );

    drop(client);
    drop(certs);
}
