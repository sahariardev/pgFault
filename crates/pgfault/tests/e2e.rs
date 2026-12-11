//! Real-PostgreSQL end-to-end scenarios.
//!
//! Gated by `PGFAULT_E2E=1` and skipped otherwise, so a plain `cargo test` stays
//! green without Docker or a database. The nightly workflow starts
//! `docker/compose.yaml` (PostgreSQL 14 and 18) and runs this test.
//!
//! Covered here:
//! - a direct `psql` query succeeds through the proxy with no client config
//!   beyond host/port/password;
//! - an API-created `error_response` rule changes the client-visible result;
//! - the decision log explains the injection;
//! - deleting the rule restores normal behaviour;
//! - `pgbench -S` runs through the proxy with zero failed transactions
//!   (throughput ratio asserted when `PGFAULT_PERF=1`).
//!
//! Every failure leaves `target/e2e/<pid>/` with the config, proxy logs,
//! decisions, sessions, and a `repro.md`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::fs::{self, File};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

const TOKEN: &str = "e2e-token";

fn enabled() -> bool {
    std::env::var("PGFAULT_E2E").ok().as_deref() == Some("1")
}

fn has(binary: &str) -> bool {
    Command::new(binary)
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok()
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .expect("local addr")
        .port()
}

fn artifact_dir(backend: &str) -> PathBuf {
    let base = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target"));
    let tag = backend.replace([':', '.'], "_");
    let dir = base
        .join("e2e")
        .join(format!("{}-{tag}", std::process::id()));
    fs::create_dir_all(&dir).expect("create artifact dir");
    dir
}

struct Guard {
    child: Option<Child>,
    dir: PathBuf,
    success: bool,
    control_port: u16,
    frontend_port: u16,
    backend: String,
}

impl Drop for Guard {
    fn drop(&mut self) {
        if !self.success {
            let _ = fs::write(
                self.dir.join("repro.md"),
                format!(
                    "# pgFault E2E failure\n\n\
                     Backend: `{}`\n\n\
                     Direct backend:\n```\npsql \"host=127.0.0.1 port={} user=postgres dbname=postgres sslmode=disable\"\n```\n\n\
                     Through the proxy:\n```\nPGPASSWORD=secret psql \"host=127.0.0.1 port={} user=alice dbname=postgres sslmode=disable\"\n```\n\n\
                     API:\n```\ncurl -H 'authorization: Bearer {}' http://127.0.0.1:{}/v1/decisions\n```\n\n\
                     Artifacts: `{}`\n",
                    self.backend,
                    self.backend.rsplit(':').next().unwrap_or("5432"),
                    self.frontend_port,
                    TOKEN,
                    self.control_port,
                    self.dir.display()
                ),
            );

            for (name, path) in [
                ("decisions.json", "/v1/decisions"),
                ("sessions.json", "/v1/sessions"),
            ] {
                if let Ok((_, body)) = http(self.control_port, "GET", path, Some(TOKEN), None) {
                    let _ = fs::write(self.dir.join(name), body);
                }
            }
        }

        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn http(
    port: u16,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&str>,
) -> std::io::Result<(u16, String)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port))?;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;

    let body = body.unwrap_or("");
    let mut request =
        format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n");
    if let Some(token) = token {
        request.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    if !body.is_empty() {
        request.push_str("Content-Type: application/json\r\n");
    }
    request.push_str(&format!("Content-Length: {}\r\n\r\n{body}", body.len()));

    stream.write_all(request.as_bytes())?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;

    let status = response
        .split_whitespace()
        .nth(1)
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_owned())
        .unwrap_or_default();
    Ok((status, body))
}

#[allow(
    clippy::disallowed_methods,
    reason = "blocking E2E harness polls an external process"
)]
async fn wait_for_control(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok((200, _)) = http(port, "GET", "/healthz", None, None) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "control plane did not become ready"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn pg_scalar(
    port: u16,
    user: &str,
    password: Option<&str>,
    sql: &str,
) -> Result<i32, tokio_postgres::Error> {
    let mut connection = format!(
        "host=127.0.0.1 port={port} user={user} dbname=postgres \
         sslmode=disable application_name=pgfault-e2e"
    );
    if let Some(password) = password {
        connection.push_str(&format!(" password={password}"));
    }

    let (client, connection) = tokio_postgres::connect(&connection, tokio_postgres::NoTls).await?;
    let task = tokio::spawn(async move {
        let _ = connection.await;
    });

    let result = client.query_one(sql, &[]).await;
    drop(client);
    let _ = task.await;

    result.map(|row| row.get::<_, i32>(0))
}

fn psql(port: u16, user: &str, password: Option<&str>, args: &[&str]) -> Output {
    let mut command = Command::new("psql");
    command
        .args([
            "-h",
            "127.0.0.1",
            "-p",
            &port.to_string(),
            "-U",
            user,
            "-d",
            "postgres",
            "-v",
            "ON_ERROR_STOP=1",
            "-v",
            "VERBOSITY=verbose",
        ])
        .args(args)
        .env("PGCONNECT_TIMEOUT", "10")
        .env("PGSSLMODE", "disable")
        .stdin(Stdio::null());

    if let Some(password) = password {
        command.env("PGPASSWORD", password);
    }

    command.output().expect("run psql")
}

fn create_proxy(backend: &str, dir: &Path) -> (u16, u16, Child, PathBuf) {
    let binary = env!("CARGO_BIN_EXE_pgfault");
    let frontend_port = free_port();
    let control_port = free_port();
    let users_path = dir.join("users.yaml");

    let mut hasher = Command::new(binary)
        .args([
            "hash-password",
            "--password-stdin",
            "--format",
            "yaml-snippet",
            "--user",
            "alice",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn hash-password");
    hasher
        .stdin
        .as_mut()
        .expect("stdin")
        .write_all(b"secret\n")
        .expect("write password");
    let output = hasher.wait_with_output().expect("hash-password");
    assert!(output.status.success(), "hash-password failed");
    fs::write(&users_path, &output.stdout).expect("write users.yaml");

    let config = format!(
        "listen:\n  frontend: \"127.0.0.1:{frontend_port}\"\n\
         backend:\n  address: \"{backend}\"\n  tls:\n    mode: disable\n\
         credentials:\n  source: file\n  file: \"{}\"\n\
         control:\n  bind: \"127.0.0.1:{control_port}\"\n  token_env: \"PGFAULT_E2E_TOKEN\"\n\
         limits:\n  capture_query_text: true\n",
        users_path.display().to_string().replace('\\', "/")
    );
    let config_path = dir.join("pgfault.yaml");
    fs::write(&config_path, config).expect("write config");

    let stdout = File::create(dir.join("proxy.stdout.log")).expect("stdout");
    let stderr = File::create(dir.join("proxy.stderr.log")).expect("stderr");

    let child = Command::new(binary)
        .args([
            "proxy",
            "--config",
            config_path.to_str().expect("utf-8 path"),
        ])
        .env("PGFAULT_E2E_TOKEN", TOKEN)
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr))
        .spawn()
        .expect("spawn proxy");

    (frontend_port, control_port, child, config_path)
}

fn parse_tps(output: &str) -> Option<f64> {
    output.lines().find_map(|line| {
        let line = line.trim();
        let rest = line.strip_prefix("tps = ")?;
        rest.split_whitespace().next()?.parse().ok()
    })
}

fn backend_port(backend: &str) -> u16 {
    backend
        .rsplit(':')
        .next()
        .and_then(|value| value.parse().ok())
        .unwrap_or(5432)
}

async fn scenario(backend: &str) {
    let dir = artifact_dir(backend);
    let (frontend_port, control_port, child, _config_path) = create_proxy(backend, &dir);
    let mut guard = Guard {
        child: Some(child),
        dir: dir.clone(),
        success: false,
        control_port,
        frontend_port,
        backend: backend.to_owned(),
    };

    wait_for_control(control_port).await;

    // Baseline: direct and proxied queries return the same value.
    let direct = pg_scalar(backend_port(backend), "postgres", None, "select 42")
        .await
        .expect("direct postgres");
    assert_eq!(direct, 42);

    let proxied = pg_scalar(frontend_port, "alice", Some("secret"), "select 42")
        .await
        .expect("proxied postgres");
    assert_eq!(proxied, 42);

    if has("psql") {
        let direct = psql(
            backend_port(backend),
            "postgres",
            None,
            &["-Atc", "select 42"],
        );
        assert!(direct.status.success(), "direct psql failed: {direct:?}");

        let proxied = psql(
            frontend_port,
            "alice",
            Some("secret"),
            &["-Atc", "select 42"],
        );
        assert!(
            proxied.status.success(),
            "proxied psql failed: {}\n{}",
            String::from_utf8_lossy(&proxied.stdout),
            String::from_utf8_lossy(&proxied.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&proxied.stdout).trim(), "42");
    }

    // API-created rule changes the client's result.
    let rule = serde_json::json!({
        "id": "e2e-fail",
        "match": {
            "direction": "frontend_to_backend",
            "phase": "query",
            "count": 1,
            "seed": 1
        },
        "action": {
            "type": "error_response",
            "severity": "ERROR",
            "sqlstate": "40001",
            "message": "e2e injected"
        }
    });
    let (status, body) = http(
        control_port,
        "POST",
        "/v1/rules",
        Some(TOKEN),
        Some(&rule.to_string()),
    )
    .expect("create rule");
    assert_eq!(status, 201, "create rule: {body}");

    let error = pg_scalar(frontend_port, "alice", Some("secret"), "select 1")
        .await
        .expect_err("the injected error should fail the query");
    let db_error = error.as_db_error().expect("a database error");
    assert_eq!(db_error.code().code(), "40001");
    assert!(
        db_error.message().contains("e2e injected"),
        "unexpected message: {}",
        db_error.message()
    );

    if has("psql") {
        let failed = psql(
            frontend_port,
            "alice",
            Some("secret"),
            &["-Atc", "select 1"],
        );
        let stderr = String::from_utf8_lossy(&failed.stderr);
        assert!(
            !failed.status.success(),
            "the injected error should fail psql"
        );
        assert!(
            stderr.contains("40001") || stderr.contains("e2e injected"),
            "client did not see the injected error: {stderr}"
        );
    }

    let (status, decisions) = http(
        control_port,
        "GET",
        "/v1/decisions?rule=e2e-fail&limit=1",
        Some(TOKEN),
        None,
    )
    .expect("decisions");
    assert_eq!(status, 200);
    let decisions: serde_json::Value = serde_json::from_str(&decisions).expect("json");
    assert_eq!(decisions[0]["result"], "injected");
    assert_eq!(decisions[0]["rule"], "e2e-fail");
    assert!(
        decisions[0]["synthesized"]
            .as_array()
            .expect("synthesized")
            .iter()
            .any(|value| value == "E"),
        "decision did not synthesize E: {decisions}"
    );

    // Removing the rule restores the original behaviour.
    let (status, body) = http(
        control_port,
        "DELETE",
        "/v1/rules/e2e-fail",
        Some(TOKEN),
        None,
    )
    .expect("delete rule");
    assert_eq!(status, 204, "delete rule: {body}");

    let restored = pg_scalar(frontend_port, "alice", Some("secret"), "select 7")
        .await
        .expect("after delete");
    assert_eq!(restored, 7);

    // Throughput smoke (nightly, optional tool).
    if has("pgbench") {
        let init = Command::new("pgbench")
            .args([
                "-i",
                "-h",
                "127.0.0.1",
                "-p",
                &backend_port(backend).to_string(),
                "-U",
                "postgres",
                "-d",
                "postgres",
            ])
            .stdin(Stdio::null())
            .output()
            .expect("pgbench init");
        assert!(init.status.success(), "pgbench init failed: {init:?}");

        let direct_run = Command::new("pgbench")
            .args([
                "-S",
                "-t",
                "20",
                "-c",
                "1",
                "-h",
                "127.0.0.1",
                "-p",
                &backend_port(backend).to_string(),
                "-U",
                "postgres",
                "-d",
                "postgres",
            ])
            .output()
            .expect("pgbench direct");
        let proxied_run = Command::new("pgbench")
            .args([
                "-S",
                "-t",
                "20",
                "-c",
                "1",
                "-h",
                "127.0.0.1",
                "-p",
                &frontend_port.to_string(),
                "-U",
                "alice",
                "-d",
                "postgres",
            ])
            .env("PGPASSWORD", "secret")
            .env("PGSSLMODE", "disable")
            .output()
            .expect("pgbench proxied");

        let direct_tps = parse_tps(&String::from_utf8_lossy(&direct_run.stdout)).unwrap_or(0.0);
        let proxied_tps = parse_tps(&String::from_utf8_lossy(&proxied_run.stdout)).unwrap_or(0.0);
        eprintln!("pgbench tps direct={direct_tps:.1} proxied={proxied_tps:.1}");

        assert!(
            proxied_run.status.success(),
            "pgbench through proxy failed: {}",
            String::from_utf8_lossy(&proxied_run.stderr)
        );
        if std::env::var("PGFAULT_PERF").ok().as_deref() == Some("1") {
            assert!(
                direct_tps > 0.0 && proxied_tps / direct_tps >= 0.80,
                "throughput ratio {:.2} is below 0.80",
                proxied_tps / direct_tps
            );
        }
    }

    guard.success = true;
}

async fn run_backend(env: &str, fallback: &str) {
    let backend = std::env::var(env).unwrap_or_else(|_| fallback.to_owned());
    eprintln!("e2e backend {env}={backend}");
    scenario(&backend).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn real_postgresql_chaos_scenarios() {
    if !enabled() {
        eprintln!("skipping E2E (set PGFAULT_E2E=1 and start docker/compose.yaml)");
        return;
    }

    run_backend("PGFAULT_E2E_BACKEND", "127.0.0.1:55432").await;
    if std::env::var_os("PGFAULT_E2E_PG18").is_some() {
        run_backend("PGFAULT_E2E_PG18", "127.0.0.1:55433").await;
    }
}
