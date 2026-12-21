//! Linux-only integration tests for the Landlock sandbox.
//!
//! A restriction is permanent, so every test that needs an unrestricted
//! process (running the binary, or checking denials) spawns a child process:
//! the binary is run directly, and denial cases re-execute this test binary
//! with an environment variable selecting the case.

#![cfg(target_os = "linux")]

use listeria::sandbox::{self, Policy, SandboxStatus};
use serde_json::{Value, json};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::Duration;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const CHILD_CASE_ENV: &str = "LISTERIA_SANDBOX_TEST_CASE";
const CHILD_DIR_ENV: &str = "LISTERIA_SANDBOX_TEST_DIR";
const CHILD_PORT_ENV: &str = "LISTERIA_SANDBOX_TEST_PORT";
const CHILD_CASE: &str = "sandbox_child";

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("listeria_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn run_child(case: &str, dir: &Path, port: u16) -> Output {
    let exe = std::env::current_exe().expect("current test binary");
    Command::new(exe)
        .arg("--exact")
        .arg(CHILD_CASE)
        .arg("--nocapture")
        .env(CHILD_CASE_ENV, case)
        .env(CHILD_DIR_ENV, dir)
        .env(CHILD_PORT_ENV, port.to_string())
        .env_remove("RUST_LOG")
        .output()
        .expect("run child test binary")
}

fn assert_denied<T: std::fmt::Debug>(result: std::io::Result<T>) {
    match result {
        Err(error) => assert_eq!(
            error.kind(),
            std::io::ErrorKind::PermissionDenied,
            "expected permission denied, got {error:?}"
        ),
        Ok(value) => panic!("expected permission denied, got {value:?}"),
    }
}

/// Runs inside a child process; does nothing in the parent, where the
/// environment variable is not set.
#[test]
fn sandbox_child() {
    let Ok(case) = std::env::var(CHILD_CASE_ENV) else {
        return;
    };
    let dir = PathBuf::from(std::env::var_os(CHILD_DIR_ENV).expect("test directory"));
    let allowed = dir.join("allowed.txt");
    let config = dir.join("config.json");
    let policy = Policy {
        read_only: vec![allowed.clone()],
        ..Policy::default()
    };

    let status = sandbox::apply(&policy).expect("apply sandbox");
    assert_ne!(
        status,
        SandboxStatus::NotEnforced,
        "sandbox not enforced: {status}"
    );
    assert!(
        std::fs::read_to_string(&allowed).is_ok(),
        "allowed file is unreadable"
    );

    match case.as_str() {
        "read_etc_passwd" => assert_denied(std::fs::read_to_string("/etc/passwd")),
        "read_config" => assert_denied(std::fs::read_to_string(&config)),
        "write_temp" => assert_denied(std::fs::write(dir.join("new.txt"), "x")),
        "connect_denied" => {
            let port: u16 = std::env::var(CHILD_PORT_ENV)
                .expect("port")
                .parse()
                .expect("numeric port");
            let address = SocketAddr::from(([127, 0, 0, 1], port));
            assert_denied(TcpStream::connect_timeout(&address, Duration::from_secs(5)));
        }
        other => panic!("unknown case {other}"),
    }
}

#[test]
fn test_sandbox_denies_reads_writes_and_connections() {
    let dir = temp_dir("sandbox_deny");
    std::fs::write(dir.join("allowed.txt"), "ok").expect("write allowed file");
    std::fs::write(dir.join("config.json"), "{}").expect("write config file");
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind listener");
    let port = listener.local_addr().expect("listener address").port();

    let mut cases = vec!["read_etc_passwd", "read_config", "write_temp"];
    if sandbox::status().abi() >= 4 {
        cases.push("connect_denied");
    }
    for case in cases {
        let output = run_child(case, &dir, port);
        assert!(
            output.status.success(),
            "case {case} failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    drop(listener);
    let _ = std::fs::remove_dir_all(&dir);
}

fn decode(value: &str) -> String {
    percent_encoding::percent_decode_str(&value.replace('+', " "))
        .decode_utf8_lossy()
        .into_owned()
}

fn param(request: &Request, key: &str) -> Option<String> {
    let query = request.url.query().unwrap_or("");
    let body = String::from_utf8_lossy(&request.body);
    query.split('&').chain(body.split('&')).find_map(|pair| {
        let (name, value) = pair.split_once('=')?;
        (decode(name) == key).then(|| decode(value))
    })
}

/// Answers the few MediaWiki API calls made while loading the config.
struct SiteInfoApi;

impl Respond for SiteInfoApi {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let action = param(request, "action").unwrap_or_default();
        if action == "query" && param(request, "meta").as_deref() == Some("siteinfo") {
            return ResponseTemplate::new(200).set_body_json(json!({
                "query": {
                    "general": {
                        "wikiid": "wikidatawiki",
                        "lang": "en",
                        "sitename": "Test Wiki",
                        "wikibase-conceptbaseuri": "http://www.wikidata.org/entity/"
                    },
                    "namespaces": {
                        "0": {"id": 0, "*": "", "canonical": "", "case": "first-letter", "name": ""},
                        "6": {"id": 6, "*": "File", "canonical": "File", "case": "first-letter", "name": "File"},
                        "14": {"id": 14, "*": "Category", "canonical": "Category", "case": "first-letter", "name": "Category"}
                    },
                    "magicwords": [{"name": "img_center", "aliases": ["center"]}]
                }
            }));
        }
        ResponseTemplate::new(200).set_body_json(json!({"query": {}}))
    }
}

#[tokio::test]
async fn test_binary_page_runs_with_required_sandbox() {
    let server = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(SiteInfoApi)
        .mount(&server)
        .await;

    let dir = temp_dir("sandbox_page");
    let config_path = dir.join("config.json");
    let uri = server.uri();
    let api_url = format!("{uri}/w/api.php");
    let mut config: Value = serde_json::from_str(include_str!("../config.json.template"))
        .expect("config.json.template is valid JSON");
    config["apis"]["wikidata"] = Value::String(api_url.clone());
    config["apis"]["commons"] = Value::String(api_url);
    config["template_start"] = json!("Wikidata list");
    config["template_end"] = json!("Wikidata list end");
    if let Some(object) = config.as_object_mut() {
        object.remove("mysql");
        object.remove("telemetry");
    }
    std::fs::write(
        &config_path,
        serde_json::to_string(&config).expect("serialize test config"),
    )
    .expect("write test config");
    let server_host = uri.strip_prefix("http://").unwrap_or(&uri);

    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_main"))
        .arg("--config")
        .arg(&config_path)
        .arg("page")
        .arg("--server")
        .arg(server_host)
        .arg("--page")
        .arg("Sandbox Test")
        .env("LISTERIA_SANDBOX", "require")
        .output()
        .await
        .expect("run listeria binary");

    let _ = std::fs::remove_dir_all(&dir);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "binary failed:\nstdout:\n{}\nstderr:\n{stderr}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(
        stderr.contains("Sandbox (require): fully enforced"),
        "sandbox was not fully enforced:\n{stderr}"
    );
    assert!(
        !stderr.contains("Permission denied"),
        "sandbox denied something:\n{stderr}"
    );
}
