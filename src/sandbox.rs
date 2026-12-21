//! Listeria's sandbox policy.
//!
//! The generic policy, Landlock ruleset and enforcement live in
//! [`wikimisc::sandbox`]. This module only derives the tool's
//! [`Policy`](wikimisc::sandbox::Policy) from the parsed config JSON, the
//! subcommand and the environment: the system paths, ports and rules a
//! Listeria process needs after start-up. Only `src/bin/main.rs` applies it,
//! before building the Tokio runtime.

use serde_json::Value;
use std::collections::BTreeSet;
use wikimisc::sandbox::Policy;

/// The subcommand being run, for the few rules that depend on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command {
    UpdateWikis,
    LoadTestEntities,
    Page,
    Wikidata,
    SingleWiki,
    Webserver,
}

/// Process environment values that affect the policy.
#[derive(Debug, Clone, Copy, Default)]
pub struct Environment {
    /// `PORT`, for the website.
    pub port: Option<u16>,
}

impl Environment {
    /// Reads the relevant variables from the current process.
    #[must_use]
    pub fn from_process() -> Self {
        Self {
            port: std::env::var("PORT")
                .ok()
                .and_then(|port| port.trim().parse().ok()),
        }
    }
}

/// The configured sandbox mode: `sandbox` in the config is either the mode
/// string or an object with a `mode` field (and, for this tool,
/// `extra_connect_ports`).
#[must_use]
pub fn configured_mode(json: &Value) -> Option<&str> {
    let sandbox = &json["sandbox"];
    sandbox.as_str().or_else(|| sandbox["mode"].as_str())
}

/// The port of a URL, using the scheme's default when none is written.
fn url_port(url: &str) -> Option<u16> {
    reqwest::Url::parse(url).ok()?.port_or_known_default()
}

fn push_url_port(ports: &mut BTreeSet<u16>, url: &Value) {
    if let Some(url) = url.as_str()
        && let Some(port) = url_port(url)
    {
        ports.insert(port);
    }
}

/// Builds the sandbox policy from the parsed config JSON, the subcommand and
/// the environment. System paths come from [`Policy::system`]; paths that do
/// not exist are skipped by it.
#[must_use]
pub fn policy(json: &Value, command: Command, env: &Environment) -> Policy {
    let mut policy = Policy::system();

    match command {
        Command::SingleWiki => {
            policy.add_read_only("html");
        }
        Command::LoadTestEntities => {
            policy.add_read_only("test_data");
        }
        Command::UpdateWikis | Command::Page | Command::Wikidata | Command::Webserver => {}
    }

    policy.connect_tcp.extend([443, 80, 53, 3306]);
    if let Some(port) = json["mysql"]["port"]
        .as_u64()
        .and_then(|port| u16::try_from(port).ok())
    {
        policy.connect_tcp.insert(port);
    }
    for key in ["wikidata_url", "commons_url", "query_endpoint"] {
        push_url_port(&mut policy.connect_tcp, &json[key]);
    }
    push_url_port(&mut policy.connect_tcp, &json["telemetry"]["url"]);
    if let Some(apis) = json["apis"].as_object() {
        for url in apis.values() {
            push_url_port(&mut policy.connect_tcp, url);
        }
    }
    if let Some(endpoints) = json["sparql_endpoints"].as_object() {
        for endpoint in endpoints.values() {
            push_url_port(&mut policy.connect_tcp, &endpoint["url"]);
        }
    }
    if let Some(extra) = json["sandbox"]["extra_connect_ports"].as_array() {
        for port in extra {
            if let Some(port) = port.as_u64().and_then(|port| u16::try_from(port).ok()) {
                policy.connect_tcp.insert(port);
            }
        }
    }

    match command {
        Command::Webserver => {
            policy.bind_tcp.insert(env.port.unwrap_or(8000));
        }
        Command::SingleWiki => {
            if let Some(port) = json["status_server_port"]
                .as_u64()
                .or_else(|| json["status_port"].as_u64())
                .and_then(|port| u16::try_from(port).ok())
            {
                policy.bind_tcp.insert(port);
            }
        }
        Command::UpdateWikis | Command::LoadTestEntities | Command::Page | Command::Wikidata => {}
    }

    policy
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::path::PathBuf;
    use wikimisc::sandbox::SandboxMode;

    fn sample_config() -> Value {
        json!({
            "apis": {
                "wikidata": "https://www.wikidata.org/w/api.php",
                "commons": "https://commons.wikimedia.org:8443/w/api.php"
            },
            "sparql_endpoints": {
                "qlever": {"url": "https://qlever.example:9443/sparql"}
            },
            "query_endpoint": "https://query.example:9999/sparql",
            "telemetry": {"url": "https://dash.example/ingest"},
            "mysql": {"port": 3307},
            "status_server_port": 8081,
            "sandbox": {"extra_connect_ports": [1234]}
        })
    }

    #[test]
    fn test_policy_collects_ports_for_all_commands() {
        let policy = policy(&sample_config(), Command::Wikidata, &Environment::default());
        for port in [443, 80, 53, 3306, 3307, 8443, 9443, 9999, 1234] {
            assert!(policy.connect_tcp.contains(&port), "missing port {port}");
        }
        assert!(policy.bind_tcp.is_empty());
        assert!(policy.read_write.is_empty());
    }

    #[test]
    fn test_policy_binds_only_for_servers() {
        let env = Environment { port: Some(9000) };
        let web = policy(&sample_config(), Command::Webserver, &env);
        assert!(web.bind_tcp.contains(&9000));
        let single = policy(
            &sample_config(),
            Command::SingleWiki,
            &Environment::default(),
        );
        assert!(single.bind_tcp.contains(&8081));
    }

    #[test]
    fn test_policy_reads_assets_only_for_their_command() {
        let single = policy(
            &sample_config(),
            Command::SingleWiki,
            &Environment::default(),
        );
        let html = PathBuf::from("html")
            .canonicalize()
            .expect("html directory");
        assert!(single.read_only.contains(&html));
        let test_entities = policy(
            &sample_config(),
            Command::LoadTestEntities,
            &Environment::default(),
        );
        let test_data = PathBuf::from("test_data")
            .canonicalize()
            .expect("test_data directory");
        assert!(test_entities.read_only.contains(&test_data));
        let bot = policy(&sample_config(), Command::Wikidata, &Environment::default());
        assert!(!bot.read_only.contains(&html));
        assert!(!bot.read_only.contains(&test_data));
    }

    #[test]
    fn test_policy_never_allows_config_or_replica_credentials() {
        let policy = policy(&sample_config(), Command::Wikidata, &Environment::default());
        assert!(
            policy
                .read_only
                .iter()
                .all(|path| !path.ends_with("config.json"))
        );
        assert!(
            policy
                .read_only
                .iter()
                .all(|path| !path.ends_with("replica.my.cnf"))
        );
    }

    #[test]
    fn test_mode_switch_and_environment_override() {
        assert_eq!(configured_mode(&json!({})), None);
        assert_eq!(configured_mode(&json!({"sandbox": "off"})), Some("off"));
        assert_eq!(
            configured_mode(&json!({"sandbox": {"mode": "require"}})),
            Some("require")
        );
        assert_eq!(
            wikimisc::sandbox::mode_from(configured_mode(&json!({})), None),
            SandboxMode::BestEffort
        );
        assert_eq!(
            wikimisc::sandbox::mode_from(
                configured_mode(&json!({"sandbox": {"mode": "require"}})),
                None
            ),
            SandboxMode::Require
        );
        assert_eq!(
            wikimisc::sandbox::mode_from(
                configured_mode(&json!({"sandbox": "require"})),
                Some("off")
            ),
            SandboxMode::Off
        );
    }

    #[test]
    fn test_policy_status_port_alias_and_extra_ports() {
        let json = json!({
            "status_port": 8082,
            "sandbox": {"extra_connect_ports": [1234, "bad", 70000, -1]}
        });
        let policy = policy(&json, Command::SingleWiki, &Environment::default());
        assert!(policy.bind_tcp.contains(&8082));
        assert_eq!(
            policy.connect_tcp,
            [53, 80, 443, 1234, 3306].into_iter().collect()
        );
    }

    #[test]
    fn test_policy_from_template_config() {
        let json: Value = serde_json::from_str(include_str!("../config.json.template"))
            .expect("config.json.template is valid JSON");
        let policy = policy(&json, Command::Wikidata, &Environment::default());
        for port in [443, 80, 53, 3306] {
            assert!(policy.connect_tcp.contains(&port), "missing port {port}");
        }
        assert!(policy.bind_tcp.is_empty());
        assert!(
            policy
                .read_only
                .iter()
                .all(|path| !path.ends_with("config.json"))
        );
    }
}
