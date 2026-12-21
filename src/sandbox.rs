//! Optional Landlock sandbox for the process.
//!
//! The bot and website parse untrusted wikitext, SPARQL results and entity
//! JSON. After start-up they need only a few read-only files and a handful of
//! network ports, so Landlock can stop a bug or compromised dependency from
//! reading the config file, the replica credentials or the rest of the NFS
//! home, and from starting another program. Secrets already in memory and
//! outbound HTTPS are not covered.
//!
//! [`Policy`] is a plain value built from the parsed JSON, the subcommand and
//! the environment, so it can be unit-tested on any system. On Linux
//! [`apply`] turns it into a Landlock ruleset; on other systems it is a no-op
//! that reports no enforcement.

use anyhow::Result;
use serde_json::Value;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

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
#[derive(Debug, Clone, Default)]
pub struct Environment {
    /// `PORT`, for the website.
    pub port: Option<u16>,
    /// `SSL_CERT_FILE`.
    pub ssl_cert_file: Option<PathBuf>,
    /// `SSL_CERT_DIR`.
    pub ssl_cert_dir: Option<PathBuf>,
    /// `TOOL_DATA_DIR`.
    pub tool_data_dir: Option<PathBuf>,
    /// `HOME`.
    pub home: Option<PathBuf>,
    /// Whether any `TOOL_REPLICA_*` variable is set; when it is, the replica
    /// credentials come from the environment and `replica.my.cnf` is not read.
    pub has_tool_replica_env: bool,
}

impl Environment {
    /// Reads the relevant variables from the current process.
    #[must_use]
    pub fn from_process() -> Self {
        let path = |name: &str| std::env::var_os(name).map(PathBuf::from);
        let has_tool_replica_env =
            std::env::vars_os().any(|(key, _)| key.to_string_lossy().starts_with("TOOL_REPLICA_"));
        Self {
            port: std::env::var("PORT")
                .ok()
                .and_then(|port| port.trim().parse().ok()),
            ssl_cert_file: path("SSL_CERT_FILE"),
            ssl_cert_dir: path("SSL_CERT_DIR"),
            tool_data_dir: path("TOOL_DATA_DIR"),
            home: path("HOME"),
            has_tool_replica_env,
        }
    }
}

/// What the process may access after start-up.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Policy {
    /// Paths the process may read, but not write or execute.
    pub read_only: Vec<PathBuf>,
    /// TCP ports the process may connect to.
    pub connect_tcp: BTreeSet<u16>,
    /// TCP ports the process may listen on.
    pub bind_tcp: BTreeSet<u16>,
    /// UDP ports the process may send to.
    pub send_udp: BTreeSet<u16>,
}

/// How strictly the sandbox is enforced.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SandboxMode {
    /// Do not apply a sandbox.
    Off,
    /// Apply what the kernel supports; log the result.
    #[default]
    BestEffort,
    /// Refuse to start unless the sandbox is fully enforced.
    Require,
}

impl SandboxMode {
    fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "off" => Some(Self::Off),
            "best-effort" | "best_effort" => Some(Self::BestEffort),
            "require" => Some(Self::Require),
            _ => None,
        }
    }
}

impl std::fmt::Display for SandboxMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Off => "off",
            Self::BestEffort => "best-effort",
            Self::Require => "require",
        })
    }
}

/// The configured mode (`sandbox` in the config, or `sandbox.mode`), with
/// `LISTERIA_SANDBOX` overriding it. Defaults to [`SandboxMode::BestEffort`].
#[must_use]
pub fn mode_from(json: &Value, env_override: Option<&str>) -> SandboxMode {
    let configured = env_override.map(str::to_string).or_else(|| {
        let sandbox = &json["sandbox"];
        sandbox
            .as_str()
            .or_else(|| sandbox["mode"].as_str())
            .map(str::to_string)
    });
    match configured {
        None => SandboxMode::BestEffort,
        Some(value) => SandboxMode::parse(&value).unwrap_or_else(|| {
            log::warn!("Unknown sandbox mode '{value}', using best-effort");
            SandboxMode::BestEffort
        }),
    }
}

/// The port of a URL, using the scheme's default when none is written.
fn url_port(url: &str) -> Option<u16> {
    reqwest::Url::parse(url).ok()?.port_or_known_default()
}

fn push_existing(paths: &mut Vec<PathBuf>, path: impl AsRef<Path>) {
    let path = path.as_ref();
    if path.exists() && !paths.iter().any(|p| p == path) {
        paths.push(path.to_path_buf());
    }
}

fn push_url_port(ports: &mut BTreeSet<u16>, url: &Value) {
    if let Some(url) = url.as_str()
        && let Some(port) = url_port(url)
    {
        ports.insert(port);
    }
}

/// Builds the sandbox policy from the parsed config JSON, the subcommand and
/// the environment. Paths that do not exist are skipped.
#[must_use]
pub fn policy(json: &Value, command: Command, env: &Environment) -> Policy {
    let mut read_only = Vec::new();

    // TLS roots, read lazily.
    for path in [
        "/etc/ssl",
        "/usr/share/ca-certificates",
        "/etc/pki",
        "/usr/lib/ssl",
        "/etc/openssl",
        "/etc/certs",
        "/var/ssl",
    ] {
        push_existing(&mut read_only, path);
    }
    if let Some(path) = &env.ssl_cert_file {
        push_existing(&mut read_only, path);
    }
    if let Some(path) = &env.ssl_cert_dir {
        push_existing(&mut read_only, path);
    }

    // DNS and NSS, and the dynamic loader's cache.
    for path in [
        "/etc/resolv.conf",
        "/etc/hosts",
        "/etc/nsswitch.conf",
        "/etc/gai.conf",
        "/etc/ld.so.cache",
        "/lib",
        "/lib64",
        "/usr/lib",
        "/usr/lib64",
        "/dev/urandom",
        "/dev/null",
        "/usr/share/zoneinfo",
    ] {
        push_existing(&mut read_only, path);
    }

    // Process statistics, host name and runtime start.
    for path in [
        "/proc/self",
        "/proc/cpuinfo",
        "/proc/stat",
        "/proc/meminfo",
        "/proc/sys/kernel/hostname",
        "/proc/sys/vm/overcommit_memory",
        "/etc/hostname",
        "/sys/fs/cgroup",
        "/sys/devices/system/cpu",
        "/sys/devices/system/node",
        "/sys/kernel/mm/transparent_hugepage",
    ] {
        push_existing(&mut read_only, path);
    }

    // Replica credentials, unless Toolforge's environment variables provide
    // them.
    if !env.has_tool_replica_env {
        if let Some(dir) = &env.tool_data_dir {
            push_existing(&mut read_only, dir.join("replica.my.cnf"));
        }
        if let Some(home) = &env.home {
            push_existing(&mut read_only, home.join("replica.my.cnf"));
        }
    }

    match command {
        Command::SingleWiki => push_existing(&mut read_only, "html"),
        Command::LoadTestEntities => push_existing(&mut read_only, "test_data"),
        Command::UpdateWikis | Command::Page | Command::Wikidata | Command::Webserver => {}
    }

    let mut connect_tcp: BTreeSet<u16> = [443, 80, 53, 3306].into_iter().collect();
    if let Some(port) = json["mysql"]["port"]
        .as_u64()
        .and_then(|port| u16::try_from(port).ok())
    {
        connect_tcp.insert(port);
    }
    for key in ["wikidata_url", "commons_url", "query_endpoint"] {
        push_url_port(&mut connect_tcp, &json[key]);
    }
    push_url_port(&mut connect_tcp, &json["telemetry"]["url"]);
    if let Some(apis) = json["apis"].as_object() {
        for url in apis.values() {
            push_url_port(&mut connect_tcp, url);
        }
    }
    if let Some(endpoints) = json["sparql_endpoints"].as_object() {
        for endpoint in endpoints.values() {
            push_url_port(&mut connect_tcp, &endpoint["url"]);
        }
    }
    if let Some(extra) = json["sandbox"]["extra_connect_ports"].as_array() {
        for port in extra {
            if let Some(port) = port.as_u64().and_then(|port| u16::try_from(port).ok()) {
                connect_tcp.insert(port);
            }
        }
    }

    let mut bind_tcp = BTreeSet::new();
    match command {
        Command::Webserver => {
            bind_tcp.insert(env.port.unwrap_or(8000));
        }
        Command::SingleWiki => {
            if let Some(port) = json["status_server_port"]
                .as_u64()
                .or_else(|| json["status_port"].as_u64())
                .and_then(|port| u16::try_from(port).ok())
            {
                bind_tcp.insert(port);
            }
        }
        Command::UpdateWikis | Command::LoadTestEntities | Command::Page | Command::Wikidata => {}
    }

    Policy {
        read_only,
        connect_tcp,
        bind_tcp,
        send_udp: [53].into_iter().collect(),
    }
}

/// What Landlock support the running system offers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SandboxSupport {
    Available {
        effective_abi: u8,
        kernel_abi: Option<u8>,
    },
    NotEnabled,
    NotImplemented,
    UnsupportedPlatform,
    Failed,
}

impl SandboxSupport {
    /// The effective Landlock ABI, or 0 when unavailable.
    #[must_use]
    pub const fn abi(self) -> u8 {
        match self {
            Self::Available { effective_abi, .. } => effective_abi,
            Self::NotEnabled | Self::NotImplemented | Self::UnsupportedPlatform | Self::Failed => 0,
        }
    }
}

impl std::fmt::Display for SandboxSupport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Available {
                effective_abi,
                kernel_abi: Some(kernel_abi),
            } if kernel_abi != effective_abi => {
                write!(f, "Landlock: ABI {effective_abi} (kernel ABI {kernel_abi})")
            }
            Self::Available { effective_abi, .. } => write!(f, "Landlock: ABI {effective_abi}"),
            Self::NotEnabled => write!(f, "Landlock: not available (not enabled in the kernel)"),
            Self::NotImplemented => write!(f, "Landlock: not available (not implemented)"),
            Self::UnsupportedPlatform => {
                write!(f, "Landlock: not available (unsupported platform)")
            }
            Self::Failed => write!(f, "Landlock: not available (probe failed)"),
        }
    }
}

/// Whether Landlock can be used on this system, without applying a
/// restriction to the calling thread.
#[cfg(target_os = "linux")]
#[must_use]
pub fn status() -> SandboxSupport {
    use landlock::{
        ABI, Access, AccessFs, PathBeneath, PathFd, Ruleset, RulesetAttr, RulesetCreatedAttr,
    };

    let probe = std::thread::spawn(|| -> Result<landlock::LandlockStatus> {
        let access = AccessFs::from_all(ABI::V1);
        let status = Ruleset::default()
            .handle_access(access)?
            .create()?
            .add_rule(PathBeneath::new(PathFd::new("/")?, access))?
            .restrict_self()?;
        Ok(status.landlock)
    });
    match probe.join() {
        Ok(Ok(landlock::LandlockStatus::Available {
            effective_abi,
            kernel_abi,
        })) => SandboxSupport::Available {
            effective_abi: effective_abi as u8,
            kernel_abi: kernel_abi.and_then(|abi| u8::try_from(abi).ok()),
        },
        Ok(Ok(landlock::LandlockStatus::NotEnabled)) => SandboxSupport::NotEnabled,
        Ok(Ok(landlock::LandlockStatus::NotImplemented)) => SandboxSupport::NotImplemented,
        Ok(Err(_)) | Err(_) => SandboxSupport::Failed,
    }
}

/// Whether Landlock can be used on this system.
#[cfg(not(target_os = "linux"))]
#[must_use]
pub const fn status() -> SandboxSupport {
    SandboxSupport::UnsupportedPlatform
}

/// How fully the requested sandbox was enforced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SandboxStatus {
    FullyEnforced,
    PartiallyEnforced,
    NotEnforced,
}

impl std::fmt::Display for SandboxStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::FullyEnforced => f.write_str("fully enforced"),
            Self::PartiallyEnforced => f.write_str("partially enforced"),
            Self::NotEnforced => f.write_str("not enforced"),
        }
    }
}

/// Applies the policy to the calling thread. Best effort: rights the running
/// kernel does not support are left unrestricted and reported as partial.
#[cfg(target_os = "linux")]
pub fn apply(policy: &Policy) -> Result<SandboxStatus> {
    use landlock::{
        ABI, Access, AccessFs, AccessNet, BitFlags, NetPort, PathBeneath, PathFd, Ruleset,
        RulesetAttr, RulesetCreatedAttr, RulesetStatus, Scope,
    };

    let abi = match status() {
        SandboxSupport::Available { effective_abi, .. } => ABI::from(i32::from(effective_abi)),
        SandboxSupport::NotEnabled
        | SandboxSupport::NotImplemented
        | SandboxSupport::UnsupportedPlatform
        | SandboxSupport::Failed => return Ok(SandboxStatus::NotEnforced),
    };
    if abi == ABI::Unsupported {
        return Ok(SandboxStatus::NotEnforced);
    }

    let mut ruleset = Ruleset::default().handle_access(AccessFs::from_all(abi))?;
    if abi >= ABI::V4 {
        ruleset = ruleset.handle_access(AccessNet::from_all(abi))?;
    }
    if abi >= ABI::V6 {
        ruleset = ruleset.scope(Scope::from_all(ABI::V6))?;
    }
    let mut ruleset = ruleset.create()?;

    for path in &policy.read_only {
        let fd = match PathFd::new(path) {
            Ok(fd) => fd,
            Err(e) => {
                log::warn!("Sandbox: skipping {}: {e}", path.display());
                continue;
            }
        };
        let access: BitFlags<AccessFs> = if path.is_dir() {
            AccessFs::ReadFile | AccessFs::ReadDir
        } else {
            AccessFs::ReadFile.into()
        };
        ruleset = ruleset.add_rule(PathBeneath::new(fd, access))?;
    }

    if abi >= ABI::V4 {
        for port in &policy.connect_tcp {
            ruleset = ruleset.add_rule(NetPort::new(*port, AccessNet::ConnectTcp))?;
        }
        for port in &policy.bind_tcp {
            ruleset = ruleset.add_rule(NetPort::new(*port, AccessNet::BindTcp))?;
        }
    }
    if abi >= ABI::V10 {
        for port in &policy.send_udp {
            ruleset = ruleset.add_rule(NetPort::new(*port, AccessNet::ConnectSendUdp))?;
        }
    }

    let status = ruleset.no_new_privs(true).restrict_self()?;
    Ok(match status.ruleset {
        RulesetStatus::FullyEnforced => SandboxStatus::FullyEnforced,
        RulesetStatus::PartiallyEnforced => SandboxStatus::PartiallyEnforced,
        RulesetStatus::NotEnforced => SandboxStatus::NotEnforced,
    })
}

/// Applies the policy; Landlock is Linux-only.
#[cfg(not(target_os = "linux"))]
pub const fn apply(_policy: &Policy) -> Result<SandboxStatus> {
    Ok(SandboxStatus::NotEnforced)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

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
        assert!(policy.send_udp.contains(&53));
    }

    #[test]
    fn test_policy_binds_only_for_servers() {
        let env = Environment {
            port: Some(9000),
            ..Environment::default()
        };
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
        assert!(single.read_only.contains(&PathBuf::from("html")));
        let test_entities = policy(
            &sample_config(),
            Command::LoadTestEntities,
            &Environment::default(),
        );
        assert!(
            test_entities
                .read_only
                .contains(&PathBuf::from("test_data"))
        );
        let bot = policy(&sample_config(), Command::Wikidata, &Environment::default());
        assert!(!bot.read_only.contains(&PathBuf::from("html")));
        assert!(!bot.read_only.contains(&PathBuf::from("test_data")));
    }

    #[test]
    fn test_policy_never_allows_the_config_file() {
        let policy = policy(&sample_config(), Command::Wikidata, &Environment::default());
        assert!(
            policy
                .read_only
                .iter()
                .all(|path| !path.ends_with("config.json"))
        );
    }

    #[test]
    fn test_policy_replica_credentials_only_without_env() {
        let dir = std::env::temp_dir().join(format!("listeria_sandbox_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let cnf = dir.join("replica.my.cnf");
        std::fs::write(&cnf, "").unwrap();
        let env = Environment {
            home: Some(dir.clone()),
            has_tool_replica_env: false,
            ..Environment::default()
        };
        assert!(
            policy(&sample_config(), Command::Wikidata, &env)
                .read_only
                .contains(&cnf)
        );
        let env_with_vars = Environment {
            has_tool_replica_env: true,
            ..env
        };
        assert!(
            !policy(&sample_config(), Command::Wikidata, &env_with_vars)
                .read_only
                .contains(&cnf)
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn test_mode_switch_and_environment_override() {
        assert_eq!(mode_from(&json!({}), None), SandboxMode::BestEffort);
        assert_eq!(
            mode_from(&json!({"sandbox": "off"}), None),
            SandboxMode::Off
        );
        assert_eq!(
            mode_from(&json!({"sandbox": {"mode": "require"}}), None),
            SandboxMode::Require
        );
        assert_eq!(
            mode_from(&json!({"sandbox": "require"}), Some("off")),
            SandboxMode::Off
        );
        assert_eq!(
            mode_from(&json!({"sandbox": "bogus"}), None),
            SandboxMode::BestEffort
        );
        assert_eq!(
            mode_from(&json!({"sandbox": " BESt_Effort "}), None),
            SandboxMode::BestEffort
        );
        assert_eq!(SandboxMode::Off.to_string(), "off");
        assert_eq!(SandboxMode::BestEffort.to_string(), "best-effort");
        assert_eq!(SandboxMode::Require.to_string(), "require");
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
    fn test_policy_skips_missing_paths() {
        let env = Environment {
            ssl_cert_file: Some(PathBuf::from("/definitely/not/here/ca.pem")),
            ssl_cert_dir: Some(PathBuf::from("/definitely/not/here/certs")),
            ..Environment::default()
        };
        let policy = policy(&sample_config(), Command::Page, &env);
        assert!(
            !policy
                .read_only
                .contains(&PathBuf::from("/definitely/not/here/ca.pem"))
        );
        assert!(
            !policy
                .read_only
                .contains(&PathBuf::from("/definitely/not/here/certs"))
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

    #[test]
    fn test_sandbox_support_values() {
        let available = SandboxSupport::Available {
            effective_abi: 4,
            kernel_abi: None,
        };
        assert_eq!(available.abi(), 4);
        assert_eq!(available.to_string(), "Landlock: ABI 4");
        assert_eq!(
            SandboxSupport::Available {
                effective_abi: 10,
                kernel_abi: Some(11),
            }
            .to_string(),
            "Landlock: ABI 10 (kernel ABI 11)"
        );
        assert_eq!(SandboxSupport::NotEnabled.abi(), 0);
        assert_eq!(
            SandboxSupport::NotImplemented.to_string(),
            "Landlock: not available (not implemented)"
        );
        assert_eq!(
            SandboxSupport::Failed.to_string(),
            "Landlock: not available (probe failed)"
        );
        assert_eq!(SandboxStatus::FullyEnforced.to_string(), "fully enforced");
        assert_eq!(
            SandboxStatus::PartiallyEnforced.to_string(),
            "partially enforced"
        );
        assert_eq!(SandboxStatus::NotEnforced.to_string(), "not enforced");
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn test_status_and_apply_stub_on_other_systems() {
        assert_eq!(status(), SandboxSupport::UnsupportedPlatform);
        assert_eq!(status().abi(), 0);
        assert_eq!(
            status().to_string(),
            "Landlock: not available (unsupported platform)"
        );
        assert_eq!(
            apply(&Policy::default()).expect("stub cannot fail"),
            SandboxStatus::NotEnforced
        );
    }
}
