//! CLI entry point for the Listeria bot.

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use anyhow::Result;
use clap::{Parser, Subcommand};
use listeria::{
    configuration::Configuration, main_commands::MainCommands, sandbox as policy_sandbox, telemetry,
};
use serde_json::Value;
use std::sync::Arc;
use wikimisc::sandbox::{self, SandboxStatus, SandboxSupport};
use wikimisc::toolforge::Credentials;

#[derive(Parser)]
#[command(author, version, about, long_about = None)]
struct Args {
    #[arg(short, long, default_value = "/etc/app/config.json")]
    config: String,
    #[command(subcommand)]
    cmd: Commands,
}

#[derive(Subcommand, Debug, Clone)]
enum Commands {
    UpdateWikis,
    LoadTestEntities,
    Page {
        #[arg(short, long)]
        server: String,
        #[arg(short, long)]
        page: String,
    },
    Wikidata,
    SingleWiki {
        #[arg(short, long, default_value = "false")]
        once: bool,
    },
    /// The tool's website, for the multi-wiki bot (on `PORT`, default 8000)
    Webserver,
}

impl Commands {
    /// The dashboard component of a long-running mode; `None` for one-off commands.
    const fn service_component(&self) -> Option<&'static str> {
        match self {
            Self::Wikidata => Some("bot"),
            Self::SingleWiki { .. } => Some("single-wiki"),
            Self::Webserver => Some("web"),
            Self::UpdateWikis | Self::LoadTestEntities | Self::Page { .. } => None,
        }
    }

    /// The subcommand as the sandbox sees it.
    const fn sandbox_command(&self) -> policy_sandbox::Command {
        match self {
            Self::UpdateWikis => policy_sandbox::Command::UpdateWikis,
            Self::LoadTestEntities => policy_sandbox::Command::LoadTestEntities,
            Self::Page { .. } => policy_sandbox::Command::Page,
            Self::Wikidata => policy_sandbox::Command::Wikidata,
            Self::SingleWiki { .. } => policy_sandbox::Command::SingleWiki,
            Self::Webserver => policy_sandbox::Command::Webserver,
        }
    }
}

/// Runs the selected command inside the runtime.
async fn run(
    cli: Args,
    json: Value,
    replica_credentials: Option<Credentials>,
    sandbox_support: SandboxSupport,
    sandbox_status: SandboxStatus,
) -> Result<()> {
    let config = Configuration::new_from_json(json)
        .await?
        .with_replica_credentials(replica_credentials);

    let config = match cli.cmd.service_component() {
        Some(component) => {
            // The website shuts down gracefully, and sends the final push itself
            let handle_signals = !matches!(cli.cmd, Commands::Webserver);
            telemetry::install(component, &config, handle_signals);
            config
        }
        // Enable profiling for single-use commands (page, update-wikis, load-test-entities).
        None => config.with_profiling(true),
    };

    telemetry::set_sandbox_abi(sandbox_support.abi());
    telemetry::set_sandbox_status(sandbox_status);

    let mut main = MainCommands {
        config: Arc::new(config),
    };

    let result = match cli.cmd {
        Commands::UpdateWikis => main.update_wikis().await,
        Commands::LoadTestEntities => main.load_test_entities().await,
        Commands::Page { server, page } => main.process_page(&server, &page).await,
        Commands::Wikidata => main.run_wikidata_bot().await,
        Commands::SingleWiki { once } => main.run_single_wiki_bot(once).await,
        Commands::Webserver => main.run_webserver().await,
    };
    telemetry::shutdown(&result).await;
    result
}

fn main() -> Result<()> {
    // `tracing` to stderr, with `log` bridged in; filter from `RUST_LOG`
    // (e.g. `RUST_LOG=listeria=debug`), else `info`.
    wikimisc::logging::init();
    let sandbox_support = sandbox::status();
    let cli = Args::parse();

    let json = Configuration::read_json(&cli.config)?;
    let replica_credentials = Configuration::load_replica_credentials();

    let env = policy_sandbox::Environment::from_process();
    let env_override = std::env::var("LISTERIA_SANDBOX").ok();
    let mode = sandbox::mode_from(
        policy_sandbox::configured_mode(&json),
        env_override.as_deref(),
    );
    let policy = policy_sandbox::policy(&json, cli.cmd.sandbox_command(), &env);
    let sandbox_status = sandbox::enforce(mode, &policy)?;

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let task = runtime.spawn(run(
        cli,
        json,
        replica_credentials,
        sandbox_support,
        sandbox_status,
    ));
    match runtime.block_on(task) {
        Ok(result) => result,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(error.into()),
    }
}

/*
TEST DB CONNECT
ssh magnus@login.toolforge.org -L 3308:tools-db:3306 -N &

To update the test_entities.json file:
cargo test -- --nocapture | grep entity_loaded | cut -f 1 | sort -u > test_data/entities.tab ; \
cargo run --bin main -- load-test-entities > test_data/test_entities.json

REFRESH FROM GIT
cd /data/project/listeria/listeria_rs ; ./build.sh

# RUN BOT ON TOOLFORGE
cd /data/project/listeria/listeria_rs ; ./restart.sh
*/
