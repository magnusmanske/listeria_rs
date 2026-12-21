//! CLI entry point for the Listeria bot.

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use anyhow::Result;
use clap::{Parser, Subcommand};
use listeria::{
    configuration::Configuration,
    main_commands::MainCommands,
    sandbox::{self, SandboxSupport},
    telemetry,
};
use serde_json::Value;
use std::sync::Arc;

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
}

/// Runs the selected command inside the runtime.
async fn run(cli: Args, json: Value, sandbox_support: SandboxSupport) -> Result<()> {
    let config = Configuration::new_from_json(json).await?;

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
    log::info!("{sandbox_support}");
    let cli = Args::parse();

    let json = Configuration::read_json(&cli.config)?;

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let task = runtime.spawn(run(cli, json, sandbox_support));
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
