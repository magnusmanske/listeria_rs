# AGENTS.md


## Hard rules

- **Do not add the Claude attribution to commit messages.** No `Co-Authored-By: Claude …` line.
- **Do not push to repository.** You can create commits locally though. Use sensible commit groupings and commit messages.
- Always keep **code readability and long-term maintenance** in mind.
- Adhere to **SOLID and DRY principles**.
- Use **best practices** and **language standards**.
- **Keep the code simple** and elegant.
- **Write tests** where it makes sense.

## Commands

```bash
cargo build --release       # build
cargo test                  # run all tests
cargo test <test_name>      # run a single test
cargo bench                 # benchmarks (Criterion)
cargo fmt                   # format
cargo clippy --all-targets -- -D warnings   # lint
./build.sh                  # trigger Toolforge deployment build
./restart.sh                # restart bot on Toolforge
./webservice.sh             # (re)start the website on Toolforge (`web` in the Procfile)
```

To run a single page locally:
```bash
cargo run -- page --server <wiki_url> --page <page_title> --config /path/to/config.json
```

## What This Is

A Rust bot that processes `Wikidata list` templates on Wikimedia wikis. It reads wiki pages containing SPARQL queries embedded in templates, executes those queries against Wikidata/SPARQL endpoints, resolves entity data, and writes formatted tables back to the page. Deployed at https://listeria.toolforge.org/.

Two operating modes:
- **Multi-wiki (Wikidata)**: reads a queue from MySQL, processes pages across many wikis in a loop; also runs `update_wikis` (new wikis and newly tagged pages into the queue) every hour in the background, first one hour after startup (`run_periodically` in `main_commands.rs`)
- **Single-wiki**: processes one configured wiki, optionally as a one-shot run (`--once`)

## Architecture & Data Flow

```
Config (JSON)
  → Bot (ListeriaBot trait: Wikidata or Single)
    → ListeriaPage  — extracts Wikidata-list templates from raw wiki markup
      → ListeriaList — main pipeline per template:
          1. Parse TemplateParams (columns, sort, filters, sections, refs)
          2. Execute SPARQL via SparqlResults (with semaphore rate-limiting & retry)
          3. Load Wikidata entities via EntityContainerWrapper (RAM + disk hybrid cache)
          4. list_processor.rs — entity linking, image shadow checking, cache population
          5. ResultGenerator → ResultRow → ResultCell → ResultCellPart
          6. Apply sorting, filtering, sections
          7. Renderer (wikitext or tabbed-data JSON)
      → PageOperations — edits the wiki page via OAuth2
```

### Key Modules

| File | Role |
|------|------|
| `src/bin/main.rs` | CLI entry; 6 subcommands (`update-wikis`, `page`, `wikidata`, `single-wiki`, `load-test-entities`, `webserver`) |
| `listeria_list.rs` | State machine that drives the whole per-list pipeline |
| `list_processor.rs` | Entity resolution, file shadow detection, populating result cells from loaded entities |
| `template_params.rs` | Parses template parameters; column specs like `P31`, `P39/Q41582/P580`, section vars |
| `column.rs` + `column_type.rs` | Maps SPARQL output variables to display logic; regex-heavy column spec parsing |
| `result_cell_part.rs` | Renders individual cell components: links, images, coordinates, citations |
| `result_cell.rs` | Composes parts into a cell; handles deduplication and CSS |
| `sparql_results.rs` | SPARQL endpoint selection and execution (via wikimisc's `SparqlClient`) with retries, semaphore concurrency control, and simulated-result support for tests |
| `entity_container_wrapper.rs` | Per-page in-memory entity store (`DashMap`); batch loading with concurrent fetches, retries and a circuit breaker |
| `entity_projection.rs` | What a list reads from its entities (built by `ListeriaList::entity_projection` from the template); the store drops everything else as entities load. Anything that starts reading another part of an entity must be added there, or it silently finds nothing |
| `wiki_apis.rs` | Per-wiki MediaWiki API pooling with strong-count backpressure (see T356160) |
| `replica_db.rs` | Wiki Replica access for the wikis' own MediaWiki tables; routes each query to the replica cluster holding the tables it names |
| `configuration.rs` | JSON config loading; controls endpoints, template names, cache sizes, DB, OAuth2 |
| `sandbox.rs` | Listeria's sandbox policy (config ports and tool paths); generic policy, probe and Landlock enforcement come from `wikimisc::sandbox`; applied in `main.rs` after config and credentials reading; anything opening a new file or port after start-up must be added to `Policy` |
| `render_wikitext.rs` / `render_tabbed_data.rs` | Output formatters; `Renderer` trait makes them pluggable |
| `status_server.rs` | Axum HTTP server for monitoring/uptime on a configurable port (single-wiki mode) |
| `webserver.rs` + `webserver/` | The tool's website (multi-wiki mode), replacing the PHP `public_html`: `index.php` (about page; `?action=update` moves a queued page — one the bot has a list on — to the front of the queue, and rejects page names that are not queued, so arbitrary titles cannot pollute the queue or its logs — every list on the wikis links there), `botstatus.php` (queue by group/wiki/status/page), `api.php` (JSON API and OAuth login of the dynamic lists), `dynamic.html` (embedded from `html/`) |

### Non-Obvious Patterns

- **Column-driven rendering**: output structure is determined entirely by column spec parameters parsed from the template, not by the SPARQL result shape. The SPARQL result variables are mapped onto columns.
- **Simulated SPARQL results**: templates can embed pre-set SPARQL output for testing without hitting a live endpoint.
- **Shadow image detection**: compares the local wiki's file namespace against Commons to detect conflicting uploads before rendering image links.
- **Async entity loading**: entities are fetched in concurrent batches, then cached; subsequent pipeline stages resolve against the cache.
- **Per-wiki API backpressure**: `Arc` strong counts on API handles limit simultaneous open connections per wiki (addresses Toolforge rate limits, T356160).
- **SPARQL variable sections**: section headings can be driven by a SPARQL variable (fix #163); column name matching is case-insensitive (fix #142).
- **SPARQL endpoint selection**: a list's queries go to the endpoint its template names with `sparql_endpoint=<name>`, else the one `default_sparql_endpoints` assigns to its wikibase, else (single-wiki mode, main query only) `query_endpoint`, else the wikibase's siteinfo `wikibase-sparql` (WDQS for Wikidata). Templates can only pick names from the config, never URLs. Engines such as QLever predeclare no prefixes, so an endpoint can carry the WDQS prefixes (`wikidata_prefixes`); Blazegraph-only features (`SERVICE wikibase:label`, `mwapi`, `around`) still fail there, which is why the switch is per list. Retries follow wikimisc's `RetryPolicy` (`SparqlClient::with_retry_policy`): rate limiting (after its `Retry-After`), other 5xx and failed connections are retried; a timeout (WDQS v2: HTTP 504) or 4xx is not. A malformed query (HTTP 400) is neither retried nor counted against the circuit breaker. How many queries run at once on an endpoint adapts (`adaptive_limiter.rs`, AIMD): it starts at `max_sparql_simultaneous`, grows by one per limit's worth of successes while at least half of it is in use, up to the endpoint's `max_concurrent` (default `max_sparql_simultaneous`, so WDQS v1 never exceeds it), and halves (at most every 10 s, never below 1) on rate limiting, 5xx, timeouts, failed connections, proxy error pages and every retried attempt; malformed queries and oversized results count for nothing. Changes are logged and exported as `listeria_sparql_concurrency_limit{endpoint}`. Single-wiki mode goes through the same client, but keeps its own endpoint and raw `sparql_prefix`: no Wikidata presets or prefixes apply there.
- **WDQS v2 migration**: Wikidata is replacing Blazegraph (`query.wikidata.org`, v1) with QLever (`query-next.wikidata.org`, `query-scholarly-next.wikidata.org`, v2); v1 stays until at least February 2027. v2 predeclares the Wikidata prefixes like v1, but drops Blazegraph extensions (label service, mwapi, geo services, named subqueries, hints, `bd:sample`/`bd:slice`). During the pilot v2 admits only allow-listed user agents, hence the per-endpoint `user_agent` in `sparql_endpoints`. Endpoints with `rewrite_blazegraph: true` get queries rewritten by `wikimisc::sparql_rewrite::rewrite_for_qlever` first (`SparqlResults::adapted_to`): named subqueries, `SERVICE wikibase:label` (dropped when no `?var` column/`sort=`/`section=` uses its outputs, otherwise replaced per Wikimedia's guide), codepoint escapes (`\u007C`), date-only or `+`-signed `xsd:dateTime` and day-time `xsd:duration` literals (which QLever silently never matches), `wikibase:isSomeValue`, `wikibase:around` and `(SAMPLE(?x) AS ?x)` aggregates; unsupported queries are sent unchanged. The auto-migration (`qlever_migration.rs`) runs the same rewrite, so a list migrated without rewriting its stored query (one with templates) gets exactly the query that was checked. Until v2 is the default, v2 must stay opt-in (`sparql_endpoint=`); switching over is `default_sparql_endpoints: {"wikidata": "wdqs-v2"}`. `config.toolforge.json` names `wdqs-scholarly` (v1), `wdqs-v2` and `wdqs-v2-scholarly`: scholarly articles exist only in the scholarly graph, on v1 as on v2, and that graph lacks most other items. So queries about the wikibase's own data (region lookup) use `ListeriaList::new_wikibase_sparql_results`, which ignores the list's `sparql_endpoint=`. See https://www.wikidata.org/wiki/Wikidata:SPARQL_query_service/WDQS_backend_update/Migrate
- **Panic isolation**: each page runs in a tokio task of its own (`run_page` in `main_commands.rs`), so a panic fails only that page — marked FAIL with the panic message, reported to the dashboard — and the bot carries on. Hence no `panic = 'abort'` in the release profile. Page work must never run on the main thread: wikimisc's telemetry takes a panic there for the end of the process.
- **Landlock sandbox**: `wikimisc::sandbox` (the `sandbox` feature) provides the generic `Policy`, probe, Landlock ruleset and `enforce`; `src/sandbox.rs` derives this tool's `Policy` from the parsed config JSON, the subcommand and the environment. `src/bin/main.rs` applies it with `wikimisc::sandbox::enforce` after `Configuration::read_json` and loading the Toolforge replica credentials, and before building the Tokio runtime, so the runtime's worker threads inherit the restriction (before Landlock ABI 8 a restriction covers the calling thread and threads created later). The config file and `replica.my.cnf` are read once before the sandbox and never enter the allow-list, so they are unreadable afterwards; the replica credentials are read with `toolforge::Credentials::lookup(Service::Replicas)`, kept in `Configuration` and passed to `Replicas::builder(...).credentials(...)`. The policy starts from `Policy::system()` and adds only this tool's read-only paths (`html/` for `single-wiki`, `test_data/` for `load-test-entities`), no writes or execution, TCP connect to 80, 443, 53, 3306, `mysql.port`, every URL port in the config and `sandbox.extra_connect_ports`, and TCP bind to `PORT` (`webserver`) or `status_server_port`/`status_port` (`single-wiki`); UDP is left unrestricted for DNS, and scopes and newer filesystem rights apply where the kernel ABI provides them. Network rules are per port, never per host, so the filesystem part is the main gain. The switch is `sandbox` (`off`, `best-effort` default, `require` refuses to start unless fully enforced), with `LISTERIA_SANDBOX` overriding it. Anything the process opens after start-up (a file, directory, certificate, device or port) must be added to `sandbox::policy`/`Policy` (or `Policy::system()` in wikimisc) and a unit test, or it fails with `EACCES` only in production. The library never sandboxes itself: only `src/bin/main.rs` calls `wikimisc::sandbox::enforce`, because `webserver::build_router` is also embedded in another server which decides for its own process. Start-up logs `Sandbox (best-effort|require|off): status (Landlock: ABI n)` (or why it is unavailable) and exports `listeria_sandbox_abi` (0 when unavailable) and `listeria_sandbox_enforced` (2 fully, 1 partially, 0 not enforced or off). The Toolforge probe result is not recorded yet: deploy `page` by hand first, then the website, then the bot, all with `best-effort`, and watch the gauges, the `process_*` series and failure counts (steps 13 and 17 of `audits/rust-guidelines-plan.md`).
- **Replica database routing**: a wiki's MediaWiki tables are not all on one replica host — Commons' links tables moved to their own extension database in September 2026. Queries in `replica_db.rs` name the tables they read and get their connection from one toolforge `WikiPool` (`connect_for_tables`, which picks the `ExtensionDb`), so a future split arrives with a toolforge bump. A query spanning two databases is rejected and has to be joined in code. Replica host names and credentials come from toolforge (`TOOL_REPLICA_*` env vars or `replica.my.cnf`), not from the `mysql` config. `main` reads them once before the sandbox with `Credentials::lookup(Service::Replicas)` and passes them to the pool builder via `Configuration`, so `replica.my.cnf` need not stay readable; locally, set `local='true'` in `replica.my.cnf`, configure tunnel ports in its `[tunnels]` section (sections `sN`, always `s7` for `meta_p`, plus e.g. `links.commonswiki`) and run `toolforge-tunnel`. Live DB tests are `#[ignore]`d; run them with `cargo test -- --ignored` (`TOOL_DATA_DIR` can point at the directory holding that `replica.my.cnf`).
- **Website**: `webserver` subcommand, run as the Toolforge web service from the build-service image (`Procfile`'s `web`, which must stay the first entry; listens on `PORT`, default 8000), apart from the bot job. The PHP URLs (`index.php`, `botstatus.php`, `api.php`) are kept because wikis link to them. Login is OAuth 1.0a with the PHP tool's existing consumer (registered callback `https://listeria.toolforge.org/api.php`, hence the callback handling there); only the user name is kept, in a cookie signed with a key derived from the consumer secret. Unlike the PHP, `set_list` takes the owner from that cookie, never from the request. The dynamic lists live in their own database (`webserver.dynamic_lists_schema`) on the `mysql` server; the website's pools are small (`webserver.max_connections`, default 2) because the bot uses most of the account's connections. One process serves every request (unlike the PHP's per-request processes), so per-request memory must stay bounded: list-overview queries (`get_last_lists`, `search`, `get_user_lists`) leave out the `items` column, which can be megabytes per list and once took the service past its 512 MiB limit; a dynamic list's SPARQL result is capped at 10 MiB and two updates run at once; and `WebState` holds the `SiteMatrix` behind an `Arc`, as cloning it deep-copies the whole sitematrix JSON.
- **Database crates**: `mysql_async` and `toolforge` are used through wikimisc's re-exports (`wikimisc::mysql_async`, `wikimisc::toolforge`), not as direct dependencies. The bot's own database (`DatabasePool`) is a `toolforge::pool::CustomPool` built from the `mysql` config's host/port/user/password/schema/max_connections.

## Testing

Tests live inline in each module (`#[test]` and `#[tokio::test]`). Test fixtures are in `test_data/` (`entities.tab`, `test_entities.json`). The `load-test-entities` subcommand pre-populates the entity cache for offline test runs. Use `wiremock` for HTTP mocking in async tests. Linux-only sandbox integration tests live in `tests/sandbox.rs`; they run the built binary or re-execute the test binary in a child for each denial check, because a Landlock restriction is permanent.

## Configuration

Config is a JSON file (default `/etc/app/config.json`). Key fields:
- `wikidata_url`, `commons_url` — API endpoints
- `template_start` / `template_end` — per-wiki template name patterns
- `sparql_max_items`, `local_entity_cache_size` (default 3000)
- `mysql_*` — database connection for the multi-wiki queue
- OAuth2 credentials for editing
- `status_server_port` — single-wiki monitoring HTTP port
- `namespace_blocks` — namespace IDs to skip
- `sparql_endpoints` — named SPARQL endpoints, e.g. `{"qlever": {"url": "https://qlever.dev/api/wikidata", "wikidata_prefixes": true, "prefixes": {…}}}`; an entry may set `user_agent` for requests to its URL, and `max_concurrent`: how many queries may run there at once at most; `default_sparql_endpoints` maps a wikibase key to one of them (e.g. `{"commons": "qlever-commons"}`). Both optional.
- `max_sparql_response_mb` (default 50) — larger SPARQL results are refused unread (`SparqlError::ResponseTooLarge`, not retried): a runaway join once made WDQS stream 670 MB and got the bot OOM-killed
- `max_list_items` (default 20,000) — a list whose query returns more distinct items fails (`ListeriaError::TooManyItems`) before any entity is loaded: a loaded item takes ~10 KiB, and enwiki's list of all ~430,000 items with a DOI (well under `max_sparql_response_mb`) got the bot OOM-killed. The default fits the job's 1 GiB limit (`restart.sh`); it was 50,000 while the job had 5 GiB.
- `max_list_cells` (default 200,000) — a list whose query returns more cells (SPARQL rows × columns) fails (`ListeriaError::TooManyCells`) before any entity is loaded: every row becomes a `ResultRow` with one cell per column, so a wide list costs memory beyond its items. A 48,668-item, 22-column list (1.07M cells) OOM-killed the 1 GiB job.
- `maxlag_retry_attempts` (default 15) — how often the MediaWiki client retries an edit while the wiki reports replication lag (`maxlag`) before giving up; the `mediawiki` crate's default of 5 rides out only ~25 s, which a longer spike outlasts
- `maxlag_retry_delay_sec` (default 300) — a page whose edit failed on `maxlag`, or whose wiki replied with an error page instead of JSON (`NON_JSON_RESPONSE`, typically a burst of 5xx), is re-queued with status `RETRY`, priority 1 and a `timestamp` this far in the future; the dispatcher skips rows whose timestamp is not due yet, so the page is retried ahead of the backlog instead of sinking behind tens of thousands of older pages
- `query_endpoint`, `sparql_prefix` — single-wiki mode's SPARQL endpoint and a raw prefix string prepended to every query
- `webserver` — the website's settings: `dynamic_lists_schema`, `max_connections`, `oauth` (`consumer_key`, `consumer_secret`, from the PHP tool's `oauth.ini`)
- `sandbox` — Landlock sandbox switch: `off`, `best-effort` (default) or `require`; `LISTERIA_SANDBOX` overrides it. As an object, `{"mode": "best-effort", "extra_connect_ports": [8081]}` adds TCP ports to the allow-list for endpoints learned after start-up (single-wiki siteinfo); see `README.single_wiki.md` and `src/sandbox.rs`

The codebase forbids unsafe code (`#![forbid(unsafe_code)]`) and runs extensive Clippy lints. Regex patterns use `LazyLock` for one-time compilation.
