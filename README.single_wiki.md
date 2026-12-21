Listeria can work in a single wiki mode, updating a single wiki independent of the Wikidata/Wikimedia ecosystem.
You will need to prepare a basic JSON config file (refered to as `MY_CONFIG_FILE`) as described below.

# Prepare config file
This example uses `myproject.wikibase.cloud` as the wiki to run Listeria on. Adjust the server (and path is required) to match your wiki.
This example uses `Template:Listeria list` and `Template:Listeria list end` as the start and end templates for the list, though you can use any names you like. These templates should be created on your wiki, and used where you want to display the list. See the [template description](https://en.wikipedia.org/wiki/Template:Wikidata_list) for more information about using the template.
Adjust the `sparql_prefix` to match your wiki's setup. It will save you repeating the prefixes in every query.
You will also need a `BOT_EDIT_TOKEN` for Listeria to edit the wiki.
If you specify a `status_server_port`, Listeria will start a status server on that port (at 127.0.0.1), which can be used to monitor the status of Listeria.
## Basic configuration
```json
{
	"apis": {
		"wiki": "https://myproject.wikibase.cloud/w/api.php",
		"commons": "https://commons.wikimedia.org/w/api.php"
	},
	"default_api": "wiki",
	"wiki_page_pattern": "https://myproject.wikibase.cloud/wiki/$1",
	"query_endpoint": "https://myproject.wikibase.cloud/query/sparql",
	"sparql_prefix": "PREFIX m: <https://myproject.wikibase.cloud/entity/>\nPREFIX mt: <https://myproject.wikibase.cloud/prop/direct/>",
	"main_item_prefix": "Item:",
	"template_start": "Listeria list",
	"template_end": "Listeria list end",
	"max_threads": 1,
	"status_server_port": 8080,
	"wiki_login": {
		"token": "BOT_EDIT_TOKEN"
	}
}
```
## Extended parameters
Optionally, you can use some extended parameters to fine-tune Listeria to your wiki setup.
This should not be necessary for an initial test.
`telemetry` pushes Listeria's health and metrics (pages processed, edits, memory, ...) to a [Buggregator service dashboard](https://magnustools.toolforge.org/buggregator/#/dashboard) once a minute. Both fields are optional: `token` falls back to the `DASHBOARD_TOKEN` environment variable, `url` to that dashboard. Without a token, telemetry is off; leave the block out unless you have one.
```json
{
	"quiet": false,
	"profiling": false,
	"delay_after_page_check_sec": 10,
	"default_language": "en",
	"prefer_preferred": true,
	"namespace_blocks": {},
	"location_templates": {
		"default": "{{Coord|$LAT$|$LON$|display=inline}}"
	},
	"max_sparql_simultaneous": 2,
	"max_concurrent_entry_queries": 20,
	"max_local_cached_entities": 3000,
	"api_timeout": 600,
	"ms_delay_after_edit": 100,
	"location_regions": [],
	"default_thumbnail_size": 128,
	"shadow_images_check": [],
	"telemetry": {
		"url": "https://magnustools.toolforge.org/buggregator/ingest.php",
		"token": "DASHBOARD_TOKEN"
	}
}
```
On Linux, Listeria can run inside a [Landlock](https://landlock.io/) sandbox that permits only the files and network ports it needs after start-up. The `sandbox` setting is `off`, `best-effort` (the default: apply what the kernel supports and log the result), or `require` (refuse to start unless the sandbox is fully enforced). `LISTERIA_SANDBOX` overrides it. Set it to `off` (or run with `LISTERIA_SANDBOX=off`) if a needed path or port is missing. Single-wiki mode may learn its SPARQL endpoint from the wiki's siteinfo after the sandbox is up; if that endpoint is on a port other than 80 or 443, add the port to `sandbox.extra_connect_ports`, for example `{"sandbox": {"mode": "best-effort", "extra_connect_ports": [8081]}}`. On other systems, or on Linux without Landlock, `best-effort` runs unsandboxed and `require` refuses to start.

# Run Listeria using plain Rust
## Setup
Install Rust and Cargo, unless you have already done so. Clone the git repo.
```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
```
## Clone the repo
```bash
git clone https://github.com/magnusmanske/listeria_rs.git
cd listeria_rs
```
## Run Listeria
Build and run the application.
```bash
cargo run --release -- --config MY_CONFIG_FILE single-wiki --once
```
The `--once` flag will run Listeria once and then exit. Without this flag, Listeria will run indefinitely.

# Run Listeria using Docker
## Build the Docker Image
```bash
git clone https://github.com/magnusmanske/listeria_rs.git
cd listeria_rs
docker build -t listeria . -f Dockerfile.single_wiki
```

## Run from Docker Image
Start the container in detached mode. If you want to monitor the status of Listeria, set `status_server_port` to 8080 in your configuration file, and add `-p HOST_PORT:8080` (with `HOST_PORT` the port you want to use in your browser) to the parameters below.
```bash
docker run --name listeria -v MY_CONFIG_FILE:/etc/app/config.json:ro -d -i -t listeria /bin/sh
```
Then, run the listeria command:
```bash
docker exec -it listeria /usr/local/bin/listeria single-wiki --once
```
The `--once` flag will run Listeria once and then exit. Without this flag, Listeria will run indefinitely.
