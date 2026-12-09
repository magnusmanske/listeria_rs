# Listeria on Wikimedia wikis
This is the code base that runs the Listeria bot on Wikimedia wikis.

To enable it on your wikipedia:

- Create a template with the name `Wikidata list` (or a local equivalent) on your wiki, and add it to https://www.wikidata.org/wiki/Q19860885
- Create a template with the name `Wikidata list end` (or a local equivalent) on your wiki, and add it to https://www.wikidata.org/wiki/Q19860887
- Wait a day (max) for the update of wikis and pages.

# SPARQL servers

A list's queries go to the wikibase's default SPARQL endpoint unless the
`Wikidata list` template names another one with `sparql_endpoint=<name>`, where
`<name>` is an entry from the bot's `sparql_endpoints` configuration (never a
URL). The parameter stores the server, so a list moved to QLever/WDQS v2 keeps
using it even after the default moves.

In Wikidata (multi-wiki) mode the bot also migrates lists on the default
endpoint by itself. When its query uses no Blazegraph-only features (or only
those the query rewriters can translate), the bot runs it on the QLever
endpoint named by `qlever_endpoint` (or the first configured endpoint for
Wikidata's main QLever graph), and only if that succeeds adds
`sparql_endpoint=` to the template. A query that had to be rewritten is written
back as well (with `{{!}}` for `|`); one that runs as written, or that uses
templates and goes to an endpoint that rewrites queries on the fly, is left as
it is. Templates in a query are expanded before it is checked. If QLever
rejects the query, the list stays where it was. The decision for every page with a single list whose
query ran is recorded in the `sparql_server` table (`pagestatus_id`, `server`,
`note`), even if a later stage fails, so it shows which pages' SPARQL works on
QLever; `note` explains why a query was not migrated. The table is created at
startup if it does not exist; pages with several lists are skipped.

# Single wiki mode
See [here](README.single_wiki.md)
