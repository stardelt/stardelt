# stardelt for agents

## What stardelt is

Stardelt is a data platform: catalogs and tables in Iceberg, served by the catalog Lakekeeper.
You query them with SQL through Trino.
Spark runs the heavy compute.
Pipelines are published from Git as bundles.
Dashboards live in Superset.
Nova is the one web app and API in front of all of it.

## How you reach it

Use the `stardelt` command first: it is the thin client for Nova's public API.
Nova also exposes an MCP endpoint; `stardelt mcp config` prints how to register it in your client.
Inside notebooks, use the `stardelt` Python library.

## Sign in once

```bash
stardelt --host https://nova.example.com login   # once; a code to approve in a browser
stardelt whoami                                   # who Nova thinks you are
stardelt doctor                                   # what is wrong, and the fix for each failure
stardelt catalogs list                            # the catalogs you may see
stardelt sql "SHOW SCHEMAS FROM gold"             # one statement, as you
stardelt lineage gold.shop.orders                 # where a table comes from and what reads it
stardelt bundle validate .                        # check a bundle offline
stardelt bundle plan -t dev                       # what a deploy would change; writes nothing
stardelt bundle deploy -t dev                     # deploy one target
stardelt run etl daily --wait                     # start a pipeline run and wait for it
stardelt dashboards export 12 -o dashboards/shop  # a dashboard into a bundle
stardelt logout                                   # forget the sign-in
```

Run `stardelt <command> --help` for each line before you trust it, and change an argument that the help contradicts.

Without a stored sign-in, a script sets `STARDELT_TOKEN` or `STARDELT_TOKEN_FILE`.

## The rules

Act only as the signed-in person; you have their rights and no more.
Read before you write: `stardelt bundle plan` before `stardelt bundle deploy`, and `--dry-run` where a command has it.
Never pass `--overwrite`, never delete, and never deploy to a production target unless the person asked for exactly that.
Show the person the command you ran.

## More

The skills next to this file are `install-stardelt-cli` and `use-stardelt-cli`.
`stardelt skill` prints the SQL and MCP skill (use `--write DIR` to install it).
`stardelt skills install --target claude` (or `opencode`, `agents`) installs this page and the skills; `--agents-md AGENTS.md` also adds this page to a project's AGENTS.md.
See https://stardelt.io/docs/guides/cli.
