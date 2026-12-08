---
name: use-stardelt-cli
description: Pick the right stardelt command for a task, run it safely as the signed-in person, and read its result and errors.
when_to_use: Working with stardelt tables, SQL, pipelines, bundles, notebooks or dashboards from a terminal or a coding agent.
---

# Using the stardelt CLI

## Which tool

Use the `stardelt` command for anything a person does from a terminal or CI. Use Nova's MCP tools (`stardelt mcp config`) when the agent's client speaks MCP. Use the `stardelt` Python library inside a notebook.

## Commands by task

| Task | Command |
|---|---|
| who am I | `stardelt whoami`, `stardelt doctor` |
| find data | `stardelt catalogs list`, `stardelt lineage` |
| query | `stardelt sql` |
| pipelines | `stardelt apply`, `stardelt export`, `stardelt run` |
| bundles | `stardelt bundle init`, `stardelt bundle validate`, `stardelt bundle plan`, `stardelt bundle deploy` |
| notebooks | `stardelt notebook publish`, `stardelt setup vscode` |
| dashboards | `stardelt dashboards export`, `stardelt dashboards import` |
| deploy history | `stardelt deployments list` |
| everything else | `stardelt api --list`, then `stardelt <resource> <verb>` |

The full list is `reference/cli.md` next to this file, generated from the command itself.

## Safe by default

Read before you write. Run `stardelt bundle plan` before `stardelt bundle deploy`, and `stardelt bundle deploy --dry-run` first. Never pass `--overwrite`, never `--prune`, never `bundle destroy`, and never a `delete` verb unless the person asked for exactly that. Never target production unless asked. Say which command you ran.

## Reading results

stdout is the result, stderr the messages. Use `--format json` where a command has it. Exit `0` ok, `1` error, `2` wrong usage, `3` sign-in needed.
