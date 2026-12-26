"""``stardelt``: a thin command-line client for Nova's public API (shells, CI, agents).

    export STARDELT_NOVA_URL=https://nova.example.com
    stardelt login                                                   # once; asks Nova which identity provider; or: export STARDELT_TOKEN=... (CI)
    stardelt whoami
    stardelt sql "select 1 as x" --format json
    stardelt apply -f pipeline.json            # create or update a pipeline; --dry-run writes nothing
    stardelt apply -f pipelines/               # every .json, .yaml and .yml file of a directory, in name order
    stardelt export NAMESPACE NAME > p.yaml    # a pipeline made in the interface, as a file `apply` accepts
    stardelt bundle deploy DIR -t prod         # check a bundle target with Nova (`bundle plan`), then create or update its pipelines
    stardelt bundle rollback --deployment 12 --yes   # replay exactly what deployment 12 applied

Results go to stdout; messages and errors go to stderr. The exit code is 0 for success,
1 for an error, 2 for wrong usage and 3 when authentication is needed. A token is never
printed.
"""

import argparse
import csv
import io
import json
import os
import sys
from pathlib import Path

import requests

from stardelt import __version__, agent, agent_run, agent_serve, api, apply, bundle, lineage, login, maintenance, mcp, runs, shortcuts, skill, statements, useragent

OK, ERROR, USAGE, AUTH = 0, 1, 2, 3


def _token_reader(path):
    """The bearer, read on every request: the managed pod's projected token rotates in place."""

    def read():
        try:
            return Path(path).read_text(encoding="utf-8").strip()
        except OSError as error:
            raise login.LoginError(
                f"cannot read the token file {path}: {error.strerror or error}"
            ) from None

    return read


class _UsageError(Exception):
    pass


class _Parser(argparse.ArgumentParser):
    def error(self, message):
        raise _UsageError(message)


def _parser():
    parser = _Parser(
        prog="stardelt",
        description="A thin client for Nova's public API.",
        epilog="resources (stardelt RESOURCE VERB [VALUES...], same options as `api`):\n"
        + shortcuts.summary(api.operations()),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--host", help="Nova's base URL (default: $STARDELT_NOVA_URL)")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("whoami", help="who Nova thinks you are (JSON)")
    commands.add_parser("doctor", help="check the host, Nova, the sign-in and who you are; each failure names its fix")
    assistant = commands.add_parser(
        "agent", help="an agent in your terminal: it reads the catalog and data as you, with the platform's model"
    )
    assistant.add_argument(
        "--endpoint", metavar="NAME", help="the ModelEndpoint to use (default: the first reachable one offered to agents)"
    )
    assistant.add_argument("--once", metavar="QUESTION", help="answer one question and exit (0 on an answer, 1 on an error)")
    assistant.add_argument(
        "--max-steps", type=int, default=None, help="model calls per question (default: the harness_config inline budget)"
    )
    agent_commands = assistant.add_subparsers(dest="agent_command")
    run = agent_commands.add_parser(
        "run", help="start a propose-only autonomous Agent job in the background"
    )
    run.add_argument("goal", help="the goal the Agent works toward (1 to 2000 characters)")
    run.add_argument("--wait", action="store_true", help="follow the job's events until it answers or fails")
    served = agent_commands.add_parser(
        "serve", help="serve /v1/ask and /v1/jobs over HTTP for the managed pod (no terminal)"
    )
    served.add_argument("--port", type=int, default=8080, help="the port to listen on (default 8080)")
    served.add_argument(
        "--bind", default="127.0.0.1", help="the address to bind (the pod passes 0.0.0.0; default 127.0.0.1)"
    )
    signin = commands.add_parser("login", help="sign in once with a code approved in a browser (device flow)")
    signin.add_argument(
        "--issuer", help="your identity provider's realm address (default: $STARDELT_ISSUER, else asked from Nova's address)"
    )
    signin.add_argument("--client-id", help=f"the public client to sign in with (default: {login.DEFAULT_CLIENT_ID})")
    signin.add_argument(
        "--federated",
        action="store_true",
        help="sign in with the CI's own token, no browser (a stage's federated client; #57)",
    )
    signin.add_argument(
        "--direct",
        action="store_true",
        help="send the CI token to Nova itself, no provider exchange (a DeployStage verifies it; needs --federated and --host)",
    )
    signin.add_argument(
        "--client-secret-env",
        metavar="NAME",
        help=(
            "sign in as a service principal: --client-id is its client and the environment variable "
            f"NAME holds its secret (for example {login.SECRET_ENV}); the secret is never stored"
        ),
    )
    signin.add_argument(
        "--assertion-env",
        default=login.ASSERTION_ENV,
        help=f"the environment variable that holds the CI token (default: {login.ASSERTION_ENV})",
    )
    commands.add_parser("logout", help="forget the stored sign-in")
    setup = commands.add_parser("setup", help="install local integration files (the VS Code kernel)")
    setup_commands = setup.add_subparsers(dest="setup_command", required=True)
    editor = setup_commands.add_parser("vscode", help="write the stardelt kernelspec for VS Code")
    editor.add_argument(
        "--host",
        default=argparse.SUPPRESS,
        help="Nova's address (default: STARDELT_NOVA_URL or the stored sign-in)",
    )
    editor.add_argument(
        "--spark-host", help="the Spark Connect host (default spark-<your group's cluster>.<Nova's domain>)"
    )
    editor.add_argument(
        "--cluster",
        help="a group SparkCluster this kernel uses; the host becomes spark-<cluster>.<Nova's domain>",
    )
    editor.add_argument(
        "--no-mcp",
        action="store_true",
        default=False,
        help="skip writing VS Code's mcp.json",
    )
    editor.add_argument(
        "--workspace",
        help="write mcp.json inside this workspace's .vscode folder instead of VS Code's user mcp.json",
    )
    editor.add_argument(
        "--mcp-url",
        action="store_true",
        default=False,
        help="configure direct HTTP (<nova>/api/mcp) instead of the default stardelt mcp stdio bridge",
    )
    sql = commands.add_parser("sql", help="run one statement as you")
    sql.add_argument("statement", nargs="?", help="the SQL text; or use -f")
    sql.add_argument("-f", "--file", help="read the SQL text from this file, or from standard input when it is -")
    sql.add_argument("--format", choices=["table", "json", "csv"], default="table")
    sql.add_argument(
        "--max-rows", type=int, default=0, help="print at most N rows (0: all Nova returned)"
    )
    sql.add_argument(
        "--long",
        action="store_true",
        help="run it as a statement: no request stays open, up to 100000 rows, Ctrl-C cancels it in the engine",
    )
    trigger = commands.add_parser("run", help="start a pipeline run now; --wait waits for its end")
    trigger.add_argument("namespace")
    trigger.add_argument("name")
    trigger.add_argument("--wait", action="store_true", help="wait until the run ends; exit 0 only when it succeeded")
    trigger.add_argument("--timeout", type=int, default=0, help="with --wait: give up after N seconds (0: no limit); the run is not stopped")
    trigger.add_argument("--interval", type=int, default=5, help="with --wait: seconds between two looks (default 5)")
    trigger.add_argument(
        "--date", metavar="YYYY-MM-DD", help="run it for this date instead of today; the schedule does not change"
    )
    trigger.add_argument(
        "--param", action="append", default=[], metavar="NAME=VALUE", help="this run's value of the schedule parameter NAME; repeat for more"
    )
    samples = commands.add_parser("samples", help="load one sample table every guide's example can use")
    samples_commands = samples.add_subparsers(dest="samples_command", required=True)
    sample_load = samples_commands.add_parser("load", help="load a sample as you, into <catalog>.samples.<name>")
    sample_load.add_argument("name", choices=["trips"])
    sample_load.add_argument("--catalog", help="the catalog to load into (default: the catalog Nova uses for you)")
    call = commands.add_parser("api", help="call any public operation by its operationId")
    call.add_argument("operation", nargs="?", help="an operationId (see --list)")
    call.add_argument("--list", action="store_true", dest="list_operations", help="list the operations")
    call.add_argument("-p", "--path", action="append", default=[], metavar="NAME=VALUE")
    call.add_argument("-q", "--query", action="append", default=[], metavar="NAME=VALUE")
    call.add_argument("--body", help="the request body, as JSON; @FILE reads it from a file, @- from standard input")
    call.add_argument(
        "--format", choices=["json", "table"], default="json", help="json (default) or a table when the answer is a list"
    )
    deploy = commands.add_parser("apply", help="create or update a pipeline from a JSON or YAML file")
    deploy.add_argument("-f", "--file", required=True, help="a pipeline as JSON or YAML, a directory of such files, or - for stdin")
    deploy.add_argument("--dry-run", action="store_true", help="say what would happen; write nothing")
    export = commands.add_parser("export", help="write a pipeline as a file that `apply` accepts (YAML by default)")
    export.add_argument("namespace")
    export.add_argument("name")
    export.add_argument("--format", choices=["yaml", "json"], default="yaml", help="yaml (default) or json")
    tree = commands.add_parser("lineage", help="where a table comes from and what depends on it (upstream and downstream)")
    tree.add_argument("table", help="the table as catalog.schema.table")
    tree.add_argument("--depth", type=int, default=2, help="how many hops each way (default 2)")
    tree.add_argument("--days", type=int, default=30, help="the time window in days (default 30)")
    which = tree.add_mutually_exclusive_group()
    which.add_argument("--upstream", action="store_const", const="up", dest="direction", help="only the tables it is built from")
    which.add_argument("--downstream", action="store_const", const="down", dest="direction", help="only the tables built from it")
    tree.add_argument("--format", choices=["table", "json"], default="table")
    server = commands.add_parser("mcp", help="a local MCP server over the public API")
    server_commands = server.add_subparsers(dest="mcp_command", required=True)
    serve = server_commands.add_parser("serve", help="serve the read-only tools on stdio, for an MCP client")
    serve.add_argument(
        "--allow", action="append", default=[], metavar="OPERATION_ID", help="also offer this operation (e.g. query_run)"
    )
    serve.add_argument("--no-sql", action="store_true", help="leave out the guarded SQL tools sql_read and sql_explain")
    server_commands.add_parser("config", help="print how to register the server in an MCP client")
    package = commands.add_parser("bundle", help="work with a bundle: a directory in Git that describes what a team publishes")
    package_commands = package.add_subparsers(dest="bundle_command", required=True)
    scaffold = package_commands.add_parser("init", help="write a small bundle that passes validate")
    scaffold.add_argument("directory", nargs="?", default=".", help="where to write it (default: the current directory)")
    scaffold.add_argument("--name", required=True, help="the bundle's name (lower-case letters, digits, dashes)")
    scaffold.add_argument("--group", required=True, help="the group that owns the bundle's pipelines")
    plan = package_commands.add_parser("plan", help="ask Nova what deploying one target would do; writes nothing")
    plan.add_argument("directory", nargs="?", default=".", help="the bundle directory (default: the current one)")
    plan.add_argument("-t", "--target", required=True, help="the target to plan (a name under targets in bundle.yaml)")
    plan.add_argument("--prune", action="store_true", help="also list the pipelines and stream apps of this bundle target that the bundle no longer names")
    plan.add_argument("--accept-drift", action="store_true", help="overwrite a pipeline changed after its last deploy even when the target says drift: block")
    plan.add_argument("--adopt", action="append", default=[], metavar="NAME",
                      help="take over a pipeline made in Nova (repeatable); without it such a pipeline is refused")
    plan.add_argument("--diff", action="store_true", help="also show, on standard error, what each update would change (the deployed value against the bundle's)")
    plan.add_argument("--allow-breaking", action="store_true", help="also run migration statements that are not additive (a changed file is always refused)")
    plan.add_argument(
        "--format", choices=["json", "markdown"], default="json",
        help="json: one object per line (default); markdown: a table for a pull request comment",
    )
    ship = package_commands.add_parser("deploy", help="deploy one target: Nova checks every pipeline first, then they are created or updated")
    ship.add_argument("directory", nargs="?", default=".", help="the bundle directory (default: the current one)")
    ship.add_argument("-t", "--target", required=True, help="the target to deploy (a name under targets in bundle.yaml)")
    ship.add_argument("--dry-run", action="store_true", help="the same as `bundle plan`")
    ship.add_argument("--prune", action="store_true", help="also remove the pipelines and stream apps of this bundle target that the bundle no longer names")
    ship.add_argument("--accept-drift", action="store_true", help="overwrite a pipeline changed after its last deploy even when the target says drift: block")
    ship.add_argument("--adopt", action="append", default=[], metavar="NAME",
                      help="take over a pipeline made in Nova (repeatable); without it such a pipeline is refused")
    ship.add_argument("--diff", action="store_true", help="also show, on standard error, what each update changes (the deployed value against the bundle's)")
    ship.add_argument("--allow-breaking", action="store_true", help="also run migration statements that are not additive (a changed file is always refused)")
    ship.add_argument("--smoke", metavar="NAME", help="after the deploy, run this pipeline of the bundle and fail unless it succeeds")
    ship.add_argument("--smoke-timeout", type=int, default=0, metavar="SECONDS", help="with --smoke: give up waiting after N seconds (0: no limit); the run is not stopped")
    ship.add_argument("--preview", metavar="ID", help="deploy a preview: every name is prefixed with ID and its schedule is removed (a development target only)")
    ship.add_argument("--ttl", type=int, help="with --preview: how many days the copy lives (1 to 30; default 7)")
    approve = package_commands.add_parser(
        "approve", help="approve a migration plan that a production deploy needs a second person for"
    )
    approve.add_argument("plan_id", help="the planId a refused deploy named; the plan's author cannot approve it")
    show = package_commands.add_parser(
        "summary", help="show what a deploy of one target left on the stage: commit, who, when, changed since"
    )
    show.add_argument("directory", nargs="?", default=".", help="the bundle directory (default: the current one)")
    show.add_argument("-t", "--target", required=True, help="the target to show (a name under targets in bundle.yaml)")
    start = package_commands.add_parser(
        "run", help="start the pipelines a deploy of one target left on the stage and wait for each; stops at the first that fails"
    )
    start.add_argument("directory", nargs="?", default=".", help="the bundle directory (default: the current one)")
    start.add_argument("-t", "--target", required=True, help="the target whose pipelines to run (a name under targets in bundle.yaml)")
    start.add_argument("--only", metavar="NAME", help="run only this pipeline (its name in the bundle, without the dev- prefix)")
    start.add_argument("--timeout", type=int, default=0, help="give up waiting for a run after N seconds (0: no limit); the run is not stopped")
    start.add_argument("--interval", type=int, default=5, help="seconds between two looks at a run (default 5)")
    remove = package_commands.add_parser(
        "destroy", help="remove what a deploy of one target put on the stage; lists it first, removes only with --yes"
    )
    remove.add_argument("directory", nargs="?", default=".", help="the bundle directory (default: the current one)")
    remove.add_argument("-t", "--target", required=True, help="the target to empty (a name under targets in bundle.yaml)")
    remove.add_argument("--yes", action="store_true", help="really remove the pipelines (without it: only list them)")
    remove.add_argument("--preview", metavar="ID", help="remove only the pipelines and streams of this preview (a development target only)")
    replay = package_commands.add_parser(
        "rollback", help="replay the documents one recorded deployment applied; lists it first, writes only with --yes"
    )
    replay.add_argument("--deployment", type=int, required=True, help="the deployment id to replay (from `stardelt deployments` or the Deployments page)")
    replay.add_argument("--yes", action="store_true", help="really create and update the pipelines (without it: only check every stored document and list what would change)")
    adopt = package_commands.add_parser(
        "generate", help="write a pipeline that was made in the interface into the bundle: its file and its SQL file"
    )
    adopt.add_argument("namespace")
    adopt.add_argument("name")
    adopt.add_argument("directory", nargs="?", default=".", help="the bundle directory (default: the current one)")
    check = package_commands.add_parser("validate", help="check a bundle offline (no host, no sign-in)")
    check.add_argument("directory", nargs="?", default=".", help="the bundle directory (default: the current one)")
    check.add_argument("-t", "--target", help="check this target only")
    check.add_argument(
        "--format", choices=["text", "json"], default="text",
        help="text: sentences and one line per target (default); json: one object for machines",
    )
    apply_context = package_commands.add_parser(
        "context", help="set the guides and metric definitions the bundle's context block names"
    )
    apply_context.add_argument("directory", nargs="?", default=".", help="the bundle directory (default: the current one)")
    apply_context.add_argument(
        "--check", action="store_true",
        help="answer what would change, write nothing; exits 1 when anything differs",
    )
    apply_evals = package_commands.add_parser(
        "evals", help="create or correct the bundle's `evals:` questions in their catalog"
    )
    apply_evals.add_argument("directory", nargs="?", default=".", help="the bundle directory (default: the current one)")
    apply_evals.add_argument(
        "--check", action="store_true",
        help="answer what would change, write nothing; exits 1 when anything differs",
    )
    import_dashboards = package_commands.add_parser(
        "dashboards", help="import the bundle's `dashboards:` folders for one target"
    )
    import_dashboards.add_argument("directory", nargs="?", default=".", help="the bundle directory (default: the current one)")
    import_dashboards.add_argument("-t", "--target", required=True, help="the target the import is for (a name under targets in bundle.yaml)")
    import_dashboards.add_argument("--overwrite", action="store_true", help="replace a dashboard of the same name")
    history = commands.add_parser("deployments", help="read the deployment record: what each bundle deploy put on a stage")
    history_commands = history.add_subparsers(dest="deployments_command", required=True)
    listed = history_commands.add_parser("list", help="the newest recorded deploys you may see, newest first")
    listed.add_argument("--bundle", help="only this bundle")
    listed.add_argument("--target", help="only this stage (target)")
    listed.add_argument("--format", choices=["table", "json"], default="table")
    shown = history_commands.add_parser("show", help="one recorded deploy: its pipelines and the documents it applied")
    shown.add_argument("id", type=int, help="the deployment id, from `stardelt deployments list`")
    shown.add_argument("--format", choices=["table", "json"], default="table")
    shown.add_argument(
        "--resources", action="store_true",
        help="also print each rendered Pipeline document this deploy applied, one JSON object per line",
    )
    upkeep = commands.add_parser(
        "maintenance", help="run a catalog's table maintenance through Trino (used by the operator's nightly job)"
    )
    upkeep_commands = upkeep.add_subparsers(dest="maintenance_command", required=True)
    maintain = upkeep_commands.add_parser(
        "run", help="optimize small files, expire snapshots and remove orphan files for every table of a catalog"
    )
    maintain.add_argument("--catalog", required=True, help="the catalog to maintain (a Trino catalog name)")
    maintain.add_argument(
        "--policy",
        help="the maintenance policy as JSON (default: $STARDELT_MAINTENANCE_POLICY, else the CRD's defaults)",
    )
    advice = commands.add_parser("skill", help="print the agent skill (SKILL.md); with --write DIR install it")
    advice.add_argument("--write", metavar="DIR", help="write DIR/stardelt/SKILL.md, for example .claude/skills")
    kit = commands.add_parser("skills", help="install the stardelt skills where a coding agent looks for them")
    kit_commands = kit.add_subparsers(dest="skills_command", required=True)
    put = kit_commands.add_parser(
        "install", help="write the skills and stardelt-for-agents.md into .agents/skills, .claude/skills or .opencode/skills"
    )
    put.add_argument(
        "--target", choices=sorted(skill.TARGETS), default="agents", help="the agent's folder (default: agents, .agents/skills)"
    )
    put.add_argument("--dir", metavar="DIR", help="write into DIR instead of the target's folder under the current directory")
    put.add_argument(
        "--agents-md", metavar="FILE", help="also put stardelt-for-agents.md into FILE (an AGENTS.md) between stardelt markers"
    )
    nb = commands.add_parser("notebook", help="work with published notebooks")
    nb_commands = nb.add_subparsers(dest="notebook_command", required=True)
    pub = nb_commands.add_parser("publish", help="publish a notebook as a new version that a schedule can pin")
    pub.add_argument("file", help="the .ipynb file")
    pub.add_argument("--group", help="the owner group (default: your only group)")
    pub.add_argument("--name", help="the name in Nova (default: the file name)")
    pub.add_argument(
        "--viewers",
        metavar="GROUPS",
        help="comma-separated groups that may read the version without being members (at most 8)",
    )
    boards = commands.add_parser("dashboards", help="work with Superset dashboards")
    board_commands = boards.add_subparsers(dest="dashboards_command", required=True)
    out = board_commands.add_parser(
        "export", help="write a dashboard as an unzipped Superset export for a bundle; run it inside the bundle (databases/ is not stored)"
    )
    out.add_argument("dashboard_id", type=int, help="the dashboard's Superset id (the number in its URL)")
    out.add_argument("-o", "--out", required=True, metavar="DIR", help="the bundle folder to write, for example dashboards/shop")
    into = board_commands.add_parser(
        "import", help="import a dashboard folder for a bundle's target (the target's databases are remapped)"
    )
    into.add_argument("folder", metavar="DIR", help="the bundle folder to import, for example dashboards/shop")
    into.add_argument("--bundle", required=True, metavar="NAME", help="the bundle that owns the dashboards")
    into.add_argument("--owner-group", required=True, metavar="GROUP", help="the bundle's owner group")
    into.add_argument("--target", required=True, metavar="STAGE", help="the stage the import is for (dev, prod, …)")
    into.add_argument("--commit", default="", metavar="SHA", help="the commit the bundle was read at, for the provenance stamp")
    into.add_argument("--overwrite", action="store_true", help="replace a dashboard of the same name")
    check_board = board_commands.add_parser(
        "validate", help="check a dashboard file (datasets, charts, layout) offline: no host, no sign-in"
    )
    check_board.add_argument("file", metavar="FILE", help="the dashboard YAML file, for example shop-dashboard.yaml")
    apply_board = board_commands.add_parser(
        "apply", help="create or update a dashboard in Superset from its file, as you (a second apply updates it)"
    )
    apply_board.add_argument("file", metavar="FILE", help="the dashboard YAML file, for example shop-dashboard.yaml")
    apply_board.add_argument(
        "--dry-run", action="store_true", help="print what would be sent to Superset (Nova checks the file); change nothing"
    )
    board_commands.add_parser("list", help="the dashboards Superset shows you, newest change first")
    evals = commands.add_parser("evals", help="the catalog's evals: a question with a known answer, run them or list them")
    evals_commands = evals.add_subparsers(dest="evals_command", required=True)
    evals_list = evals_commands.add_parser("list", help="the stored evals of a catalog")
    evals_list.add_argument("--catalog", required=False, help="catalog to read; omitted, the default one")
    evals_run = evals_commands.add_parser("run", help="ask every eval, run its answer read-only and record pass or fail")
    evals_run.add_argument("--catalog", required=False, help="catalog to run; omitted, the default one")
    evals_run.add_argument("--only", type=int, help="run one eval by id")
    evals_run.add_argument("--endpoint", help="the model endpoint to ask; omitted, Ask's auto choice")
    evals_run.add_argument("--mode", choices=["ask", "agent", "sql"], help="the mode to ask in; omitted, Ask's default")
    query_log = commands.add_parser(
        "query-log", help="read Nova's query log: the administrator's export"
    )
    query_log_commands = query_log.add_subparsers(dest="query_log_command", required=True)
    ql_export = query_log_commands.add_parser(
        "export", help="write every row as JSON lines, oldest first (administrator only)"
    )
    ql_export.add_argument(
        "--out", required=True,
        help="the file to write; --cursor and --append add to it, otherwise it is replaced",
    )
    ql_export.add_argument("--from", dest="from_ms", type=int, default=None,
                           help="only rows created at or after this epoch-millisecond time")
    ql_export.add_argument("--cursor", default=None,
                           help="the nextCursor a previous, interrupted export named")
    ql_export.add_argument("--append", action="store_true",
                           help="add the rows to the file instead of replacing it")
    ql_export.add_argument("--limit", type=int, default=None,
                           help="rows per request, 1 to 1000 (default 500)")
    classify = commands.add_parser("classify", help="suggest a data class for a table's unclassed columns")
    classify_commands = classify.add_subparsers(dest="classify_command", required=True)
    classify_columns = classify_commands.add_parser(
        "columns", help="propose a class from each column's name; writes only with --apply"
    )
    classify_columns.add_argument("table", metavar="CATALOG.SCHEMA.TABLE", help="the table to scan")
    classify_columns.add_argument("--apply", action="store_true", help="write the suggestions through the documentation update")
    classify_columns.add_argument("--owner", metavar="GROUP", help="claim an ownerless table for this group (one of yours)")
    return parser


def _warn_if_modified(result, stderr):
    """One warning for a pipeline that was changed after its last deploy: applying a file overwrites that change."""
    if result.get("modified"):
        stderr.write(f"stardelt: warning: {result['name']} was changed after its last deploy; deploying overwrites that change\n")


def _pairs(items):
    pairs = {}
    for item in items:
        name, found, value = item.partition("=")
        if not found or not name:
            raise ValueError(f"{item!r} is not NAME=VALUE")
        pairs[name] = value
    return pairs


def _rows_of(answer):
    """The list of objects inside an answer: the answer itself, or its one list-of-objects field."""
    if isinstance(answer, dict):
        lists = [v for v in answer.values() if isinstance(v, list) and v and all(isinstance(i, dict) for i in v)]
        answer = lists[0] if len(lists) == 1 else None
    if isinstance(answer, list) and answer and all(isinstance(i, dict) for i in answer):
        return answer
    return None


def _cell(value):
    if value is None:
        return ""
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, default=str)
    text = " ".join(text.split())
    return text if len(text) <= 40 else text[:39] + "…"


def _answer_table(rows, max_columns=8):
    columns = []
    for row in rows:
        for key in row:
            if key not in columns:
                columns.append(key)
    columns = columns[:max_columns]
    return _table(columns, [[_cell(row.get(c)) for c in columns] for row in rows])


def _list_operations():
    ops = api.operations()
    width = max(len(i) for i in ops)
    return "".join(f"{i.ljust(width)}  {o['method']:<6} {o['path']}\n" for i, o in sorted(ops.items()))


def _table(columns, rows):
    cells = [[("" if v is None else str(v)) for v in row] for row in rows]
    widths = [max([len(c)] + [len(r[i]) for r in cells]) for i, c in enumerate(columns)]
    lines = ["  ".join(c.ljust(w) for c, w in zip(columns, widths)).rstrip()]
    lines += ["  ".join(v.ljust(w) for v, w in zip(r, widths)).rstrip() for r in cells]
    return "\n".join(lines) + "\n"


def _render(result, fmt, max_rows):
    columns = [c["name"] for c in result.columns]
    rows = result.rows[:max_rows] if max_rows > 0 else result.rows
    if fmt == "json":
        return json.dumps([dict(zip(columns, r)) for r in rows], default=str, ensure_ascii=False) + "\n"
    if fmt == "csv":
        out = io.StringIO()
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(columns)
        writer.writerows(rows)
        return out.getvalue()
    return _table(columns, rows)


def _validate_json(problems, warnings, resolved):
    """The `bundle validate --format json` answer: one object, nothing on stderr (see cli's validate branch)."""
    return json.dumps({
        "ok": not problems,
        "problems": [{"path": where, "message": message} for where, message in problems],
        "warnings": list(warnings),
        "targets": [
            {"name": name, "mode": mode, "pipelines": list(pipelines)}
            for name, (mode, pipelines) in resolved.items()
        ],
    }, ensure_ascii=False) + "\n"


def _login(args, environ, stderr, session):
    http = session or useragent.session()
    host = (args.host or environ.get("STARDELT_NOVA_URL", "")).strip()
    issuer = (args.issuer or environ.get("STARDELT_ISSUER", "")).strip()
    client_id = args.client_id or environ.get("STARDELT_CLIENT_ID", "")
    if not issuer and not host:
        stderr.write(
            "stardelt: login needs --issuer (or STARDELT_ISSUER), or Nova's address (--host or STARDELT_NOVA_URL) "
            "to ask it for the identity provider\n"
        )
        return USAGE
    reaching = host
    try:
        if args.direct:
            if not args.federated:
                stderr.write("stardelt: login --direct needs --federated (it sends the CI token, it does not sign a person in)\n")
                return USAGE
            if not host:
                stderr.write("stardelt: login --direct needs --host (or STARDELT_NOVA_URL): Nova is where the token is checked\n")
                return USAGE
            assertion = environ.get(args.assertion_env, "")
            if not assertion:
                stderr.write(f"stardelt: login --direct needs the CI token in {args.assertion_env}\n")
                return USAGE
            creds = login.direct_login(assertion)
            creds["host"] = host
            creds["federated"] = {"env": args.assertion_env, "direct": True}
            path = login.save(environ, creds)
            stderr.write(f"stardelt: signed in (CI token, direct); the sign-in is kept in {path}\n")
            return OK
        if args.client_secret_env and args.federated:
            stderr.write("stardelt: login takes --client-secret-env or --federated, not both\n")
            return USAGE
        if not issuer:
            issuer, advertised = login.nova_sign_in(http, host)
            client_id = client_id or ("" if args.federated or args.client_secret_env else (advertised or ""))
        reaching = issuer
        if args.client_secret_env:
            secret = environ.get(args.client_secret_env, "")
            if not secret:
                stderr.write(f"stardelt: login --client-secret-env needs the secret in {args.client_secret_env}\n")
                return USAGE
            if not client_id:
                stderr.write("stardelt: login --client-secret-env needs --client-id (the service principal's client)\n")
                return USAGE
            creds = login.secret_login(http, issuer, client_id, secret)
            creds["service"] = {"env": args.client_secret_env}
        elif args.federated:
            assertion = environ.get(args.assertion_env, "")
            if not assertion:
                stderr.write(
                    f"stardelt: login --federated needs the CI token in {args.assertion_env}\n"
                )
                return USAGE
            if not client_id:
                stderr.write(
                    "stardelt: login --federated needs --client-id (the federated client a stage defines)\n"
                )
                return USAGE
            creds = login.federated_login(http, issuer, client_id, assertion)
            creds["federated"] = {"env": args.assertion_env}
        else:
            say = lambda line: stderr.write(f"stardelt: {line}\n")  # noqa: E731
            creds = login.device_login(http, issuer, client_id or login.DEFAULT_CLIENT_ID, say)
        if host:
            creds["host"] = host
        path = login.save(environ, creds)
    except login.LoginError as err:
        stderr.write(f"stardelt: {err}\n")
        return AUTH
    except requests.RequestException:
        stderr.write(f"stardelt: cannot reach {reaching}\n")
        return ERROR
    stderr.write(
        f"stardelt: signed in{' (federated)' if args.federated else ''}"
        f"{' (service principal)' if args.client_secret_env else ''}; the sign-in is kept in {path}\n"
    )
    return OK


def _hoist_host(arguments):
    """`stardelt <command> … --host URL` means `stardelt --host URL <command> …` (#1613).

    Moves the first `--host URL` / `--host=URL` that comes after the command to the front,
    unless it follows a `--` separator. A `--host` already in front is left alone.

    `setup vscode` is exempt so its own `--host` stays after the command (`stardelt setup vscode
    --host URL`): the subparser's option only sets the value when typed (`default=argparse.SUPPRESS`,
    #1646), so it no longer overwrites a global one."""
    if not arguments or arguments[0].startswith("--host"):
        return arguments
    if arguments[0] == "setup":
        return arguments
    for index, token in enumerate(arguments):
        if token == "--":
            return arguments
        if token.startswith("--host="):
            return [token] + arguments[:index] + arguments[index + 1:]
        if token == "--host" and index + 1 < len(arguments):
            return ["--host", arguments[index + 1]] + arguments[:index] + arguments[index + 2:]
    return arguments


class _NoHost(Exception):
    pass


class _AuthNeeded(Exception):
    pass


def _nova_client(args, environ, session, stderr):
    """The shared Nova client most commands use: `(client, host)`.

    Raises `_NoHost` when no address is configured and `_AuthNeeded` when there is no sign-in to
    send, so each caller prints its own sentence and returns USAGE or AUTH.
    """
    stored = login.load(environ)
    host = (
        getattr(args, "host", None)
        or environ.get("STARDELT_NOVA_URL", "")
        or (stored or {}).get("host")
        or ""
    ).strip()
    if not host:
        raise _NoHost("no host: pass --host or set STARDELT_NOVA_URL")
    http = session or useragent.session()
    token = environ.get("STARDELT_TOKEN", "").strip()
    if not token:
        token_file = environ.get("STARDELT_TOKEN_FILE", "").strip()
        if token_file:
            token = _token_reader(token_file)
    if not token:
        if stored is None:
            raise _AuthNeeded
        token = lambda: login.fresh_token(environ, http)  # noqa: E731

    def _warn_on_server_release(server):
        """One line, once per command, when Nova runs another release (#1773): the install line."""
        version = server.removeprefix("v")
        if not version or version == __version__:
            return
        stderr.write(
            f"stardelt: warning: the server runs {server}, this CLI is {__version__}; "
            'install the client of the same release: pip install "stardelt @ '
            f"https://github.com/stardelt/stardelt/releases/download/v{version}/"
            f'stardelt-{version}-py3-none-any.whl"\n'
        )

    return api.Client(base_url=host, token=token, session=http, on_version=_warn_on_server_release), host


def main(argv=None, environ=None, stdout=None, stderr=None, session=None, stdin=None):
    environ = os.environ if environ is None else environ
    stdout = sys.stdout if stdout is None else stdout
    stderr = sys.stderr if stderr is None else stderr
    stdin = sys.stdin if stdin is None else stdin
    arguments = list(sys.argv[1:] if argv is None else argv)
    if arguments == ["--version"]:
        stdout.write(f"stardelt {__version__}\n")
        return OK
    try:
        args = _parser().parse_args(shortcuts.expand(_hoist_host(arguments), api.operations()))
    except (_UsageError, ValueError) as err:
        stderr.write(f"stardelt: {err}\n")
        return USAGE
    except SystemExit as exit_:  # --help prints itself and exits 0
        return exit_.code if isinstance(exit_.code, int) else OK

    if args.command == "api" and args.list_operations:
        stdout.write(_list_operations())
        return OK
    if args.command == "api" and not args.operation:
        stderr.write("stardelt: api needs an operationId (or --list)\n")
        return USAGE

    if args.command == "mcp" and args.mcp_command == "config":
        stdout.write(mcp.config_text((args.host or environ.get("STARDELT_NOVA_URL", "")).strip()))
        return OK

    if args.command == "bundle" and args.bundle_command == "init":
        try:
            written = bundle.init(args.directory, args.name, args.group)
        except ValueError as err:
            stderr.write(f"stardelt: {err}\n")
            return USAGE
        stderr.write(f"stardelt: wrote {', '.join(written)} in {args.directory}; now: stardelt bundle validate {args.directory}\n")
        return OK

    if args.command == "bundle" and args.bundle_command == "validate":
        problems, warnings, resolved = bundle.validate(args.directory, args.target)
        if args.format == "json":
            stdout.write(_validate_json(problems, warnings, resolved))
            return USAGE if problems else OK
        for warning in warnings:
            stderr.write(f"stardelt: warning: {warning}\n")
        for where, message in problems:
            stderr.write(f"stardelt: {where}: {message}\n")
        if problems:
            return USAGE
        for name, (mode, pipelines) in resolved.items():
            stdout.write(f"{name} ({mode}): {', '.join(pipelines)}\n")
        return OK

    if args.command == "dashboards" and args.dashboards_command == "validate":
        from stardelt import dashboard_spec

        document, problems = dashboard_spec.load(args.file)
        for where, message in problems:
            stderr.write(f"stardelt: {args.file}: {where + ': ' if where else ''}{message}\n")
        if problems:
            return USAGE
        stdout.write(f"ok: {document['title']}: {len(document['datasets'])} datasets, {len(document['charts'])} charts\n")
        return OK

    if args.command == "skill":
        if args.write is None:
            stdout.write(skill.text())
            return OK
        try:
            stderr.write(f"stardelt: wrote {skill.write(args.write)}\n")
        except OSError as err:
            stderr.write(f"stardelt: {err}\n")
            return ERROR
        return OK

    if args.command == "skills" and args.skills_command == "install":
        directory = args.dir or skill.TARGETS[args.target]
        try:
            written = skill.install(directory)
            if args.agents_md:
                written.append(skill.agents_md(args.agents_md))
        except OSError as err:
            stderr.write(f"stardelt: {err}\n")
            return ERROR
        stderr.write(f"stardelt: wrote {len(written)} files: {', '.join(str(p) for p in written)}\n")
        return OK

    if args.command == "maintenance":
        raw = args.policy if args.policy is not None else environ.get("STARDELT_MAINTENANCE_POLICY", "")
        try:
            policy = json.loads(raw) if raw.strip() else {}
        except ValueError as err:
            stderr.write(f"stardelt: the policy is not JSON: {err}\n")
            return USAGE
        if not isinstance(policy, dict):
            stderr.write("stardelt: the policy must be a JSON object\n")
            return USAGE
        return maintenance.run(args.catalog, policy, out=stdout)

    if args.command == "notebook":
        try:
            from stardelt.publish import publish

            publish(
                args.file,
                group=args.group,
                name=args.name,
                viewers=[
                    viewer.strip() for viewer in (args.viewers or "").split(",") if viewer.strip()
                ]
                or None,
            )
        except (OSError, ValueError, RuntimeError) as err:
            stderr.write(f"stardelt: {err}\n")
            return ERROR
        return OK

    if args.command == "login":
        return _login(args, environ, stderr, session)
    if args.command == "logout":
        stderr.write(
            "stardelt: signed out\n"
            if login.forget(environ, session or useragent.session())
            else "stardelt: there was no stored sign-in\n"
        )
        return OK

    if args.command == "setup":
        from stardelt import vscode_setup

        cluster, host = args.cluster, None
        try:
            if cluster is None and args.spark_host is None:
                from stardelt import compute

                nova, host = _nova_client(args, environ, session, stderr)
                cluster = compute.default(nova)["name"]
            path = vscode_setup.install(environ, host=args.host, spark_host=args.spark_host, cluster=cluster)
            mcp_path = None
            if not args.no_mcp:
                mcp_path = vscode_setup.install_mcp(
                    environ, host=args.host, workspace=args.workspace, mcp_url=args.mcp_url
                )
        except _NoHost as err:
            stderr.write(f"stardelt: {err}\n")
            return USAGE
        except _AuthNeeded:
            stderr.write(
                "stardelt: authentication needed: run `stardelt login`, "
                "or pass --cluster <name> or --spark-host <host>\n"
            )
            return AUTH
        except LookupError as err:
            stderr.write(f"stardelt: {err}\n")
            return USAGE
        except requests.RequestException:  # before OSError: every requests error is one
            stderr.write(f"stardelt: cannot reach {host}\n")
            return ERROR
        except (ValueError, OSError) as err:
            stderr.write(f"stardelt: {err}\n")
            return USAGE
        except api.StardeltApiError as err:
            if err.status == 401:
                stderr.write(f"stardelt: authentication needed: {err}\n")
                return AUTH
            stderr.write(f"stardelt: {err}\n")
            return ERROR
        stdout.write(f"{path}\n")
        if mcp_path is not None:
            stdout.write(f"{mcp_path}\n")
        return OK

    if args.command == "doctor":
        from stardelt import doctor

        stored = login.load(environ)
        host = (args.host or environ.get("STARDELT_NOVA_URL", "") or (stored or {}).get("host") or "").strip()
        return doctor.run(host, environ, session or useragent.session(), stdout)

    body = None
    if args.command == "api" and args.body is not None:
        try:
            raw = args.body
            if args.body.startswith("@"):
                raw = stdin.read() if args.body == "@-" else Path(args.body[1:]).read_text(encoding="utf-8")
            body = json.loads(raw)
        except OSError as err:
            stderr.write(f"stardelt: {err}\n")
            return USAGE
        except ValueError as err:
            stderr.write(f"stardelt: the body is not JSON: {err}\n")
            return USAGE

    specs = None
    if args.command == "apply":
        try:
            specs = [apply.load(stdin.read())] if args.file == "-" else apply.load_path(args.file)
        except (OSError, apply.ApplyError) as err:
            stderr.write(f"stardelt: {err}\n")
            return USAGE
        specs = [apply.api_tasks(spec) for spec in specs]

    text = None
    if args.command == "sql":
        if (args.statement is None) == (args.file is None):
            stderr.write("stardelt: give the statement or -f FILE, not both and not neither\n")
            return USAGE
        try:
            text = args.statement
            if args.file is not None:
                text = stdin.read() if args.file == "-" else Path(args.file).read_text(encoding="utf-8")
        except OSError as err:
            stderr.write(f"stardelt: {err}\n")
            return USAGE
        if not text.strip():
            stderr.write("stardelt: the statement is empty\n")
            return USAGE

    preview = getattr(args, "preview", None)
    if preview is not None and not bundle.PREVIEW.match(preview):
        stderr.write("stardelt: the preview id must be lower-case letters, digits and dashes (at most 20)\n")
        return USAGE
    if getattr(args, "ttl", None) is not None and preview is None:
        stderr.write("stardelt: --ttl needs --preview\n")
        return USAGE

    try:
        nova, host = _nova_client(args, environ, session, stderr)
    except _NoHost as err:
        stderr.write(f"stardelt: {err}\n")
        return USAGE
    except _AuthNeeded:
        stderr.write("stardelt: authentication needed: run `stardelt login` or set STARDELT_TOKEN\n")
        return AUTH

    try:
        if args.command == "whoami":
            stdout.write(json.dumps(nova.me(), indent=2, ensure_ascii=False) + "\n")
            return OK
        if args.command == "samples":
            from stardelt import samples

            answer = samples.load(args.name, catalog=args.catalog, client=nova)
            if answer["created"]:
                stdout.write(
                    f"loaded {answer['rows']:,} rows into "
                    f"{answer['catalog']}.{answer['namespace']}.{answer['table']}\n"
                )
            else:
                stdout.write(
                    f"already there: {answer['rows']:,} rows in "
                    f"{answer['catalog']}.{answer['namespace']}.{answer['table']}\n"
                )
            return OK
        if args.command == "evals":
            from stardelt import evals

            if args.evals_command == "list":
                stored = evals.list_evals(nova, args.catalog)
                stdout.write(_table(["id", "question", "expected"], [
                    [ev["id"], ev["question"], json.dumps(ev["expected"], ensure_ascii=False)] for ev in stored
                ]))
                return OK
            results = evals.run(nova, args.catalog, only=args.only, endpoint=args.endpoint, mode=args.mode)
            stdout.write(_table(["Q", "Verdict", "Mode", "Reason"], [
                [ev["question"], "PASS" if row.get("passed") else "FAIL", row.get("mode") or "", row.get("reason") or ""]
                for ev, row in results
            ]))
            return 1 if any(not row.get("passed") for _, row in results) else OK
        if args.command == "query-log":
            from stardelt import query_log

            mode = "a" if args.append or args.cursor else "w"
            try:
                with open(args.out, mode, encoding="utf-8") as fh:
                    answer = query_log.export(
                        nova, fh, from_ms=args.from_ms, cursor=args.cursor, limit=args.limit,
                        out_path=args.out,
                    )
            except query_log.ExportError as err:
                stderr.write(f"stardelt: {err}\n")
                return ERROR
            except OSError as err:
                stderr.write(f"stardelt: cannot write {args.out}: {err}\n")
                return ERROR
            stdout.write(json.dumps(answer, ensure_ascii=False) + "\n")
            return OK
        if args.command == "lineage":
            if args.depth < 1 or args.depth > 5 or args.days < 1 or args.days > 365:
                stderr.write("stardelt: --depth is 1 to 5 and --days is 1 to 365\n")
                return USAGE
            try:
                answer = lineage.graph(nova, args.table, depth=args.depth, days=args.days)
            except lineage.TableRefError as err:
                stderr.write(f"stardelt: {err}\n")
                return USAGE
            if args.format == "json":
                stdout.write(json.dumps(answer, indent=2, ensure_ascii=False) + "\n")
                return OK
            found = lineage.rows(answer, args.direction)
            if not found:
                stderr.write(f"stardelt: no lineage for {args.table} in the last {args.days} days\n")
                return OK
            stdout.write(_table(["level", "dataset", "written by", "last write", "readers"], [
                [row["level"], row["dataset"], row["job"], row["lastWrite"], row["readers"]] for row in found
            ]))
            for line in lineage.jobs(answer):
                stderr.write(f"stardelt: job {line}\n")
            return OK
        if args.command == "dashboards" and args.dashboards_command == "export":
            try:
                from stardelt import dashboards

                name, owner_group = dashboards.bundle_identity(".")
                target, written, removed = dashboards.export(
                    nova, args.dashboard_id, args.out, name, owner_group
                )
            except (ValueError, OSError, RuntimeError) as err:
                stderr.write(f"stardelt: {err}\n")
                return ERROR if not isinstance(err, ValueError) else USAGE
            stderr.write(f"stardelt: {dashboards.summary(target, written, removed)}\n")
            return OK
        if args.command == "dashboards" and args.dashboards_command == "apply":
            from stardelt import dashboard_spec

            document, problems = dashboard_spec.load(args.file)
            for where, message in problems:
                stderr.write(f"stardelt: {args.file}: {where + ': ' if where else ''}{message}\n")
            if problems:
                return USAGE
            if args.dry_run:
                answer = nova.call("superset_dashboard_plan", body=document)
                stdout.write(json.dumps(answer, indent=2, ensure_ascii=False) + "\n")
                return OK
            answer = nova.call("superset_dashboard_apply", body=document)
            stdout.write(dashboard_spec.applied_summary(answer) + "\n")
            return OK
        if args.command == "dashboards" and args.dashboards_command == "list":
            rows = nova.call("superset_dashboards_list") or []
            stdout.write(_table(["id", "title", "slug", "owners", "changed"], [
                [row["id"], row["title"], row.get("slug") or "", ", ".join(row.get("owners") or []), row.get("changedOn") or ""]
                for row in rows
            ]))
            return OK
        if args.command == "dashboards" and args.dashboards_command == "import":
            try:
                from stardelt import dashboards

                answer = dashboards.import_folder(
                    nova, args.folder, bundle=args.bundle, owner_group=args.owner_group,
                    target=args.target, commit=args.commit, overwrite=args.overwrite,
                )
            except (ValueError, OSError, RuntimeError) as err:
                stderr.write(f"stardelt: {err}\n")
                return ERROR if not isinstance(err, ValueError) else USAGE
            stderr.write(f"stardelt: {dashboards.import_summary(args.folder, args.target, answer)}\n")
            return OK
        if args.command == "classify":
            from stardelt import classify as classification

            problems, rows = classification.scan(nova, args.table, apply=args.apply, owner=args.owner)
            for where, message in problems:
                stderr.write(f"stardelt: {where}: {message}\n")
            for row in rows:
                stdout.write(f"{row['column']}  {row['class']}  {row['action']}\n")
            if not rows and not problems:
                stderr.write("stardelt: nothing to propose; every column with a telling name already carries a class\n")
            return ERROR if problems else OK
        if args.command == "apply":
            for spec in specs:
                result = apply.apply(nova, spec, args.dry_run)
                stdout.write(json.dumps(result, ensure_ascii=False) + "\n")
                _warn_if_modified(result, stderr)
            return OK
        if args.command == "bundle" and args.bundle_command == "summary":
            problems, rows = bundle.summary(nova, args.directory, args.target)
            for row in rows:
                stdout.write(json.dumps(row, ensure_ascii=False) + "\n")
            for where, message in problems:
                stderr.write(f"stardelt: {where}: {message}\n")
            if not problems and not rows:
                stderr.write("stardelt: nothing is deployed from this bundle target\n")
            return USAGE if problems else OK
        if args.command == "bundle" and args.bundle_command == "run":
            problems, results = bundle.run(nova, args.directory, args.target, only=args.only, timeout=args.timeout or None, interval=args.interval)
            for result in results:
                stdout.write(json.dumps(result, ensure_ascii=False) + "\n")
            for where, message in problems:
                stderr.write(f"stardelt: {where}: {message}\n")
            ended_badly = [result for result in results if result["state"] != "success"]
            if ended_badly:
                stderr.write(f"stardelt: {ended_badly[0]['name']} ended {ended_badly[0]['state']}\n")
            return USAGE if problems else (ERROR if ended_badly else OK)
        if args.command == "bundle" and args.bundle_command == "destroy":
            problems, results = bundle.destroy(nova, args.directory, args.target, confirm=args.yes, preview=args.preview)
            for result in results:
                stdout.write(json.dumps(result, ensure_ascii=False) + "\n")
            for where, message in problems:
                stderr.write(f"stardelt: {where}: {message}\n")
            if not problems and not args.yes:
                stderr.write("stardelt: nothing was removed; add --yes to remove what is listed\n" if results else "stardelt: nothing to remove\n")
            return USAGE if problems else OK
        if args.command == "bundle" and args.bundle_command == "rollback":
            problems, results = bundle.rollback(nova, args.deployment, dry_run=not args.yes)
            for result in results:
                stdout.write(json.dumps(result, ensure_ascii=False) + "\n")
            for where, message in problems:
                stderr.write(f"stardelt: {where}: {message}\n")
            if not problems and not args.yes:
                stderr.write(f"stardelt: nothing was written; add --yes to replay deployment {args.deployment}\n")
            return USAGE if problems else OK
        if args.command == "bundle" and args.bundle_command == "generate":
            try:
                written = bundle.generate(nova, args.directory, args.namespace, args.name)
            except bundle.GenerateError as err:
                stderr.write(f"stardelt: {err}\n")
                return USAGE
            stderr.write(f"stardelt: wrote {', '.join(written)} in {args.directory}; now: stardelt bundle validate {args.directory}\n")
            return OK
        if args.command == "bundle" and args.bundle_command == "approve":
            try:
                answer = bundle.approve(nova, args.plan_id)
            except api.StardeltApiError as err:
                stderr.write(f"stardelt: {err}\n")
                return USAGE
            stdout.write(json.dumps(answer, ensure_ascii=False) + "\n")
            return OK
        if args.command == "deployments" and args.deployments_command == "list":
            query = {name: value for name, value in (("bundle", args.bundle), ("target", args.target)) if value}
            rows = nova.call("deployments_list", query=query or None) or []
            if args.format == "json":
                for row in rows:
                    stdout.write(json.dumps(row, ensure_ascii=False) + "\n")
                return OK
            stdout.write(_table(
                ["id", "bundle", "target", "commit", "status", "by", "when"],
                [[str(row["id"]), row["bundle"], row["target"], (row.get("revision") or "—")[:7],
                  row["status"], row.get("actorName") or row["actor"], row["createdAt"]] for row in rows],
            ))
            if not rows:
                stderr.write("stardelt: no deployment was recorded for you\n")
            return OK
        if args.command == "deployments" and args.deployments_command == "show":
            row = nova.call("deployments_get", path={"id": args.id})
            if args.format == "json":
                stdout.write(json.dumps(row, ensure_ascii=False) + "\n")
                return OK
            facts = [
                ("id", str(row["id"])), ("bundle", row["bundle"]), ("ownerGroup", row["ownerGroup"]),
                ("target", row["target"]), ("commit", (row.get("revision") or "—")[:7]),
                ("repository", row.get("repository") or ""), ("status", row["status"]),
                ("by", row.get("actorName") or row["actor"]), ("actor", row["actor"]), ("when", row["createdAt"]),
                ("pipelines", str(len(row.get("pipelines") or []))), ("resources", str(len(row.get("resources") or []))),
                ("files", str(len(row.get("files") or []))),
                ("previous", str(row.get("previousDeploymentId") or "—")),
            ]
            for name, value in facts:
                stdout.write(f"{name.ljust(10)}  {value}\n")
            for pipeline in row.get("pipelines") or []:
                stdout.write(f"  {pipeline['action'].ljust(9)} {pipeline['namespace']}/{pipeline['name']}\n")
            for bundle_file in row.get("files") or []:
                stdout.write(f"  file      {bundle_file['path']}  {bundle_file['sha256'][:12]}\n")
            if args.resources:
                for document in row.get("resources") or []:
                    stdout.write(json.dumps(document, ensure_ascii=False) + "\n")
            return OK
        if args.command == "bundle" and args.bundle_command == "context":
            problems, rows = bundle.context(nova, args.directory, check=args.check)
            for where, message in problems:
                stderr.write(f"stardelt: {where}: {message}\n")
            for row in rows:
                subject = row["table"] + (f" {row['metric']}" if row.get("metric") else "")
                stdout.write(f"{subject}  {row['action']}\n")
            if problems or (args.check and any(row["action"].startswith("would-") for row in rows)):
                return ERROR
            return OK
        if args.command == "bundle" and args.bundle_command == "evals":
            problems, rows = bundle.apply_evals(nova, args.directory, check=args.check)
            for where, message in problems:
                stderr.write(f"stardelt: {where}: {message}\n")
            for row in rows:
                stdout.write(f"{row['question']}  {row['action']}\n")
            if problems or (args.check and any(row["action"].startswith("would-") for row in rows)):
                return ERROR
            return OK
        if args.command == "bundle" and args.bundle_command == "dashboards":
            problems, rows = bundle.import_dashboards(
                nova, args.directory, args.target, overwrite=args.overwrite
            )
            for where, message in problems:
                stderr.write(f"stardelt: {where}: {message}\n")
            for row in rows:
                databases = ", ".join(row["databases"]) or "none"
                stdout.write(f"{row['folder']}  {row['action']} {row['dashboards']} file(s); databases: {databases}\n")
            return ERROR if problems else OK
        if args.command == "bundle":  # plan or deploy: they talk to Nova
            problems, results = bundle.deploy(
                nova, args.directory, args.target, dry_run=args.bundle_command == "plan" or args.dry_run, prune=args.prune,
                accept_drift=args.accept_drift, diff=args.diff, allow_breaking=args.allow_breaking,
                smoke=getattr(args, "smoke", None), smoke_timeout=getattr(args, "smoke_timeout", 0) or None,
                preview=getattr(args, "preview", None), ttl=getattr(args, "ttl", None),
                adopt=args.adopt,
            )
            shown = []
            plan_rows = []
            for result in results:
                text = result.pop("diff", None)
                _warn_if_modified(result, stderr)
                if text:
                    shown.append(text)
                plan_rows.append(result)
            for text in shown:
                stderr.write(text + "\n")
            if args.bundle_command == "plan" and args.format == "markdown":
                files, note = bundle.plan_files(nova, args.directory, args.target)
                if note:
                    stderr.write(f"stardelt: note: {note}\n")
                stdout.write(bundle.plan_markdown(args.target, plan_rows, files))
            else:
                for result in plan_rows:
                    stdout.write(json.dumps(result, ensure_ascii=False) + "\n")
            for where, message in problems:
                stderr.write(f"stardelt: {where}: {message}\n")
            return USAGE if problems else OK
        if args.command == "export":
            text, note = apply.export(nova, args.namespace, args.name, args.format)
            stdout.write(text)
            if note:
                stderr.write(f"stardelt: note: {note}\n")
            return OK
        if args.command == "run":
            run, tasks = runs.start(
                nova, args.namespace, args.name, args.wait, args.timeout or None, args.interval,
                run_date=args.date, params=_pairs(args.param),
            )
            if run.get("bundle"):
                revision = run.get("revision") or "no commit"
                stderr.write(f"stardelt: deployed from {run['bundle']} {run.get('target', '')} at {revision}\n")
            stdout.write(json.dumps(dict(run, tasks=tasks) if args.wait else run, indent=2, ensure_ascii=False) + "\n")
            if args.wait and run["state"] != "success":
                failed = [t["taskId"] for t in tasks if t["state"] == "failed"]
                more = f"; failed tasks: {', '.join(failed)}" if failed else ""
                stderr.write(f"stardelt: run {run['runId']} ended {run['state']}{more}\n")
                return ERROR
            return OK
        if args.command == "agent":
            if args.agent_command == "run":
                return agent_run.run(
                    nova, args.goal, endpoint=args.endpoint, wait=args.wait, out=stdout, err=stderr
                )
            pinned = args.endpoint or environ.get("STARDELT_AGENT_ENDPOINT", "").strip()
            try:
                endpoint_rows = nova.call("model_endpoints_list") or []
            except api.StardeltApiError:
                if not pinned:
                    raise  # main prints it and exits, as it does today
                endpoint_rows = []  # a pinned endpoint still runs; its rows stay off
            if args.agent_command == "serve":
                if args.once is not None:
                    stderr.write("stardelt: --once and serve are two modes: pick one\n")
                    return USAGE
                try:
                    endpoint = pinned or agent.pick_endpoint(endpoint_rows)
                except ValueError as err:
                    stderr.write(f"stardelt: {err}\n")
                    return ERROR
                try:
                    return agent_serve.serve(
                        nova,
                        endpoint,
                        bind=args.bind,
                        port=args.port,
                        max_steps=args.max_steps,
                        send_rows=agent.endpoint_send_rows(endpoint_rows, endpoint),
                        log=lambda line: stderr.write(line + "\n"),
                    )
                except OSError as err:
                    stderr.write(f"stardelt: cannot listen on {args.bind}:{args.port}: {err.strerror or err}\n")
                    return ERROR
            try:
                endpoint = agent.pick_endpoint(endpoint_rows, pinned)
            except ValueError as err:
                stderr.write(f"stardelt: {err}\n")
                return ERROR
            config = agent.load_config(nova)
            send_rows = agent.endpoint_send_rows(endpoint_rows, endpoint)
            send_aggregates = agent.endpoint_send_aggregates(endpoint_rows, endpoint)
            max_tools = agent.endpoint_max_tools(endpoint_rows, endpoint)
            tools_server = mcp.Server(nova)
            say = lambda line: stderr.write(line + "\n")  # noqa: E731
            if args.once is not None:
                messages = [{"role": "user", "content": args.once}]
                stdout.write(
                    agent.ask(nova, tools_server, endpoint, messages, max_steps=args.max_steps, max_tools=max_tools, send_rows=send_rows, send_aggregates=send_aggregates, say=say, config=config) + "\n"
                )
                return OK
            messages = []
            while True:
                stdout.write("agent> ")
                stdout.flush()
                line = stdin.readline()
                if not line:
                    return OK
                question = line.strip()
                if not question or question == "exit":
                    return OK
                messages.append({"role": "user", "content": question})
                stdout.write(
                    agent.ask(nova, tools_server, endpoint, messages, max_steps=args.max_steps, max_tools=max_tools, send_rows=send_rows, send_aggregates=send_aggregates, say=say, config=config) + "\n"
                )
        if args.command == "mcp":
            allowed = list(mcp.DEFAULT_TOOLS) + [n for n in args.allow if n not in mcp.DEFAULT_TOOLS]
            log = lambda name, failed: stderr.write(f"stardelt-mcp: {name} {'error' if failed else 'ok'}\n")  # noqa: E731
            mcp.serve(mcp.Server(nova, allowed, log=log, sql=not args.no_sql), stdin, stdout)
            return OK
        if args.command == "api":
            answer = nova.call(
                args.operation,
                path=_pairs(args.path),
                query=_pairs(args.query),
                body=body,
            )
            rows = _rows_of(answer) if args.format == "table" else None
            if rows is not None:
                stdout.write(_answer_table(rows))
            elif answer is not None:
                stdout.write(json.dumps(answer, indent=2, ensure_ascii=False) + "\n")
            return OK
        result = statements.run(nova, text) if args.long else nova.query(text)
        stdout.write(_render(result, args.format, args.max_rows))
        if result.truncated:
            stderr.write(f"stardelt: Nova cut the result at {len(result.rows)} rows\n")
        return OK
    except login.LoginError as err:
        stderr.write(f"stardelt: {err}\n")
        return AUTH
    except (statements.StatementError, runs.RunError) as err:
        stderr.write(f"stardelt: {err}\n")
        return ERROR
    except KeyboardInterrupt:
        stderr.write("stardelt: interrupted\n")
        return ERROR
    except api.StardeltApiError as err:
        if err.status == 401:
            stderr.write(f"stardelt: authentication needed: {err}\n")
            return AUTH
        stderr.write(f"stardelt: {err}\n")
        return ERROR
    except requests.exceptions.JSONDecodeError:
        stderr.write("stardelt: Nova's answer is not JSON\n")
        return ERROR
    except requests.RequestException:
        stderr.write(f"stardelt: cannot reach {host}\n")
        return ERROR
    except ValueError as err:  # an unknown operation, a bad NAME=VALUE or a body that is not JSON
        stderr.write(f"stardelt: {err}\n")
        return USAGE
