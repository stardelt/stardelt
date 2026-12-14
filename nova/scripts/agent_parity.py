#!/usr/bin/env python3
"""The agent parity matrix (stardelt/stardelt#3100 slice 1; Python 3 standard library only).

For every operation of `openapi/nova.json` it says whether the UI calls it (`frontend/src/api.ts`),
which of Nova's MCP tools covers it (`openapi/agent-tools.json`, kept by hand), its agent class
and whether agents may reach it (`openapi/agent-classes.json`), and whether the CLI reaches it
(`stardelt api <operationId>`, from `python/stardelt/operations.json`). It writes
`docs/agent-parity.md`.

An operation is a *gap* when the UI calls it, it is exposed to agents, no MCP tool covers it and
`openapi/agent-exclusions.json` does not list it with a reason, a ticket and an expiry date.

Usage (from nova/):
  python3 scripts/agent_parity.py            write docs/agent-parity.md
  python3 scripts/agent_parity.py --check    exit 1 on a gap, a stale or expired exclusion, a tool
                                             map that disagrees with mcp.rs, or a stale document
"""

from __future__ import annotations

import argparse
import datetime
import json
import re
import sys
from pathlib import Path

METHODS = ("get", "post", "put", "patch", "delete")
# The api.ts helpers and the HTTP method each one sends. `jsend` and `send` take the method as
# an argument: the first quoted method in the member's text decides, else GET.
HELPERS = {
    "jget": "GET",
    "jpost": "POST",
    "jpostNoContent": "POST",
    "jsendNoContent": "POST",
    "streamAnswer": "POST",
    "jput": "PUT",
    "putBytes": "PUT",
    "jpatch": "PATCH",
    "jdel": "DELETE",
    "jdelete": "DELETE",
}
LITERAL = re.compile(r"[`'](/api/[^`'?]*)")


def template(path: str) -> str:
    """`/api/x/{name}` and `/api/x/${seg(name)}` both become `/api/x/{}`."""
    return re.sub(r"\$?\{[^}]*\}", "{}", path)


def operations(doc: dict) -> dict[str, tuple[str, str]]:
    ops = {}
    for path, item in doc["paths"].items():
        for method, op in item.items():
            if method in METHODS:
                ops[op["operationId"]] = (method.upper(), path)
    return ops


def plan_operations(source: str, name: str) -> list[str]:
    block = re.search(
        rf"{re.escape(name)}: &\[\(&str, &str\)\] = &\[(.*?)\];",
        source,
        re.S,
    )
    return re.findall(r'^    \("([a-z_]+)", "[a-z]+"\),$', block.group(1), re.M) if block else []


def ui_calls(api_ts: str) -> tuple[dict[str, tuple[str, str]], list[str]]:
    """Each member of `export const api = {` → (method, path template); and the members with no
    `/api/` literal in their own text or in a top-level `function` they call."""
    block = api_ts[api_ts.find("export const api = {"):]
    calls, unknown = {}, []
    for m in re.finditer(r"^  (\w+):", block, re.M):
        nxt = re.search(r"^  \w+:", block[m.end():], re.M)
        chunk = block[m.end(): m.end() + (nxt.start() if nxt else 400)]
        lit = LITERAL.search(chunk)
        if not lit:
            for fn in re.findall(r"\b(\w+)\(", chunk):
                body = re.search(r"\nfunction " + fn + r"\b[^\n]*\n(.*?)\n\}", api_ts, re.S)
                if body and LITERAL.search(body.group(1)):
                    chunk += body.group(1)
                    lit = LITERAL.search(body.group(1))
                    break
        if not lit:
            unknown.append(m.group(1))
            continue
        path = lit.group(1)
        # A query string built in a variable is appended as ${q}; it names no route segment.
        for name in re.findall(r"\bconst (\w+)\s*=\s*[^\n]*?(?:URLSearchParams|`\?)", chunk):
            path = path.replace("${" + name + "}", "")
        path = re.sub(r"\$\{[^}]*$", "", path)  # `${query ? … : ''}` cut at its `?`
        helper = re.search(r"\b(" + "|".join(sorted(HELPERS, key=len, reverse=True)) + r"|jsend|send)\s*[<(]", chunk)
        method = "GET"
        if helper and helper.group(1) in HELPERS:
            method = HELPERS[helper.group(1)]
        elif helper:
            quoted = re.search(r"'(GET|POST|PUT|PATCH|DELETE)'", chunk)
            method = quoted.group(1) if quoted else "GET"
        calls[m.group(1)] = (method, template(path))
    return calls, unknown


def matrix(nova: Path, python_ops: Path, today: datetime.date):
    """The rows of the document and the problems `--check` fails on."""
    ops = operations(json.loads((nova / "openapi/nova.json").read_text(encoding="utf-8")))
    classes = json.loads((nova / "openapi/agent-classes.json").read_text(encoding="utf-8"))["operations"]
    tool_map = json.loads((nova / "openapi/agent-tools.json").read_text(encoding="utf-8"))["tools"]
    exclusions = json.loads((nova / "openapi/agent-exclusions.json").read_text(encoding="utf-8"))["exclusions"]
    cli = set(json.loads(python_ops.read_text(encoding="utf-8"))["operations"])
    mcp_rs = (nova / "backend/src/mcp.rs").read_text(encoding="utf-8")
    # The tool names in `tools()`: the `"name"` lines at 12 spaces (python/tests/test_skill.py reads them so).
    mcp_tools = re.findall(r'^ {12}"name": "([a-z_]+)"', mcp_rs, re.M)
    calls, unknown = ui_calls((nova / "frontend/src/api.ts").read_text(encoding="utf-8"))
    # The API operations an Agent-mode plan step may name (`PLAN_OPERATIONS` and
    # `PLAN_BODY_OPERATIONS` in agent_actions.rs, #3100 slice 5): covered by the plan tool
    # `propose_actions`, which is no MCP tool.
    actions = nova / "backend/src/agent_actions.rs"
    actions_rs = actions.read_text(encoding="utf-8") if actions.exists() else ""
    plan_ops = list(
        dict.fromkeys(
            plan_operations(actions_rs, "PLAN_OPERATIONS")
            + plan_operations(actions_rs, "PLAN_BODY_OPERATIONS")
        )
    )

    problems = []
    for tool in sorted(set(mcp_tools) - set(tool_map)):
        problems.append(f"MCP tool {tool} is not in openapi/agent-tools.json")
    for tool in sorted(set(tool_map) - set(mcp_tools)):
        problems.append(f"openapi/agent-tools.json names {tool}, which mcp.rs does not offer")
    by_tool: dict[str, list[str]] = {}
    for tool, ids in sorted(tool_map.items()):
        for oid in ids:
            if oid not in ops:
                problems.append(f"openapi/agent-tools.json maps {tool} to {oid}, which is not an operation")
            by_tool.setdefault(oid, []).append(tool)
    for oid in plan_ops:
        if oid not in ops:
            problems.append(f"agent_actions.rs PLAN_OPERATIONS names {oid}, which is not an operation")
        by_tool.setdefault(oid, []).append("propose_actions")
    by_key = {(method, template(path)): oid for oid, (method, path) in ops.items()}
    ui: dict[str, list[str]] = {}
    unmatched = []
    for member, key in sorted(calls.items()):
        oid = by_key.get(key)
        if oid:
            ui.setdefault(oid, []).append(member)
        else:
            unmatched.append(f"{member} ({key[0]} {key[1]})")

    rows = []
    for oid, (method, path) in sorted(ops.items()):
        entry = classes.get(oid, {})
        exposed = entry.get("exposed") is True
        exclusion = exclusions.get(oid)
        note = ""
        if oid in by_tool:
            status = "tool"
        elif not exposed:
            status = "not exposed"
        elif exclusion:
            status = "excluded"
            note = f"{exclusion['reason']} ({exclusion['ticket']}, until {exclusion['expires']})"
        elif oid in ui:
            status = "gap"
            problems.append(f"gap: the UI calls {oid} ({', '.join(ui[oid])}); add an MCP tool or an exclusion")
        else:
            status = "cli"
        rows.append((oid, method, path, entry.get("class", "?"), exposed, ui.get(oid, []),
                     by_tool.get(oid, []), oid in cli, status, note))
    for oid, exclusion in sorted(exclusions.items()):
        if oid not in ops:
            problems.append(f"exclusion for {oid}, which is not an operation: remove it")
        elif oid in by_tool:
            problems.append(f"exclusion for {oid}, which {', '.join(by_tool[oid])} now covers: remove it")
        for field in ("reason", "ticket", "expires"):
            if not exclusion.get(field):
                problems.append(f"exclusion for {oid} has no {field}")
        if exclusion.get("expires") and datetime.date.fromisoformat(exclusion["expires"]) < today:
            problems.append(f"exclusion for {oid} expired on {exclusion['expires']} ({exclusion.get('ticket')})")
    return rows, unmatched, unknown, problems


def document(rows, unmatched, unknown) -> str:
    counts: dict[str, int] = {}
    for row in rows:
        counts[row[8]] = counts.get(row[8], 0) + 1
    out = [
        "# Agent parity",
        "",
        "<!-- Generated by nova/scripts/agent_parity.py (stardelt/stardelt#3100); do not edit by hand. -->",
        "",
        "Every operation of `nova/openapi/nova.json`: whether the UI calls it, which MCP tool covers it, "
        "its agent class, and whether the CLI reaches it as `stardelt api <operationId>`. "
        "A **gap** is an operation the UI calls, exposed to agents, with no MCP tool and no exclusion "
        "in `nova/openapi/agent-exclusions.json`; CI fails on one.",
        "",
        "| Status | Operations |",
        "|---|---|",
    ]
    out += [f"| {status} | {counts[status]} |" for status in sorted(counts)]
    out += ["", "| Operation | Method and path | Class | Exposed | UI (`api.ts`) | MCP tool | CLI | Status | Note |",
            "|---|---|---|---|---|---|---|---|---|"]
    for oid, method, path, klass, exposed, ui, tools, cli, status, note in rows:
        out.append(
            f"| `{oid}` | `{method} {path}` | {klass} | {'yes' if exposed else 'no'} | "
            f"{', '.join(ui) or '—'} | {', '.join(tools) or '—'} | {'yes' if cli else 'no'} | {status} | {note or '—'} |"
        )
    out += ["", "## UI calls with no operation in the contract", ""]
    out += [f"- {line}" for line in unmatched] or ["None."]
    out += ["", "## `api` members the scan could not read", ""]
    out += [f"- `{name}`" for name in unknown] or ["None."]
    return "\n".join(out) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--nova", default=str(Path(__file__).resolve().parent.parent), help="the nova/ folder")
    parser.add_argument("--python-ops", default=None, help="python/stardelt/operations.json (default: next to nova/)")
    parser.add_argument("--check", action="store_true", help="fail on a problem or a stale document")
    args = parser.parse_args()
    nova = Path(args.nova)
    python_ops = Path(args.python_ops) if args.python_ops else nova.parent / "python/stardelt/operations.json"
    rows, unmatched, unknown, problems = matrix(nova, python_ops, datetime.datetime.now(datetime.timezone.utc).date())
    text = document(rows, unmatched, unknown)
    target = nova / "docs/agent-parity.md"
    if args.check:
        if not target.exists() or target.read_text(encoding="utf-8") != text:
            problems.append("docs/agent-parity.md is stale: run python3 scripts/agent_parity.py and commit it")
        for line in problems:
            print(line)
        return 1 if problems else 0
    target.write_text(text, encoding="utf-8")
    for line in problems:
        print(line)
    return 0


if __name__ == "__main__":
    sys.exit(main())
