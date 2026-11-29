#!/usr/bin/env python3
"""Refresh ``stardelt/operations.json`` from Nova's OpenAPI contract.

    python scripts/sync_contract.py                       # ../nova/openapi/nova.json in this repository
    python scripts/sync_contract.py --contract nova.json  # a local copy

The file lists the ``public`` operations by ``operationId``: method, path, the names of the
path and query parameters, whether a JSON body is expected, and what the operation is to an
agent — ``agent.class`` (read, metadata, data, destructive, execute, admin) and
``agent.exposed``, from ``nova/openapi/agent-classes.json`` (stardelt/stardelt#2470).
``stardelt.api.Client.call`` and ``stardelt api`` read it, so the SDK and the command line
cover every public operation the moment this file is refreshed. Run it again whenever the
contract changes.
"""

import argparse
import base64
import json
import subprocess
import sys
from pathlib import Path

OUT = Path(__file__).resolve().parent.parent / "stardelt" / "operations.json"


SIBLING = Path(__file__).resolve().parents[2] / "nova" / "openapi" / "nova.json"


# What every operation is to an agent — ``class`` and ``exposed`` (stardelt/stardelt#2470).
CLASSES = Path(__file__).resolve().parents[2] / "nova" / "openapi" / "agent-classes.json"


def fetch_main_contract():
    if SIBLING.exists():
        return json.loads(SIBLING.read_text(encoding="utf-8"))
    done = subprocess.run(
        ["gh", "api", "repos/stardelt/stardelt/contents/nova/openapi/nova.json", "--jq", ".content"],
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(base64.b64decode(done.stdout))


def operations_of(contract, classes):
    operations = {}
    known = classes["operations"]
    for path, item in contract["paths"].items():
        for method, op in item.items():
            if "public" not in op.get("tags", []):
                continue
            op_id = op["operationId"]
            if op_id not in known:
                raise SystemExit(
                    f"{op_id} has no agent class — add it to {CLASSES} (stardelt/stardelt#2344)"
                )
            if not isinstance(known[op_id]["exposed"], bool):
                raise SystemExit(
                    f"{op_id} has no boolean `exposed` — fix it in {CLASSES} (stardelt/stardelt#2344)"
                )
            params = op.get("parameters", [])
            operations[op_id] = {
                "method": method.upper(),
                "path": path,
                "path_params": [p["name"] for p in params if p["in"] == "path"],
                "query_params": [p["name"] for p in params if p["in"] == "query"],
                "body": "requestBody" in op,
                "agent": {
                    "class": known[op_id]["class"],
                    "exposed": known[op_id]["exposed"],
                },
            }
    return {
        "contract_version": contract["info"]["version"],
        "operations": dict(sorted(operations.items())),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--contract", help="a local nova.json (default: stardelt-nova main, via gh)")
    parser.add_argument("--classes", default=str(CLASSES), help="the agent classes (default: the file above)")
    parser.add_argument("--out", default=str(OUT), help="where to write (default: stardelt/operations.json)")
    args = parser.parse_args(argv)
    contract = json.loads(Path(args.contract).read_text()) if args.contract else fetch_main_contract()
    classes = json.loads(Path(args.classes).read_text())
    text = json.dumps(operations_of(contract, classes), indent=2) + "\n"
    Path(args.out).write_text(text)
    print(f"wrote {args.out}: {len(json.loads(text)['operations'])} operations")
    return 0


if __name__ == "__main__":
    sys.exit(main())
