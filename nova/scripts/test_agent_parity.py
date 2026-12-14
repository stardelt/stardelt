"""Tests of scripts/agent_parity.py on a small fake nova/ tree (stardelt/stardelt#3100 slice 1).

Run from nova/: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import datetime
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import agent_parity  # noqa: E402

API_TS = """
async function jget<T>(path: string): Promise<T> { return fetch(path) as T }
function logUrl(id: string): string {
  return `/api/logs/${id}`
}
export const api = {
  things:     ()             => jget<Thing[]>('/api/things'),
  thing:      (id: string)   => jget<Thing>(`/api/things/${seg(id)}`),
  saveThing:  (id: string, b: unknown) => jput<Thing>(`/api/things/${seg(id)}`, b),
  logs:       (id: string)   => jget<Log>(logUrl(id)),
  runs:       (query?: string) => jget<Run[]>(`/api/runs${query ? `?${query}` : ''}`),
}
"""

MCP_RS = '''
pub(crate) fn tools() -> Value {
    let mut tools = json!([
        {
            "name": "thing_list",
            "description": "x",
        },
    ]);
}
'''


def nova_json(*ops):
    paths = {}
    for oid, method, path in ops:
        paths.setdefault(path, {})[method] = {"operationId": oid}
    return {"paths": paths}


class Tree:
    def __init__(self, tools=None, exclusions=None, exposed_save=True):
        self.dir = tempfile.TemporaryDirectory()
        root = Path(self.dir.name)
        self.nova = root / "nova"
        for sub in ("openapi", "backend/src", "frontend/src", "docs"):
            (self.nova / sub).mkdir(parents=True)
        (root / "python/stardelt").mkdir(parents=True)
        ops = [
            ("things_list", "get", "/api/things"),
            ("things_get", "get", "/api/things/{id}"),
            ("things_put", "put", "/api/things/{id}"),
            ("logs_get", "get", "/api/logs/{id}"),
            ("runs_list", "get", "/api/runs"),
            ("admin_only", "get", "/api/admin/x"),
        ]
        (self.nova / "openapi/nova.json").write_text(json.dumps(nova_json(*ops)))
        classes = {oid: {"class": "read", "exposed": True} for oid, _, _ in ops}
        classes["things_put"] = {"class": "data", "exposed": exposed_save}
        classes["admin_only"] = {"class": "admin", "exposed": False}
        (self.nova / "openapi/agent-classes.json").write_text(json.dumps({"version": 1, "operations": classes}))
        (self.nova / "openapi/agent-tools.json").write_text(
            json.dumps({"version": 1, "tools": tools if tools is not None else {"thing_list": ["things_list"]}})
        )
        (self.nova / "openapi/agent-exclusions.json").write_text(
            json.dumps({"version": 1, "exclusions": exclusions or {}})
        )
        (self.nova / "backend/src/mcp.rs").write_text(MCP_RS)
        (self.nova / "frontend/src/api.ts").write_text(API_TS)
        (root / "python/stardelt/operations.json").write_text(json.dumps({"operations": {"things_list": {}}}))

    def run(self, today=datetime.date(2026, 12, 8)):
        return agent_parity.matrix(self.nova, self.nova.parent / "python/stardelt/operations.json", today)

    def close(self):
        self.dir.cleanup()


def status_of(rows, oid):
    return next(row[8] for row in rows if row[0] == oid)


EXCLUDE_ALL = {
    oid: {"reason": "r", "ticket": "#3100", "expires": "2027-03-31"}
    for oid in ("things_get", "things_put", "logs_get", "runs_list")
}


class AgentParityTest(unittest.TestCase):
    def test_the_ui_calls_are_read_with_their_methods(self):
        calls, unknown = agent_parity.ui_calls(API_TS)
        self.assertEqual(calls["things"], ("GET", "/api/things"))
        self.assertEqual(calls["thing"], ("GET", "/api/things/{}"))
        self.assertEqual(calls["saveThing"], ("PUT", "/api/things/{}"))
        self.assertEqual(calls["logs"], ("GET", "/api/logs/{}"))
        self.assertEqual(calls["runs"], ("GET", "/api/runs"))
        self.assertEqual(unknown, [])

    def test_a_ui_operation_without_a_tool_or_exclusion_is_a_gap(self):
        tree = Tree()
        try:
            rows, unmatched, _, problems = tree.run()
            self.assertEqual(status_of(rows, "things_list"), "tool")
            self.assertEqual(status_of(rows, "things_get"), "gap")
            self.assertEqual(status_of(rows, "admin_only"), "not exposed")
            self.assertEqual(unmatched, [])
            self.assertTrue(any(p.startswith("gap: the UI calls things_get ") for p in problems), problems)
        finally:
            tree.close()

    def test_an_exclusion_closes_the_gap_until_it_expires(self):
        tree = Tree(exclusions=EXCLUDE_ALL)
        try:
            rows, _, _, problems = tree.run()
            self.assertEqual(status_of(rows, "things_get"), "excluded")
            self.assertEqual(problems, [])
            _, _, _, later = tree.run(today=datetime.date(2027, 4, 1))
            self.assertTrue(any("expired on 2027-03-31" in p for p in later), later)
        finally:
            tree.close()

    def test_an_exclusion_for_a_covered_or_unknown_operation_is_stale(self):
        stale = dict(EXCLUDE_ALL)
        stale["things_list"] = {"reason": "r", "ticket": "#1", "expires": "2027-03-31"}
        stale["gone"] = {"reason": "r", "ticket": "#1", "expires": "2027-03-31"}
        tree = Tree(exclusions=stale)
        try:
            _, _, _, problems = tree.run()
            self.assertTrue(any("things_list, which thing_list now covers" in p for p in problems), problems)
            self.assertTrue(any("exclusion for gone, which is not an operation" in p for p in problems), problems)
        finally:
            tree.close()

    def test_the_tool_map_must_match_mcp_rs(self):
        tree = Tree(tools={"thing_list": ["things_list"], "ghost_tool": ["nope"]}, exclusions=EXCLUDE_ALL)
        try:
            _, _, _, problems = tree.run()
            self.assertIn("openapi/agent-tools.json names ghost_tool, which mcp.rs does not offer", problems)
            self.assertIn("openapi/agent-tools.json maps ghost_tool to nope, which is not an operation", problems)
        finally:
            tree.close()

    def test_a_tool_mcp_rs_offers_must_be_mapped(self):
        tree = Tree(tools={}, exclusions=EXCLUDE_ALL)
        try:
            _, _, _, problems = tree.run()
            self.assertIn("MCP tool thing_list is not in openapi/agent-tools.json", problems)
        finally:
            tree.close()

    def test_a_plan_operation_is_covered_by_propose_actions(self):
        tree = Tree(exclusions=EXCLUDE_ALL)
        try:
            (tree.nova / "backend/src/agent_actions.rs").write_text(
                'pub(crate) const PLAN_OPERATIONS: &[(&str, &str)] = &[\n    ("things_put", "data"),\n];\n'
            )
            rows, _, _, problems = tree.run()
            self.assertEqual(status_of(rows, "things_put"), "tool")
            self.assertIn("exclusion for things_put, which propose_actions now covers: remove it", problems)
        finally:
            tree.close()

    def test_a_body_plan_operation_is_covered_by_propose_actions(self):
        tree = Tree(exclusions=EXCLUDE_ALL)
        try:
            (tree.nova / "backend/src/agent_actions.rs").write_text(
                'pub(crate) const PLAN_BODY_OPERATIONS: &[(&str, &str)] = &[\n    ("things_put", "metadata"),\n];\n'
            )
            rows, _, _, problems = tree.run()
            self.assertEqual(status_of(rows, "things_put"), "tool")
            self.assertIn("exclusion for things_put, which propose_actions now covers: remove it", problems)
        finally:
            tree.close()

    def test_an_unexposed_operation_is_never_a_gap(self):
        tree = Tree(exposed_save=False, exclusions={k: v for k, v in EXCLUDE_ALL.items() if k != "things_put"})
        try:
            rows, _, _, problems = tree.run()
            self.assertEqual(status_of(rows, "things_put"), "not exposed")
            self.assertEqual(problems, [])
        finally:
            tree.close()

    def test_the_document_has_one_row_per_operation(self):
        tree = Tree(exclusions=EXCLUDE_ALL)
        try:
            rows, unmatched, unknown, _ = tree.run()
            text = agent_parity.document(rows, unmatched, unknown)
            self.assertEqual(text.count("\n| `"), 6)
            self.assertIn("| excluded | 4 |", text)
        finally:
            tree.close()


if __name__ == "__main__":
    unittest.main()
