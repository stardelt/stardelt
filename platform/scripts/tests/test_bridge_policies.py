"""The bridge's catalog decision table, proved against a stub Lakekeeper (#359).

Run by `scripts/test-bridge-policies.sh` (CI, `make test-bridge-policies`), which
renders the Lakekeeper chart with this repo's values file and points
`BRIDGE_POLICY_DIR` at the extracted `lakekeeper-opa-policies` ConfigMap. This
module then:

* starts a stub Lakekeeper on a thread — the token endpoint, the warehouse-name
  lookup and `/management/v1/action/batch-check` — which implements Lakekeeper's
  relation model and its implication table (`write`/`modify` imply `select` implies
  `describe`, `create` implies `describe`, `manage_grants` implies nothing) and
  counts every request it answers;
* runs the real OPA engine (`opa eval`) over the chart's policies plus both
  stardelt files, so `http.send`, `time.now_ns()` and the policy behaviour are
  the ones the cluster runs;
* asks `data.stardelt.allow` / `data.stardelt.batch` and, for the same body,
  `data.trino.allow` / `data.trino.batch` (the chart's own rules) — the two must
  agree for every question, because the table may only ACCELERATE.

The cluster layout it describes is deliberately not the live one, and not the
deleted dev seed: each verb is held by a different group, so the implications,
the owner group (manage only) and a static assignee are all distinguishable.
`Grants`/`Objects` below are Lakekeeper's side of the story, written by hand;
`SPECS`/`MEMBERS`/`STATIC` are the `Catalog` objects' side, and the table the
tests publish is built by the job's own `catalog_verb_lists` — so a disagreement
between the two representations fails the differential instead of hiding.
"""
import json
import os
import shutil
import subprocess
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import importlib.util

POLICY_DIR = os.environ.get("BRIDGE_POLICY_DIR", "")
OPA = os.environ.get("OPA", "opa")
JOB = Path(__file__).resolve().parents[1] / "access-sync-job.py"

_spec = importlib.util.spec_from_file_location("access_sync_job_bridge", JOB)
access_sync = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(access_sync)

# --- the two descriptions of the same intent ------------------------------

# Keycloak group members, by `sub` (what Trino sends as the user).
MEMBERS = {
    "finops": {"sub-finops"},
    "analytics": {"sub-ana"},
    "builders": {"sub-build"},
    "stewards": {"sub-steward"},
    "stardelt-users": {"sub-users"},
    "stardelt-admins": {"sub-admin"},
}
# Assignees with no Keycloak user (manifests/access-sync.yaml: `superset`).
STATIC = {"stardelt-users": {"superset"}}

# The `Catalog` objects: each verb on a different group, the owner holding only
# `manage` (so it must not be able to browse), `stardelt-users` browsing the
# platform catalog.
SPECS = {
    "gold": {
        "owner": "stewards",
        "grants": [
            {"group": "finops", "verb": "browse"},
            {"group": "analytics", "verb": "select"},
            {"group": "builders", "verb": "create"},
        ],
    },
    "silver": {
        "owner": "stewards",
        "grants": [{"group": "analytics", "verb": "write"}],
    },
    "warehouse": {
        "owner": "stewards",
        "grants": [{"group": "stardelt-users", "verb": "browse"}],
    },
}

# The same thing on Lakekeeper's side, as `sync_warehouse_grants` writes it: the
# verb->relation map of scripts/access-sync-job.py, spelled out.
GRANTS = {
    "gold": {
        ("stewards", "manage_grants"),
        ("finops", "describe"),
        ("analytics", "select"),
        ("builders", "create"),
    },
    "silver": {
        ("stewards", "manage_grants"),
        ("analytics", "write"),
    },
    "warehouse": {
        ("stewards", "manage_grants"),
        ("stardelt-users", "describe"),
    },
}
# Every member of `stardelt-admins` is a `project_admin` of the project.
PROJECT_ADMINS = {"sub-admin"}
# What exists. A table that does not exist is denied by Lakekeeper even when the
# warehouse grant would allow it (measured on the dev cluster), which is why the
# policy's object-level fast path can only ever widen: Trino only asks about
# objects it has already resolved.
OBJECTS = {
    "gold": {"retail_demo": {"taxi_daily_metrics": "table"}},
    "silver": {"retail_demo": {"yellow_taxi_clean": "table"}},
    "warehouse": {"covid": {"covid_summary": "table"}},
}

# Lakekeeper's actions per relation, and what each relation implies. This is the
# model the ticket states; the stub answers from it so the chart's own rules are
# asked a faithful Lakekeeper.
ACTIONS = {
    "describe": {"get_config", "list_namespaces", "get_metadata"},
    "select": {"read_data"},
    "write": {"write_data", "commit"},
    "modify": {"write_data", "commit", "drop", "rename", "delete"},
    "create": {"create_namespace", "create_table", "create_view"},
    "manage_grants": {"manage_grants"},
}
IMPLIES = {
    "manage_grants": set(),
    "create": {"describe"},
    "write": {"select", "describe"},
    "modify": {"select", "describe"},
    "select": {"describe"},
    "describe": set(),
}
ADMITTED = {"sub-finops", "sub-ana", "sub-build", "sub-steward", "sub-users", "superset", "sub-admin"}
MAPPED = ("gold", "silver", "warehouse")
UNMANAGED = ("system", "tpch")


def relation_for(action):
    """The relation Lakekeeper needs for one action, or None."""
    for relation, actions in ACTIONS.items():
        if action in actions:
            return relation
    return None


class StubLakekeeper:
    """Token endpoint, warehouse lookup and batch-check, on a thread.

    Counts every request so a test can prove the policy did (or did not) ask
    Lakekeeper. Answers exactly what the real one answers for this model.
    """

    def __init__(self):
        self.requests = []
        self.token_requests = 0
        # Authorization calls only: what a decision costs. The chart's rules also
        # look a warehouse id up (`/catalog/v1/config`), which the bridge caches
        # for an hour and which authorizes nothing, so it is not counted here.
        self.authorizations = 0
        state = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def _reply(self, code, payload):
                raw = json.dumps(payload).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_POST(self):
                state.requests.append(self.path)
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length) if length else b""
                if self.path == "/token":
                    # form-encoded, not JSON: read it and answer the only token.
                    state.token_requests += 1
                    self._reply(200, {"access_token": "stub-token"})
                    return
                body = json.loads(raw or b"{}")
                if self.path != "/management/v1/action/batch-check":
                    self._reply(404, {"type": "not found"})
                    return
                state.authorizations += 1
                results = [{"allowed": allows_check(check)} for check in body.get("checks") or []]
                self._reply(200, {"results": results, "batch-results": results})

            def do_GET(self):
                state.requests.append(self.path)
                path, _, query = self.path.partition("?")
                if path != "/catalog/v1/config":
                    self._reply(404, {"type": "not found"})
                    return
                warehouse = None
                for part in query.split("&"):
                    if part.startswith("warehouse="):
                        warehouse = part.split("=", 1)[1]
                if warehouse not in GRANTS:
                    self._reply(404, {"type": "not found"})
                    return
                self._reply(200, {"defaults": {"prefix": "prefix-" + warehouse}})

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = "http://127.0.0.1:%d" % self.server.server_address[1]
        self.thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        self.thread.start()

    def authorized(self):
        """How many authorization checks the policy asked Lakekeeper for."""
        return self.authorizations

    def stop(self):
        self.server.shutdown()
        self.server.server_close()


def warehouse_of(value):
    """The warehouse name behind a `warehouse-id` the stub handed out."""
    return value[len("prefix-"):] if value.startswith("prefix-") else None


def allows_check(check):
    """One Lakekeeper batch-check, answered from the model above."""
    identity = (check.get("identity") or {}).get("user") or ""
    principal = identity[len("oidc~"):] if identity.startswith("oidc~") else identity
    operation = check.get("operation") or {}
    kind = next(iter(operation))
    detail = operation[kind]
    action = (detail.get("action") or {}).get("action")
    relation = relation_for(action)
    warehouse = warehouse_of(detail.get("warehouse-id") or "")
    if relation is None or warehouse not in GRANTS:
        return False

    def holds(required):
        if principal in PROJECT_ADMINS:
            return True
        # Lakekeeper's assignees are `oidc~<sub>`; the model here holds the bare
        # `sub` (a Keycloak member's id) and bare static principals (`superset`).
        for role, granted in GRANTS[warehouse]:
            if principal not in MEMBERS.get(role, set()) and principal not in STATIC.get(
                role, set()
            ):
                continue
            if required == granted or required in IMPLIES[granted]:
                return True
        return False

    if kind == "warehouse":
        return holds(relation)
    if kind == "namespace":
        namespace = ".".join(detail.get("namespace") or [])
        if action.startswith("create_"):
            return holds(relation)
        return namespace in OBJECTS.get(warehouse, {}) and holds(relation)
    if kind in ("table", "view"):
        namespace = ".".join(detail.get("namespace") or [])
        name = detail.get("table")
        found = OBJECTS.get(warehouse, {}).get(namespace, {}).get(name)
        if action in ("create_table", "create_view"):
            found = kind if namespace in OBJECTS.get(warehouse, {}) else None
        return found == kind and holds(relation)
    return False


def catalog_body(user, catalog):
    return {
        "context": {"identity": {"user": user, "groups": []},
                    "softwareStack": {"trinoVersion": "480"}, "properties": {}},
        "action": {"operation": "AccessCatalog", "resource": {"catalog": {"name": catalog}}},
    }


def table_body(user, operation, catalog, namespace, table):
    return {
        "context": {"identity": {"user": user, "groups": []},
                    "softwareStack": {"trinoVersion": "480"}, "properties": {}},
        "action": {
            "operation": operation,
            "resource": {"table": {"catalogName": catalog, "schemaName": namespace,
                                   "tableName": table}},
        },
    }


def procedure_body(user, operation, catalog, namespace, table):
    body = table_body(user, "ExecuteTableProcedure", catalog, namespace, table)
    body["action"]["resource"]["function"] = {"functionName": operation}
    return body


def kill_query_body(user, target):
    """The body Trino sends for `CALL system.runtime.kill_query`: the target's owner in `resource`."""
    return {
        "context": {"identity": {"user": user, "groups": []},
                    "softwareStack": {"trinoVersion": "480"}, "properties": {}},
        "action": {
            "operation": "KillQueryOwnedBy",
            "resource": {"user": {"user": target, "groups": []}},
        },
    }


def schema_body(user, catalog, name="replay_probe"):
    return {
        "context": {"identity": {"user": user, "groups": []},
                    "softwareStack": {"trinoVersion": "480"}, "properties": {}},
        "action": {
            "operation": "CreateSchema",
            "resource": {"schema": {"catalogName": catalog, "schemaName": name,
                                    "properties": {}}},
        },
    }


def filter_catalogs_body(user, catalogs):
    return {
        "context": {"identity": {"user": user, "groups": []},
                    "softwareStack": {"trinoVersion": "480"}, "properties": {}},
        "action": {
            "operation": "FilterCatalogs",
            "filterResources": [{"catalog": {"name": name}} for name in catalogs],
        },
    }


def filter_columns_body(user, catalog, namespace, table, columns):
    return {
        "context": {"identity": {"user": user, "groups": []},
                    "softwareStack": {"trinoVersion": "480"}, "properties": {}},
        "action": {
            "operation": "FilterColumns",
            "filterResources": [{"table": {"catalogName": catalog, "schemaName": namespace,
                                           "tableName": table, "columns": columns}}],
        },
    }


def row_filter_body(user, groups, catalog, namespace, table):
    """The body Trino sends for `GetRowFilters`: the filter question is per table."""
    body = table_body(user, "GetRowFilters", catalog, namespace, table)
    body["context"]["identity"]["groups"] = list(groups)
    return body


def column_mask_body(user, groups, catalog, namespace, table, column):
    """The body Trino sends for `GetColumnMask`: one call per referenced column."""
    return {
        "context": {"identity": {"user": user, "groups": list(groups)},
                    "softwareStack": {"trinoVersion": "484"}, "properties": {}},
        "action": {
            "operation": "GetColumnMask",
            "resource": {"column": {"catalogName": catalog, "schemaName": namespace,
                                    "tableName": table, "columnName": column,
                                    "columnType": "varchar"}},
        },
    }


def access_table(drift=(), now=None, omit=()):
    """The document access-sync publishes, built by the job's own function."""
    import time

    stamp = int(time.time()) if now is None else now
    catalogs = []
    for name, spec in SPECS.items():
        if name in omit:
            continue
        catalogs.append((name, spec, 1 if name in drift else 0))
    table = access_sync.access_table(catalogs, MEMBERS, STATIC)
    table["generatedAt"] = stamp
    return table


class BridgePolicyTest(unittest.TestCase):
    """Every case from ticket #359, step 5, plus the differential."""

    @classmethod
    def setUpClass(cls):
        if not POLICY_DIR:
            raise unittest.SkipTest("BRIDGE_POLICY_DIR is not set")
        if not Path(POLICY_DIR).is_dir():
            raise RuntimeError("%s is not a directory" % POLICY_DIR)
        if not (os.sep in OPA or Path(OPA).exists()):
            raise RuntimeError("the opa binary is not on PATH (set OPA=/path/to/opa)")
        cls.stub = StubLakekeeper()
        cls.env = dict(os.environ)
        cls.env.update(
            {
                "LAKEKEEPER_URL": cls.stub.url,
                "LAKEKEEPER_TOKEN_ENDPOINT": cls.stub.url + "/token",
                "LAKEKEEPER_CLIENT_ID": "stub-client",
                "LAKEKEEPER_CLIENT_SECRET": "stub-secret",
                "LAKEKEEPER_SCOPE": "lakekeeper",
                "TRINO_ALLOW_UNMANAGED_CATALOGS": "true",
            }
        )
        cls.env.pop("TRINO_ADMIN_USERS", None)
        cls.tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.tmp.cleanup)
        cls.addClassCleanup(cls.stub.stop)

    def setUp(self):
        self.stub.requests.clear()
        self.stub.token_requests = 0
        self.stub.authorizations = 0
        self._files = 0

    # -- the engine --------------------------------------------------------

    def _file(self, payload):
        self._files += 1
        path = Path(self.tmp.name) / ("%s-%d-%d.json" % (self.id(), self._files, os.getpid()))
        path.write_text(json.dumps(payload), encoding="utf-8")
        return str(path)

    def _eval(self, query, body, table, policy_dir=None, policies=None):
        args = [OPA, "eval", "--format=json", "-d", policy_dir or POLICY_DIR]
        if table is not None:
            args += ["-d", self._file({"stardelt": {"access": table}})]
        if policies is not None:
            args += ["-d", self._file({"stardelt": {"policies": policies}})]
        args += ["-i", self._file(body), query]
        completed = subprocess.run(args, capture_output=True, text=True, timeout=120,
                                   env=self.env)
        self.assertEqual(
            completed.returncode, 0,
            "opa eval failed: %s" % (completed.stderr or completed.stdout)[:800],
        )
        payload = json.loads(completed.stdout)
        if not payload.get("result"):
            return {}
        return payload["result"][0]["expressions"][0]["value"]

    def _policy_dir(self, row_filters, column_masks):
        """A copy of the rendered bundle with one policy document (`package stardelt.policy`).

        The shipped file is replaced, not extended: a case must not inherit another's rule.
        """
        target = Path(tempfile.mkdtemp(dir=self.tmp.name))
        for entry in Path(POLICY_DIR).iterdir():
            if entry.name == "stardelt.policy.rego":
                continue
            shutil.copy2(entry, target / entry.name)
        (target / "stardelt.policy.rego").write_text(
            "package stardelt.policy\n\nrow_filters := %s\n\ncolumn_masks := %s\n"
            % (json.dumps(row_filters), json.dumps(column_masks)),
            encoding="utf-8",
        )
        return str(target)

    def front(self, body, table, batched=False):
        """The front entry point's answer, without asking the chart's rules."""
        query = "data.stardelt.batch" if batched else "data.stardelt.allow"
        # `data.trino.*` is only consulted by the policy as its fallback, so the
        # call count below says whether the table answered on its own.
        return self._eval(query, body, table)

    def both(self, body, table, batched=False):
        """`(front, upstream)` in ONE evaluation, for the differential."""
        if batched:
            query = '{"front": data.stardelt.batch, "upstream": data.trino.batch}'
        else:
            query = '{"front": data.stardelt.allow, "upstream": data.trino.allow}'
        value = self._eval(query, body, table)
        return value.get("front"), value.get("upstream")

    # -- step 5: the ticket's cases ---------------------------------------

    def test_fresh_table_allows_a_catalog_without_asking_lakekeeper(self):
        self.assertIs(self.front(catalog_body("sub-finops", "gold"), access_table()), True)
        self.assertEqual(self.stub.authorized(), 0, "a fresh table must answer on its own")
        self.assertEqual(self.stub.token_requests, 0, "not even a token request")

    def test_fresh_table_denies_a_catalog_without_asking_lakekeeper(self):
        """The catalog-level answer is decisive in BOTH directions."""
        self.assertIs(self.front(catalog_body("sub-finops", "silver"), access_table()), False)
        self.assertEqual(self.stub.authorized(), 0)

    def test_a_stale_table_falls_through_to_lakekeeper(self):
        self.assertIs(self.front(catalog_body("sub-finops", "gold"), access_table(now=0)), True)
        self.assertGreater(self.stub.authorized(), 0, "a stale table must not answer")
        self.assertIs(self.front(catalog_body("sub-finops", "silver"), access_table(now=0)), False)

    def test_a_missing_table_falls_through_to_lakekeeper(self):
        self.assertIs(self.front(catalog_body("sub-finops", "gold"), None), True)
        self.assertGreater(self.stub.authorized(), 0)

    def test_a_catalog_missing_from_the_table_falls_through(self):
        """A Catalog that became Ready since the last tick is not in it yet."""
        table = access_table(omit=("gold",))
        self.assertIs(self.front(catalog_body("sub-finops", "gold"), table), True)
        self.assertGreater(self.stub.authorized(), 0)

    def test_drift_falls_through_to_lakekeeper(self):
        table = access_table(drift=("gold",))
        self.assertIs(self.front(catalog_body("sub-finops", "gold"), table), True)
        self.assertGreater(self.stub.authorized(), 0, "a drifted catalog must not be answered locally")

    def test_an_object_level_denial_falls_through_to_lakekeeper(self):
        """A browse holder is no select holder: the denial is Lakekeeper's."""
        body = table_body("sub-finops", "SelectFromColumns", "gold", "retail_demo",
                          "taxi_daily_metrics")
        self.assertIs(self.front(body, access_table()), False)
        self.assertGreater(self.stub.authorized(), 0, "the policy may never deny an object question")

    def test_an_object_level_allow_does_not_ask_lakekeeper(self):
        body = table_body("sub-ana", "SelectFromColumns", "gold", "retail_demo",
                          "taxi_daily_metrics")
        self.assertIs(self.front(body, access_table()), True)
        self.assertEqual(self.stub.authorized(), 0)

    def test_an_admin_is_allowed_through_the_all_list(self):
        for catalog, operation, body in (
            ("gold", "AccessCatalog", catalog_body("sub-admin", "gold")),
            ("silver", "SelectFromColumns",
             table_body("sub-admin", "SelectFromColumns", "silver", "retail_demo",
                        "yellow_taxi_clean")),
        ):
            with self.subTest(catalog=catalog, operation=operation):
                self.assertIs(self.front(body, access_table()), True)
                self.assertEqual(self.stub.authorized(), 0)

    def test_write_implies_select_implies_browse(self):
        """`analytics` holds `write` on silver: everything below it is implied."""
        table = access_table()
        self.assertIs(self.front(catalog_body("sub-ana", "silver"), table), True)
        self.assertIs(self.front(table_body("sub-ana", "SelectFromColumns", "silver",
                                            "retail_demo", "yellow_taxi_clean"), table), True)
        self.assertIs(self.front(table_body("sub-ana", "InsertIntoTable", "silver",
                                            "retail_demo", "yellow_taxi_clean"), table), True)
        self.assertEqual(self.stub.authorized(), 0)

    def test_select_does_not_imply_write(self):
        table = access_table()
        self.assertIs(self.front(table_body("sub-ana", "InsertIntoTable", "gold",
                                            "retail_demo", "taxi_daily_metrics"), table), False)
        self.assertGreater(self.stub.authorized(), 0, "the write denial comes from Lakekeeper")

    def test_the_write_group_may_insert_but_not_drop(self):
        """`write` is Lakekeeper's `write`: data changes, not drop (platform#1130)."""
        table = access_table()
        insert = table_body("sub-ana", "InsertIntoTable", "silver", "retail_demo",
                            "yellow_taxi_clean")
        drop = table_body("sub-ana", "DropTable", "silver", "retail_demo",
                          "yellow_taxi_clean")
        front, upstream = self.both(insert, table)
        self.assertIs(front, True)
        self.assertIs(upstream, True, "the front and the chart must agree")
        front, upstream = self.both(drop, table)
        self.assertIs(front, False)
        self.assertIs(upstream, False, "the front and the chart must agree")

    def test_create_implies_browse(self):
        table = access_table()
        self.assertIs(self.front(catalog_body("sub-build", "gold"), table), True)
        self.assertIs(self.front(schema_body("sub-build", "gold"), table), True)
        self.assertIs(self.front(table_body("sub-build", "SelectFromColumns", "gold",
                                            "retail_demo", "taxi_daily_metrics"), table), False)
        self.assertGreater(self.stub.authorized(), 0, "only the select question reaches Lakekeeper")

    def test_a_static_assignee_is_in_the_table(self):
        """`superset` has no Keycloak user; `stardelt-users` holds browse on warehouse."""
        self.assertIs(self.front(catalog_body("superset", "warehouse"), access_table()), True)
        self.assertEqual(self.stub.authorized(), 0)

    def test_the_owner_group_gets_no_browse(self):
        """Ownership is `manage_grants`; it grants no data right (design §5.3)."""
        table = access_table()
        self.assertIs(self.front(catalog_body("sub-steward", "gold"), table), False)
        self.assertEqual(self.stub.authorized(), 0, "the catalog-level deny is decisive")

    def test_a_stale_table_denies_the_rollback(self):
        """The rule reads the table; an old table must not keep granting the owner."""
        table = access_table(now=0)
        front, upstream = self.both(
            procedure_body("sub-steward", "ROLLBACK_TO_SNAPSHOT", "gold", "retail_demo",
                           "taxi_daily_metrics"),
            table,
        )
        self.assertIs(front, False)
        self.assertIs(upstream, False)

    def test_the_catalog_owner_may_roll_a_table_back_but_a_writer_may_not(self):
        """The #444 decision: the owner group (manage_grants) and admins may roll back."""
        table = access_table()
        for user, expected in (
            ("sub-steward", True),   # owner of gold: manage_grants
            ("sub-admin", True),     # project admin
            ("sub-ana", False),      # select on gold
            ("sub-build", False),    # create on gold
        ):
            with self.subTest(user=user):
                front, upstream = self.both(
                    procedure_body(user, "ROLLBACK_TO_SNAPSHOT", "gold", "retail_demo",
                                   "taxi_daily_metrics"),
                    table,
                )
                self.assertIs(front, expected)
                self.assertIs(upstream, expected, "the front and the chart must agree")

    def test_a_person_may_not_kill_their_own_query_through_sql(self):
        """`CALL system.runtime.kill_query` is administrator-only (platform#862).

        The file authorizer (`helm-values/trino-identity.yaml`, `rules.json`) denies the
        `system` catalog to non-administrators before the bridge is asked, so an owner
        clause could never fire. The supported self-cancel path is Nova's Cancel button
        (`DELETE /v1/statement`), which does not use `KillQueryOwnedBy`.
        """
        for label, table in (("fresh", access_table()), ("stale", access_table(now=0)),
                             ("missing", None)):
            with self.subTest(table=label):
                front, upstream = self.both(kill_query_body("sub-ana", "sub-ana"), table)
                self.assertIs(front, False, "the file rules deny catalog system to non-admins")
                self.assertIs(upstream, False)

    def test_an_admin_may_kill_another_persons_query_but_nobody_else_may(self):
        """The admin branch reads the access table's `all` list; the owner branch is the owner."""
        table = access_table()
        for user, target, expected in (
            ("sub-admin", "sub-ana", True),    # project admin: `all`
            ("sub-build", "sub-ana", False),   # not an admin, not the owner
            ("sub-ana", "sub-build", False),   # an owner may kill only their own
        ):
            with self.subTest(user=user):
                front, upstream = self.both(kill_query_body(user, target), table)
                self.assertIs(front, expected)
                self.assertIs(upstream, expected, "the front and the chart must agree")

    def test_a_stale_table_denies_the_admin_kill(self):
        """A stale access table must not keep granting administrators the kill."""
        front, upstream = self.both(kill_query_body("sub-admin", "sub-ana"), access_table(now=0))
        self.assertIs(front, False)
        self.assertIs(upstream, False)

    def test_a_question_without_a_resource_falls_through(self):
        """`ExecuteQuery` and `ReadSystemInformation` carry no `resource` at all.

        The front rule must answer them as the chart does (`true`). A local rule
        that receives `input.action.resource` by reference is *undefined* when the
        field is missing, which would also poison the `not` in the fallback and
        deny every query — the live replay caught exactly that.
        """
        for operation in ("ExecuteQuery", "ReadSystemInformation"):
            with self.subTest(operation=operation):
                body = {
                    "context": {"identity": {"user": "sub-finops", "groups": []},
                                "softwareStack": {"trinoVersion": "480"}, "properties": {}},
                    "action": {"operation": operation},
                }
                front, upstream = self.both(body, access_table())
                self.assertIs(front, True)
                self.assertIs(upstream, True, "the chart answers these without Lakekeeper")

    def test_an_unmanaged_catalog_costs_nothing(self):
        self.assertIs(self.front(catalog_body("sub-finops", "system"), access_table()), True)
        self.assertEqual(self.stub.authorized(), 0)

    def test_filter_catalogs_answers_from_the_table(self):
        body = filter_catalogs_body("sub-finops", ["gold", "silver", "system", "tpch"])
        self.assertEqual(self.front(body, access_table(), batched=True), [0, 2, 3])
        self.assertEqual(self.stub.authorized(), 0)

    def test_filter_columns_answers_column_positions(self):
        body = filter_columns_body("sub-ana", "gold", "retail_demo", "taxi_daily_metrics",
                                   ["a", "b", "c"])
        self.assertEqual(self.front(body, access_table(), batched=True), [0, 1, 2])
        self.assertEqual(self.stub.authorized(), 0)

    def test_a_stale_table_makes_filter_catalogs_ask(self):
        body = filter_catalogs_body("sub-finops", ["gold", "silver", "system"])
        self.assertEqual(self.front(body, access_table(now=0), batched=True), [0, 2])
        self.assertGreater(self.stub.authorized(), 0)

    def test_the_shipped_policy_answers_no_rule(self):
        body = row_filter_body("sub-demo", ["wh-demo"], "bronze", "shop", "customers")
        self.assertEqual(self._eval("data.stardelt.row_filters", body, None), [])
        mask = column_mask_body("sub-demo", ["wh-demo"], "bronze", "shop", "customers", "name")
        self.assertEqual(self._eval("data.stardelt.column_masks", mask, None), {})

    def test_a_group_rule_filters_the_table(self):
        policy = self._policy_dir(
            {"bronze.shop.customers": {"groups": ["wh-demo"],
                                       "expression": "country = 'de'"}},
            {},
        )
        body = row_filter_body("sub-demo", ["wh-demo"], "bronze", "shop", "customers")
        self.assertEqual(
            self._eval("data.stardelt.row_filters", body, None, policy_dir=policy),
            [{"expression": "country = 'de'"}],
        )

    def test_a_group_rule_does_not_reach_another_group(self):
        policy = self._policy_dir(
            {"bronze.shop.customers": {"groups": ["wh-demo"],
                                       "expression": "country = 'de'"}},
            {},
        )
        body = row_filter_body("sub-visitor", ["visitors"], "bronze", "shop", "customers")
        self.assertEqual(
            self._eval("data.stardelt.row_filters", body, None, policy_dir=policy), []
        )

    def test_a_user_rule_matches_that_sub_only(self):
        policy = self._policy_dir(
            {"bronze.shop.customers": {"users": ["sub-demo"],
                                       "expression": "country = 'de'"}},
            {},
        )
        matching = row_filter_body("sub-demo", [], "bronze", "shop", "customers")
        self.assertEqual(
            self._eval("data.stardelt.row_filters", matching, None, policy_dir=policy),
            [{"expression": "country = 'de'"}],
        )
        other = row_filter_body("sub-visitor", [], "bronze", "shop", "customers")
        self.assertEqual(
            self._eval("data.stardelt.row_filters", other, None, policy_dir=policy), []
        )

    def test_a_column_mask_names_the_replacement_only_for_its_column(self):
        policy = self._policy_dir(
            {},
            {"bronze.shop.customers": {"name": {"groups": ["wh-demo"],
                                                "expression": "'masked'"}}},
        )
        masked = column_mask_body("sub-demo", ["wh-demo"], "bronze", "shop",
                                  "customers", "name")
        self.assertEqual(
            self._eval("data.stardelt.column_masks", masked, None, policy_dir=policy),
            {"expression": "'masked'"},
        )
        untouched = column_mask_body("sub-demo", ["wh-demo"], "bronze", "shop",
                                     "customers", "id")
        self.assertEqual(
            self._eval("data.stardelt.column_masks", untouched, None, policy_dir=policy), {}
        )

    def test_a_rule_for_another_table_answers_no_filter(self):
        policy = self._policy_dir(
            {"gold.retail_demo.taxi_daily_metrics": {"groups": ["wh-demo"],
                                                     "expression": "day > DATE '2026-01-01'"}},
            {},
        )
        body = row_filter_body("sub-demo", ["wh-demo"], "bronze", "shop", "customers")
        self.assertEqual(
            self._eval("data.stardelt.row_filters", body, None, policy_dir=policy), []
        )

    # -- dynamic policies from `data.stardelt.policies` -------------------

    def _dynamic(self, policies, query, body):
        """Evaluate against `policies` with the static policy document emptied."""
        static = self._policy_dir({}, {})
        return self._eval(query, body, None, policy_dir=static, policies=policies)

    def test_dynamic_row_filters_apply_every_matching_rule(self):
        policies = {
            "row_filters": {
                "bronze.shop.customers": [
                    {"expression": "country = 'de'", "groups": ["wh-demo"],
                     "exemptGroups": ["stardelt-admins"]},
                    {"expression": "region = 'eu'", "groups": ["analysts"],
                     "exemptGroups": ["stardelt-admins"]},
                    {"expression": "1 = 0", "groups": ["other"],
                     "exemptGroups": ["stardelt-admins"]},
                ]
            },
            "column_masks": {},
        }
        body = row_filter_body("sub-demo", ["wh-demo", "analysts"], "bronze", "shop",
                               "customers")
        self.assertEqual(
            sorted(
                rule["expression"]
                for rule in self._dynamic(policies, "data.stardelt.row_filters", body)
            ),
            ["country = 'de'", "region = 'eu'"],
        )

    def test_dynamic_row_filter_with_no_groups_applies_to_everyone_but_admins(self):
        policies = {
            "row_filters": {
                "bronze.shop.customers": [
                    {"expression": "country = 'de'", "groups": [],
                     "exemptGroups": ["stardelt-admins"]}
                ]
            },
            "column_masks": {},
        }
        body = row_filter_body("sub-demo", [], "bronze", "shop", "customers")
        self.assertEqual(
            self._dynamic(policies, "data.stardelt.row_filters", body),
            [{"expression": "country = 'de'"}],
        )
        admin = row_filter_body("sub-admin", ["stardelt-admins"], "bronze", "shop",
                                "customers")
        self.assertEqual(
            self._dynamic(policies, "data.stardelt.row_filters", admin), []
        )

    def test_dynamic_column_mask_takes_the_first_matching_rule(self):
        policies = {
            "row_filters": {},
            "column_masks": {
                "bronze.shop.customers": {
                    "email": [
                        {"expression": "'redacted'", "groups": ["wh-demo"],
                         "exemptGroups": ["stardelt-admins"]},
                        {"expression": "'lower-redacted'", "groups": ["analysts"],
                         "exemptGroups": ["stardelt-admins"]},
                    ]
                }
            },
        }
        # A user in both groups must still get one mask (no eval_conflict_error).
        body = column_mask_body("sub-both", ["wh-demo", "analysts"], "bronze", "shop",
                                "customers", "email")
        self.assertEqual(
            self._dynamic(policies, "data.stardelt.column_masks", body),
            {"expression": "'redacted'"},
        )
        second = column_mask_body("sub-ana", ["analysts"], "bronze", "shop",
                                  "customers", "email")
        self.assertEqual(
            self._dynamic(policies, "data.stardelt.column_masks", second),
            {"expression": "'lower-redacted'"},
        )

    def test_dynamic_column_mask_is_undefined_for_exempt_and_unmatched_callers(self):
        policies = {
            "row_filters": {},
            "column_masks": {
                "bronze.shop.customers": {
                    "email": [
                        {"expression": "'redacted'", "groups": ["wh-demo"],
                         "exemptGroups": ["stardelt-admins"]}
                    ]
                }
            },
        }
        exempt = column_mask_body("sub-admin", ["stardelt-admins", "wh-demo"], "bronze",
                                  "shop", "customers", "email")
        # Undefined is what `_eval` reports as no result (`{}` here); it must never
        # be an array, which Trino's plugin cannot deserialize.
        self.assertEqual(
            self._dynamic(policies, "data.stardelt.column_masks", exempt), {}
        )
        unmatched = column_mask_body("sub-other", ["other"], "bronze", "shop",
                                     "customers", "email")
        self.assertEqual(
            self._dynamic(policies, "data.stardelt.column_masks", unmatched), {}
        )

    def test_a_dynamic_table_key_suppresses_the_static_fallback(self):
        policies = {
            "row_filters": {"bronze.shop.customers": []},
            "column_masks": {"bronze.shop.customers": {"email": []}},
        }
        static = self._policy_dir(
            {"bronze.shop.customers": {"groups": ["wh-demo"],
                                       "expression": "static = 1"}},
            {"bronze.shop.customers": {"email": {"groups": ["wh-demo"],
                                                  "expression": "'static'"}}},
        )
        body = row_filter_body("sub-demo", ["wh-demo"], "bronze", "shop", "customers")
        self.assertEqual(
            self._eval("data.stardelt.row_filters", body, None, policy_dir=static,
                       policies=policies),
            [],
        )
        mask = column_mask_body("sub-demo", ["wh-demo"], "bronze", "shop",
                                "customers", "email")
        self.assertEqual(
            self._eval("data.stardelt.column_masks", mask, None, policy_dir=static,
                       policies=policies),
            {},
        )

    # -- the differential --------------------------------------------------

    def test_the_front_entry_points_equal_the_charts_rules(self):
        """For every question and every state of the table: same answer as `trino.*`.

        This is the correctness rule of the ticket: the table may only accelerate,
        never change. A difference is printed with the body that produced it.
        """
        # Every state a healthy sync can leave behind. `all` is never empty while
        # the admin group has a member (the sync fails the tick otherwise), and a
        # person the sync has not written into the admin role yet is a Catalog
        # with `drift` — not a silent local denial — so there is no state that
        # lists a catalog but omits its administrators.
        states = {
            "fresh": access_table(),
            "stale": access_table(now=0),
            "missing": None,
            "drift": access_table(drift=("gold", "silver", "warehouse")),
            # A Catalog that became Ready since the last tick: the table is fresh
            # but does not list it yet, which must fall through per catalog.
            "new-catalog": access_table(omit=("silver",)),
        }
        questions = [
            ("AccessCatalog gold", lambda user: (catalog_body(user, "gold"), False)),
            ("AccessCatalog silver", lambda user: (catalog_body(user, "silver"), False)),
            ("AccessCatalog system", lambda user: (catalog_body(user, "system"), False)),
            ("SelectFromColumns gold", lambda user: (
                table_body(user, "SelectFromColumns", "gold", "retail_demo",
                           "taxi_daily_metrics"), False)),
            ("InsertIntoTable silver", lambda user: (
                table_body(user, "InsertIntoTable", "silver", "retail_demo",
                           "yellow_taxi_clean"), False)),
            ("CreateSchema gold", lambda user: (schema_body(user, "gold"), False)),
            ("FilterCatalogs", lambda user: (
                filter_catalogs_body(user, ["gold", "silver", "warehouse", "system", "tpch"]),
                True)),
        ]
        users = sorted(ADMITTED) + ["sub-nobody"]
        differences = []
        for state, table in states.items():
            for user in users:
                for label, build in questions:
                    body, batched = build(user)
                    front, upstream = self.both(body, table, batched=batched)
                    if front != upstream:
                        differences.append(
                            "%-9s %-15s %-24s front=%s upstream=%s"
                            % (state, user, label, json.dumps(front), json.dumps(upstream))
                        )
        if differences:
            self.fail(
                "the table changed an answer (%d difference(s)):\n  %s"
                % (len(differences), "\n  ".join(differences))
            )


if __name__ == "__main__":
    unittest.main()
