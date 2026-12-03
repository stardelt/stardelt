import json
import re

import httpx
import pytest
from stardelt_pipelines import wap
from stardelt_pipelines.wap import WapError

BASE = "https://catalog.test"
TABLE = "gold.shop.t"
BRANCH = "audit_0123456789abcdef"
# `defaults.prefix` of warehouse `gold`, measured on the lab 2026-11-21.
PREFIX = "0002beca-d524-11f1-a60a-0b41f9b1e44b"


def client(handler):
    def answer(request):
        if request.url.path == "/catalog/v1/config":
            return httpx.Response(200, json={"defaults": {"prefix": PREFIX}})
        return handler(request)

    return httpx.Client(transport=httpx.MockTransport(answer))


def test_a_branch_name_is_deterministic_and_legal():
    first = wap.branch_name("stardelt__shop", "manual__2026-11-21T05:00:00+00:00")
    assert re.match(r"^audit_[0-9a-f]{16}$", first)
    assert first == wap.branch_name("stardelt__shop", "manual__2026-11-21T05:00:00+00:00")
    assert first != wap.branch_name("stardelt__shop", "scheduled__2026-11-21T05:00:00+00:00")


def test_two_pipelines_with_the_same_run_id_get_different_branches():
    # Airflow's run ids are unique per DAG: `scheduled__…` repeats across pipelines.
    run = "scheduled__2026-12-03T02:00:00+00:00"
    assert wap.branch_name("stardelt__a", run) != wap.branch_name("stardelt__b", run)


def test_the_table_placeholder_becomes_the_trino_form():
    assert wap.resolve_table(
        "SELECT count(*) FROM ${table} WHERE id < 0", "gold.shop.t", 42
    ) == "SELECT count(*) FROM gold.shop.t FOR VERSION AS OF 42 WHERE id < 0"


def test_a_table_needs_three_parts():
    with pytest.raises(WapError) as error:
        wap.table_parts("gold.t")
    assert "`gold.t` is not catalog.schema.table" in str(error.value)
    assert wap.table_parts("gold.shop.t") == ("gold", "shop", "t")


def test_create_branch_posts_the_ref_update():
    seen = {}

    def handler(request):
        seen["method"] = request.method
        seen["path"] = request.url.path
        seen["body"] = request.content.decode()
        return httpx.Response(200, json={})

    with client(handler) as http:
        wap.create_branch(http, BASE, TABLE, BRANCH, 7)
    assert (seen["method"], seen["path"]) == (
        "POST",
        f"/catalog/v1/{PREFIX}/namespaces/shop/tables/t",
    )
    assert seen["body"] == (
        '{"requirements":[],"updates":[{"action":"set-snapshot-ref",'
        f'"ref-name":"{BRANCH}","snapshot-id":7,"type":"branch",'
        '"max-ref-age-ms":604800000}]}'
    )


def test_a_proposal_branch_lasts_fourteen_days():
    seen = {}

    def handler(request):
        seen["body"] = request.content.decode()
        return httpx.Response(200, json={})

    with client(handler) as http:
        wap.create_branch(http, BASE, TABLE, BRANCH, 7, ttl_ms=wap.PROPOSAL_BRANCH_TTL_MS)
    assert '"max-ref-age-ms":1209600000' in seen["body"]


def test_publish_reads_the_branch_and_asserts_main():
    calls = []

    def handler(request):
        calls.append((request.method, request.url.path, request.content.decode()))
        if request.method == "GET":
            return httpx.Response(
                200,
                json={
                    "metadata": {
                        "refs": {BRANCH: {"snapshot-id": 8, "type": "branch"}},
                    }
                },
            )
        return httpx.Response(200, json={})

    with client(handler) as http:
        wap.publish(http, BASE, TABLE, BRANCH, 6)
    assert calls[0][0] == "GET"
    assert calls[0][1] == f"/catalog/v1/{PREFIX}/namespaces/shop/tables/t"
    assert calls[1][0] == "POST"
    assert calls[1][2] == (
        '{"requirements":[{"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":6}],'
        '"updates":[{"action":"set-snapshot-ref","ref-name":"main","snapshot-id":8,'
        '"type":"branch"}]}'
    )


def test_publish_without_expected_main_reads_the_recorded_base():
    calls = []

    def handler(request):
        calls.append((request.method, request.content.decode()))
        if request.method == "GET":
            return httpx.Response(
                200,
                json={
                    "metadata": {
                        "refs": {BRANCH: {"snapshot-id": 8, "type": "branch"}},
                        "properties": {"stardelt.wap.base." + BRANCH: "6"},
                    }
                },
            )
        return httpx.Response(200, json={})

    with client(handler) as http:
        wap.publish(http, BASE, TABLE, BRANCH)
    assert calls[1][0] == "POST"
    assert (
        '"requirements":[{"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":6}]'
        in calls[1][1]
    )


def test_a_branch_without_a_recorded_base_is_named():
    def handler(request):
        return httpx.Response(
            200,
            json={
                "metadata": {
                    "refs": {BRANCH: {"snapshot-id": 8, "type": "branch"}},
                    "properties": {},
                }
            },
        )

    with client(handler) as http, pytest.raises(WapError) as error:
        wap.publish(http, BASE, TABLE, BRANCH)
    assert str(error.value) == (
        "`gold.shop.t` has no recorded base for branch `audit_0123456789abcdef`: "
        "it was not created by a proposal run"
    )


def test_checked_snapshot_is_none_until_a_gate_records_one():
    assert wap.checked_snapshot({"properties": {}}, "audit_ab") is None
    assert (
        wap.checked_snapshot({"properties": {"stardelt.wap.checked.audit_ab": "8"}}, "audit_ab")
        == 8
    )


def test_record_checked_posts_the_property():
    catalog = FakeCatalog([(200, {})])
    wap.record_checked(catalog, BASE, TABLE, "audit_ab", 8)
    assert [call[0] for call in catalog.calls] == ["POST"]
    assert catalog.calls[0][2] == {
        "requirements": [],
        "updates": [
            {"action": "set-properties", "updates": {"stardelt.wap.checked.audit_ab": "8"}}
        ],
    }


def test_publish_refuses_a_branch_that_moved_after_its_checks():
    catalog = FakeCatalog(
        [
            (
                200,
                {
                    "metadata": {
                        "refs": {BRANCH: {"snapshot-id": 9, "type": "branch"}},
                        "properties": {f"stardelt.wap.checked.{BRANCH}": "8"},
                    }
                },
            )
        ]
    )
    with pytest.raises(WapError) as error:
        wap.publish(catalog, BASE, TABLE, BRANCH)
    assert str(error.value) == (
        "`gold.shop.t`: the audit branch moved after its checks passed "
        "(checked 8, branch is 9); rerun, and this run publishes nothing"
    )
    assert [call[0] for call in catalog.calls] == ["GET"]


def test_publish_publishes_the_checked_snapshot():
    catalog = FakeCatalog(
        [
            (
                200,
                {
                    "metadata": {
                        "refs": {BRANCH: {"snapshot-id": 8, "type": "branch"}},
                        "properties": {f"stardelt.wap.checked.{BRANCH}": "8"},
                    }
                },
            ),
            (200, {}),
        ]
    )
    wap.publish(catalog, BASE, TABLE, BRANCH, 6)
    assert catalog.calls[1][2]["updates"] == [
        {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 8, "type": "branch"}
    ]


def test_a_stale_assert_is_the_rerun_sentence():
    def handler(request):
        if request.method == "GET":
            return httpx.Response(200, json={"metadata": {"refs": {BRANCH: {"snapshot-id": 8}}}})
        return httpx.Response(409, json={"error": {"message": "conflict"}})

    with client(handler) as http, pytest.raises(WapError) as error:
        wap.publish(http, BASE, TABLE, BRANCH, 6)
    assert "main moved during the run" in str(error.value)


def test_a_refused_commit_shows_the_catalogs_sentence():
    def handler(request):
        return httpx.Response(422, json={"error": {"message": "missing field 'action'"}})

    with client(handler) as http, pytest.raises(WapError) as error:
        wap.commit(http, BASE, TABLE, [], [{"ref-name": BRANCH}])
    assert "missing field 'action'" in str(error.value)


def test_drop_branch_removes_the_ref_and_both_properties():
    seen = {}

    def handler(request):
        if request.method == "GET":
            return httpx.Response(
                200,
                json={
                    "metadata": {
                        "properties": {
                            f"stardelt.wap.base.{BRANCH}": "6",
                            f"stardelt.wap.checked.{BRANCH}": "8",
                        }
                    }
                },
            )
        seen["path"] = request.url.path
        seen["body"] = request.content.decode()
        return httpx.Response(200, json={})

    with client(handler) as http:
        wap.drop_branch(http, BASE, TABLE, BRANCH)
    assert seen["path"] == f"/catalog/v1/{PREFIX}/namespaces/shop/tables/t"
    assert seen["body"] == (
        '{"requirements":[],"updates":[{"action":"remove-snapshot-ref","ref-name":"%s"},'
        '{"action":"remove-properties","removals":["stardelt.wap.base.%s","stardelt.wap.checked.%s"]}]}'
        % (BRANCH, BRANCH, BRANCH)
    )


def test_drop_branch_leaves_a_pin_that_was_never_set_out():
    bodies = []

    def handler(request):
        if request.method == "GET":
            return httpx.Response(
                200, json={"metadata": {"properties": {f"stardelt.wap.base.{BRANCH}": "6"}}}
            )
        bodies.append(request.content.decode())
        return httpx.Response(200, json={})

    with client(handler) as http:
        wap.drop_branch(http, BASE, TABLE, BRANCH)
    assert bodies == [
        '{"requirements":[],"updates":[{"action":"remove-snapshot-ref","ref-name":"%s"},'
        '{"action":"remove-properties","removals":["stardelt.wap.base.%s"]}]}'
        % (BRANCH, BRANCH)
    ]
    assert f"stardelt.wap.checked.{BRANCH}" not in bodies[0]


class FakeCatalog:
    """A catalog that records every `(method, url, json)` and answers the script, in order."""

    def __init__(self, answers):
        self.answers = list(answers)
        self.calls = []

    def _answer(self, method, url, json=None):
        self.calls.append((method, url, json))
        status, body = self.answers.pop(0)
        return httpx.Response(status, json=body)

    def get(self, url):
        if "/catalog/v1/config" in url:
            return httpx.Response(200, json={"defaults": {"prefix": PREFIX}})
        return self._answer("GET", url)

    def post(self, url, json=None):
        return self._answer("POST", url, json)


def refs_answer(snapshot_id):
    return (200, {"metadata": {"refs": {"main": {"snapshot-id": snapshot_id}}}})


def approval_answer(main, branch_snapshot, base, checked=None):
    """The approval shape: both refs and the recorded base, one `metadata` GET."""
    properties = {f"stardelt.wap.base.{BRANCH}": str(base)}
    if checked is not None:
        properties[f"stardelt.wap.checked.{BRANCH}"] = str(checked)
    return (
        200,
        {
            "metadata": {
                "refs": {
                    "main": {"snapshot-id": main},
                    BRANCH: {"snapshot-id": branch_snapshot, "type": "branch"},
                },
                "properties": properties,
            }
        },
    )


def test_publish_all_reads_every_table_before_it_commits():
    catalog = FakeCatalog([approval_answer(10, 11, 10), approval_answer(25, 26, 20)])
    with pytest.raises(WapError) as error:
        wap.publish_all(catalog, BASE, ["gold.shop.t", "gold.shop.u"], BRANCH)
    assert str(error.value).startswith("`gold.shop.u`: main moved ")
    assert [call[0] for call in catalog.calls] == ["GET", "GET"]


def test_publish_all_refuses_a_moved_branch_before_any_commit():
    catalog = FakeCatalog(
        [
            approval_answer(10, 11, 10, checked=11),
            approval_answer(20, 21, 20, checked=19),
        ]
    )
    with pytest.raises(WapError) as error:
        wap.publish_all(catalog, BASE, ["gold.shop.t", "gold.shop.u"], BRANCH)
    assert str(error.value) == (
        "`gold.shop.u`: the audit branch moved after its checks passed "
        "(checked 19, branch is 21); rerun, and this run publishes nothing"
    )
    assert [call[0] for call in catalog.calls] == ["GET", "GET"]


def test_publish_all_publishes_every_table_and_drops_each_branch():
    catalog = FakeCatalog(
        [
            approval_answer(10, 11, 10),
            approval_answer(20, 21, 20),
            (200, {}),
            (200, {"metadata": {"properties": {f"stardelt.wap.base.{BRANCH}": "10"}}}),
            (200, {}),
            (200, {}),
            (200, {"metadata": {"properties": {f"stardelt.wap.base.{BRANCH}": "20"}}}),
            (200, {}),
        ]
    )
    wap.publish_all(catalog, BASE, ["gold.shop.t", "gold.shop.u"], BRANCH)
    assert [call[0] for call in catalog.calls] == [
        "GET",
        "GET",
        "POST",
        "GET",
        "POST",
        "POST",
        "GET",
        "POST",
    ]
    assert catalog.calls[2][2]["updates"] == [
        {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 11, "type": "branch"}
    ]
    assert catalog.calls[4][2]["updates"][0] == {
        "action": "remove-snapshot-ref",
        "ref-name": BRANCH,
    }


def test_orphaned_properties_names_only_keys_without_a_branch():
    properties = {
        "stardelt.wap.base.audit_live": "6",
        "stardelt.wap.checked.audit_live": "8",
        "stardelt.wap.base.audit_dead": "5",
        "stardelt.wap.checked.audit_dead": "7",
        "write.wap.enabled": "true",
        "other.key": "x",
    }
    refs = {
        "main": {"snapshot-id": 9},
        "audit_live": {"snapshot-id": 8, "type": "branch"},
    }
    assert wap.orphaned_properties(properties, refs) == [
        "stardelt.wap.base.audit_dead",
        "stardelt.wap.checked.audit_dead",
    ]


def test_prepare_sweeps_the_properties_of_an_expired_branch():
    bodies = []
    dead = ("stardelt.wap.base.audit_dead", "stardelt.wap.checked.audit_dead")
    live = ("stardelt.wap.base.audit_live", "stardelt.wap.checked.audit_live")
    metadata = {
        "refs": {
            "main": {"snapshot-id": 10},
            "audit_live": {"snapshot-id": 11, "type": "branch"},
        },
        "properties": {
            dead[0]: "4",
            dead[1]: "5",
            live[0]: "10",
            live[1]: "11",
            "write.wap.enabled": "true",
        },
    }

    def handler(request):
        if request.method == "GET":
            return httpx.Response(200, json={"metadata": metadata})
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json={})

    with client(handler) as http:
        main = wap.prepare(http, BASE, [TABLE], "audit_0123456789abcdef")
    assert main == {TABLE: 10}
    removals = [
        update
        for body in bodies
        for update in body["updates"]
        if update["action"] == "remove-properties"
    ]
    assert [update["removals"] for update in removals] == [list(dead)]
    assert [
        update
        for body in bodies
        for update in body["updates"]
        if update["action"] == "set-snapshot-ref"
    ] == [
        {
            "action": "set-snapshot-ref",
            "ref-name": "audit_0123456789abcdef",
            "snapshot-id": 10,
            "type": "branch",
            "max-ref-age-ms": wap.FAILED_BRANCH_TTL_MS,
        }
    ]


def test_prepare_creates_each_branch_from_main():
    catalog = FakeCatalog(
        [
            refs_answer(10),
            refs_answer(10),
            (200, {}),
            (200, {}),
            refs_answer(20),
            refs_answer(20),
            (200, {}),
            (200, {}),
        ]
    )
    main = wap.prepare(catalog, BASE, ["gold.shop.t", "gold.shop.u"], "audit_ab")
    assert main == {"gold.shop.t": 10, "gold.shop.u": 20}
    assert [call[0] for call in catalog.calls] == [
        "GET",
        "GET",
        "POST",
        "POST",
        "GET",
        "GET",
        "POST",
        "POST",
    ]
    for index, (name, snapshot) in enumerate((("t", 10), ("u", 20))):
        sweep, get, properties, branch = catalog.calls[index * 4 : index * 4 + 4]
        assert sweep[1] == f"{BASE}/catalog/v1/{PREFIX}/namespaces/shop/tables/{name}?snapshots=all"
        assert get[1] == f"{BASE}/catalog/v1/{PREFIX}/namespaces/shop/tables/{name}?snapshots=all"
        assert properties[2] == {
            "requirements": [],
            "updates": [{"action": "set-properties", "updates": {"write.wap.enabled": "true"}}],
        }
        assert branch[2]["updates"] == [
            {
                "action": "set-properties",
                "updates": {f"stardelt.wap.base.audit_ab": str(snapshot)},
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "audit_ab",
                "snapshot-id": snapshot,
                "type": "branch",
                "max-ref-age-ms": wap.FAILED_BRANCH_TTL_MS,
            },
        ]


def test_branch_snapshot_names_a_missing_branch():
    catalog = FakeCatalog([refs_answer(10)])
    with pytest.raises(WapError) as error:
        wap.branch_snapshot(catalog, BASE, TABLE, "audit_x")
    assert str(error.value) == "`gold.shop.t` has no branch `audit_x`"


def test_enable_branch_writes_posts_the_property():
    catalog = FakeCatalog([(200, {})])
    wap.enable_branch_writes(catalog, BASE, TABLE)
    (method, url, body) = catalog.calls[0]
    assert (method, url) == ("POST", f"{BASE}/catalog/v1/{PREFIX}/namespaces/shop/tables/t")
    assert body == {
        "requirements": [],
        "updates": [{"action": "set-properties", "updates": {"write.wap.enabled": "true"}}],
    }


def test_the_catalog_name_reaches_the_catalog_as_its_prefix():
    seen = []

    def handler(request):  # raw transport: this test wants to see the config GET too
        query = "?" + request.url.query.decode() if request.url.query else ""
        seen.append((request.method, request.url.path + query))
        if request.url.path == "/catalog/v1/config":
            return httpx.Response(200, json={"defaults": {"prefix": PREFIX}})
        return httpx.Response(200, json={})

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        wap.create_branch(http, BASE, TABLE, BRANCH, 7)
    assert seen[0] == ("GET", "/catalog/v1/config?warehouse=gold")
    assert seen[1] == ("POST", f"/catalog/v1/{PREFIX}/namespaces/shop/tables/t")


def test_a_warehouse_without_a_prefix_is_named():
    def handler(request):  # raw transport: `client()` would answer the config GET with a prefix
        return httpx.Response(200, json={})

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        with pytest.raises(WapError) as error:
            wap.main_snapshot(http, BASE, TABLE)
    assert "the catalog answered no prefix for warehouse `gold`" in str(error.value)


def test_a_base_url_that_ends_in_catalog_is_not_doubled():
    seen = {}

    def handler(request):  # raw transport: `client()` would answer the config GET itself
        seen["url"] = str(request.url)
        return httpx.Response(200, json={"defaults": {"prefix": PREFIX}})

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        assert wap.warehouse_prefix(http, "https://catalog.test/catalog/", "gold") == PREFIX
    assert seen["url"] == "https://catalog.test/catalog/v1/config?warehouse=gold"


def test_a_missing_warehouse_names_the_url_it_called():
    def handler(request):  # raw transport: `client()` would answer the config GET itself
        return httpx.Response(404, json={"error": {"message": "Warehouse not found"}})

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        with pytest.raises(WapError) as error:
            wap.warehouse_prefix(http, "https://catalog.test", "playground")
    assert "https://catalog.test/catalog/v1/config?warehouse=playground" in str(error.value)


def test_a_catalog_base_url_does_not_double_the_table_route():
    seen = []

    def handler(request):
        query = "?" + request.url.query.decode() if request.url.query else ""
        seen.append(request.url.path + query)
        if request.url.path == "/catalog/v1/config":
            return httpx.Response(200, json={"defaults": {"prefix": PREFIX}})
        return httpx.Response(200, json={"metadata": {"refs": {"main": {"snapshot-id": 7}}}})

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        assert wap.main_snapshot(http, "https://catalog.test/catalog", TABLE) == 7
    assert seen[0] == "/catalog/v1/config?warehouse=gold"
    assert seen[1] == f"/catalog/v1/{PREFIX}/namespaces/shop/tables/t?snapshots=all"
