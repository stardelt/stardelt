"""Write-Audit-Publish on Iceberg branches (#114; shapes measured in #820)."""
from __future__ import annotations

import hashlib
import re

BRANCH_PREFIX = "audit_"
# A failed run keeps its branch for 7 days (#114 decision 5); a passed run drops it.
FAILED_BRANCH_TTL_MS = 7 * 24 * 60 * 60 * 1000
# A proposal waits for a person; the design gives it 14 days (#123).
PROPOSAL_BRANCH_TTL_MS = 14 * 24 * 60 * 60 * 1000
# Where a branch records the `main` snapshot it was cut from, so an approval days later can
# still assert that `main` has not moved (stardelt/stardelt#123): `stardelt.wap.base.<branch>`.
BASE_PROPERTY_PREFIX = "stardelt.wap.base."
# Where a passing quality gate records the branch snapshot it read, so publish cannot ship
# rows no check saw: `stardelt.wap.checked.<branch>` (#2868).
CHECKED_PROPERTY_PREFIX = "stardelt.wap.checked."
# The CRD's `writes` pattern: catalog.schema.table, three parts, no spaces or dots inside.
TABLE = re.compile(r"^[^ .]+[.][^ .]+[.][^ .]+$")


class WapError(RuntimeError):
    """The catalog refused a WAP commit; the message is the sentence the run shows."""


def branch_name(dag_id: str, run_id: str) -> str:
    """`audit_<16 hex of sha256("<dag id>/<run id>")>`: legal whatever the ids carry.

    The DAG id is part of the hash because Airflow's run ids are unique per DAG only:
    two pipelines scheduled at the same minute share `scheduled__<time>`, and two that
    write the same table must not share an audit branch (#2868).
    """
    return BRANCH_PREFIX + hashlib.sha256(f"{dag_id}/{run_id}".encode("utf-8")).hexdigest()[:16]


def resolve_table(sql: str, table: str, snapshot_id: int) -> str:
    """`${table}` becomes the Trino form #820 measured: `<table> FOR VERSION AS OF <id>`."""
    return sql.replace("${table}", f"{table} FOR VERSION AS OF {int(snapshot_id)}")


def table_parts(table: str) -> tuple[str, str, str]:
    """`gold.shop.t` -> (`gold`, `shop`, `t`), or `WapError` naming the value."""
    if not TABLE.match(table):
        raise WapError(f"`{table}` is not catalog.schema.table")
    catalog, schema, name = table.split(".")
    return catalog, schema, name


def catalog_base(base_url: str) -> str:
    """The Iceberg REST root: a base that ends in `/catalog` is the same root (#2696, #2699)."""
    base = base_url.rstrip("/")
    return base[: -len("/catalog")] if base.endswith("/catalog") else base


def warehouse_prefix(client, base_url: str, catalog: str) -> str:
    """The warehouse's Iceberg REST prefix, which is its id and not its name (#1007).

    Lakekeeper answers `{base}/catalog/v1/config?warehouse=<name>` with
    `{"defaults": {"prefix": "<warehouse id>"}}`; every table route takes that id.
    """
    base = catalog_base(base_url)
    url = f"{base}/catalog/v1/config?warehouse={catalog}"
    response = client.get(url)
    if response.status_code >= 400:
        raise WapError(
            f"the catalog could not resolve warehouse `{catalog}` ({response.status_code}) at {url}"
        )
    prefix = ((response.json() or {}).get("defaults") or {}).get("prefix")
    if not isinstance(prefix, str) or not prefix:
        raise WapError(f"the catalog answered no prefix for warehouse `{catalog}`")
    return prefix


def table_url(client, base_url: str, table: str) -> str:
    """The Iceberg REST path of one table: `{base}/catalog/v1/{prefix}/namespaces/{schema}/tables/{name}`."""
    catalog, schema, name = table_parts(table)
    prefix = warehouse_prefix(client, base_url, catalog)
    return f"{catalog_base(base_url)}/catalog/v1/{prefix}/namespaces/{schema}/tables/{name}"


def metadata(client, base_url: str, table: str) -> dict:
    """The table's `metadata` (one GET with `?snapshots=all`)."""
    url = table_url(client, base_url, table) + "?snapshots=all"
    response = client.get(url)
    if response.status_code >= 400:
        raise WapError(f"the catalog could not load `{table}` ({response.status_code}) at {url}")
    return response.json().get("metadata") or {}


def refs(client, base_url: str, table: str) -> dict:
    """The table's `metadata.refs` (one GET with `?snapshots=all`)."""
    return metadata(client, base_url, table).get("refs") or {}


def base_property(branch: str) -> str:
    """The table property that records the `main` snapshot a branch was cut from."""
    return BASE_PROPERTY_PREFIX + branch


def branch_base(meta: dict, table: str, branch: str) -> int:
    """The recorded `main` of `branch`, or a `WapError` when the branch has none."""
    recorded = (meta.get("properties") or {}).get(base_property(branch))
    if recorded is None:
        raise WapError(
            f"`{table}` has no recorded base for branch `{branch}`: "
            "it was not created by a proposal run"
        )
    return int(recorded)


def checked_property(branch: str) -> str:
    """The table property that records the branch snapshot the quality gate read."""
    return CHECKED_PROPERTY_PREFIX + branch


def checked_snapshot(meta: dict, branch: str) -> int | None:
    """The snapshot a gate recorded for `branch`, or `None` when it recorded none.

    Absent means no check used `${table}` (a multi-table pipeline, or a pipeline with no
    such check), so there is nothing to pin; `publish` then behaves as it did before.
    """
    recorded = (meta.get("properties") or {}).get(checked_property(branch))
    return None if recorded is None else int(recorded)


def record_checked(client, base_url: str, table: str, branch: str, snapshot_id: int) -> None:
    """Record the branch snapshot the gate read. A metadata-only commit: `main` does not move."""
    commit(
        client,
        base_url,
        table,
        [],
        [
            {
                "action": "set-properties",
                "updates": {checked_property(branch): str(int(snapshot_id))},
            }
        ],
    )


def create_branch(
    client,
    base_url: str,
    table: str,
    branch: str,
    snapshot_id: int,
    ttl_ms: int = FAILED_BRANCH_TTL_MS,
    base_main: int | None = None,
) -> None:
    """Point a new branch ref at `snapshot_id`; the TTL is the failed run's cleanup."""
    updates = []
    if base_main is not None:
        updates.append(
            {"action": "set-properties", "updates": {base_property(branch): str(int(base_main))}}
        )
    updates.append({
        "action": "set-snapshot-ref",
        "ref-name": branch,
        "snapshot-id": int(snapshot_id),
        "type": "branch",
        "max-ref-age-ms": ttl_ms,
    })
    commit(client, base_url, table, [], updates)


def main_snapshot(client, base_url: str, table: str) -> int:
    """The table's `main` snapshot id, or a `WapError` when the ref is missing."""
    main = (refs(client, base_url, table).get("main") or {}).get("snapshot-id")
    if main is None:
        raise WapError(f"`{table}` has no main branch")
    return int(main)


def branch_snapshot(client, base_url: str, table: str, branch: str) -> int:
    """The branch's current snapshot id, or a `WapError` naming the missing branch."""
    snapshot = (refs(client, base_url, table).get(branch) or {}).get("snapshot-id")
    if snapshot is None:
        raise WapError(f"`{table}` has no branch `{branch}`")
    return int(snapshot)


def enable_branch_writes(client, base_url: str, table: str) -> None:
    """`write.wap.enabled=true`: without it `spark.wap.branch` writes `main` silently (#820 Q1c)."""
    commit(
        client,
        base_url,
        table,
        [],
        [{"action": "set-properties", "updates": {"write.wap.enabled": "true"}}],
    )


def orphaned_properties(properties: dict, refs: dict) -> list[str]:
    """The `stardelt.wap.*` branch properties whose branch no longer exists."""
    orphans = []
    for key in properties:
        for prefix in (BASE_PROPERTY_PREFIX, CHECKED_PROPERTY_PREFIX):
            if key.startswith(prefix) and key[len(prefix):] not in refs:
                orphans.append(key)
    return sorted(orphans)


def sweep_properties(client, base_url: str, table: str) -> list[str]:
    """Remove recorded branch properties whose branch TTL expired; a metadata-only commit."""
    meta = metadata(client, base_url, table)
    orphans = orphaned_properties(meta.get("properties") or {}, meta.get("refs") or {})
    if orphans:
        commit(
            client,
            base_url,
            table,
            [],
            [{"action": "remove-properties", "removals": orphans}],
        )
    return orphans


def prepare(
    client,
    base_url: str,
    tables: list[str],
    branch: str,
    ttl_ms: int = FAILED_BRANCH_TTL_MS,
) -> dict[str, int]:
    """Create this run's audit branch on every written table, at that table's current `main`.

    Returns `{table: main snapshot id}`; the publish asserts each `main` is still at that value.
    A `set-properties` commit changes metadata only, so it does not move `main`'s snapshot.
    """
    main: dict[str, int] = {}
    for table in tables:
        sweep_properties(client, base_url, table)
        main[table] = main_snapshot(client, base_url, table)
        enable_branch_writes(client, base_url, table)
        create_branch(
            client, base_url, table, branch, main[table], ttl_ms=ttl_ms, base_main=main[table]
        )
    return main


def publish(
    client,
    base_url: str,
    table: str,
    branch: str,
    expected_main: int | None = None,
) -> None:
    """Move `main` to the branch's snapshot, only while `main` is still `expected_main`.

    The pin from `record_checked` is asserted when it exists.
    """
    meta = metadata(client, base_url, table)
    branch_snapshot = (meta.get("refs") or {}).get(branch, {}).get("snapshot-id")
    if branch_snapshot is None:
        raise WapError(f"`{table}` has no branch `{branch}` to publish")
    checked = checked_snapshot(meta, branch)
    if checked is not None and checked != int(branch_snapshot):
        raise WapError(
            f"`{table}`: the audit branch moved after its checks passed "
            f"(checked {checked}, branch is {branch_snapshot}); rerun, and this run "
            "publishes nothing"
        )
    if expected_main is None:
        expected_main = branch_base(meta, table, branch)
    commit(
        client,
        base_url,
        table,
        [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": int(expected_main)}],
        [{
            "action": "set-snapshot-ref",
            "ref-name": "main",
            "snapshot-id": int(branch_snapshot),
            "type": "branch",
        }],
    )


def publish_all(
    client,
    base_url: str,
    tables: list[str],
    branch: str,
    expected_main: dict[str, int] | None = None,
) -> None:
    """Publish every table or none: read each `main` and branch before the first commit.

    Every table is read before the first commit, so the common "another writer moved table 2"
    fails with no table published; a writer that moves one `main` after the read still fails
    that table and the message names what is already live.
    """
    planned: dict[str, tuple[int, int]] = {}
    for table in tables:
        meta = metadata(client, base_url, table)
        refs = meta.get("refs") or {}
        main = (refs.get("main") or {}).get("snapshot-id")
        if main is None:
            raise WapError(f"`{table}` has no main branch")
        if expected_main is not None and table in expected_main:
            expected = int(expected_main[table])
        else:
            expected = branch_base(meta, table, branch)
        if int(main) != expected:
            raise WapError(
                f"`{table}`: main moved since the audit branch was cut (expected {expected}, "
                f"main is {main}); rerun, and this run publishes nothing"
            )
        snapshot = (refs.get(branch) or {}).get("snapshot-id")
        if snapshot is None:
            raise WapError(f"`{table}` has no branch `{branch}` to publish")
        checked = checked_snapshot(meta, branch)
        if checked is not None and checked != int(snapshot):
            raise WapError(
                f"`{table}`: the audit branch moved after its checks passed "
                f"(checked {checked}, branch is {snapshot}); rerun, and this run "
                "publishes nothing"
            )
        planned[table] = (expected, int(snapshot))
    published: list[str] = []
    for table in tables:
        expected, snapshot = planned[table]
        try:
            commit(
                client,
                base_url,
                table,
                [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": expected}],
                [{
                    "action": "set-snapshot-ref",
                    "ref-name": "main",
                    "snapshot-id": snapshot,
                    "type": "branch",
                }],
            )
        except WapError as failure:
            raise WapError(
                f"{failure}; already published: {', '.join(published) or 'none'}"
            ) from failure
        published.append(table)
        drop_branch(client, base_url, table, branch)


def drop_branch(client, base_url: str, table: str, branch: str) -> None:
    """Delete the branch ref and the two properties a proposal records on the table."""
    meta = metadata(client, base_url, table)
    properties = meta.get("properties") or {}
    removals = [
        key
        for key in (base_property(branch), checked_property(branch))
        if key in properties
    ]
    updates = [{"action": "remove-snapshot-ref", "ref-name": branch}]
    if removals:
        updates.append({"action": "remove-properties", "removals": removals})
    commit(client, base_url, table, [], updates)


def commit(client, base_url: str, table: str, requirements: list, updates: list) -> dict:
    """One catalog commit; `409` is the "main moved" rerun sentence, any other 4xx the catalog's own."""
    response = client.post(
        table_url(client, base_url, table),
        json={"requirements": requirements, "updates": updates},
    )
    if response.status_code == 409:
        raise WapError(
            "main moved during the run: another writer committed while the audit branch was "
            "written; rerun, and this run publishes nothing"
        )
    if response.status_code >= 400:
        message = ""
        try:
            message = (response.json().get("error") or {}).get("message") or ""
        except ValueError:
            message = response.text[:200]
        raise WapError(f"the catalog refused the commit ({response.status_code}): {message}")
    return response.json()
