# Changelog

One section per release, newest first; the `## v<version>` section is what `gh release create` publishes.

## v0.0.5

**Alpha.** What this release was checked with, on 2026-12-03:

- The lab runs it, and the release gate (`make -C platform verify-release`) passes.
- The nightly browser journey of the public demo passes, and `public-demo-check` is 33 of 33.
- A fresh cloud server installs it from these release files and comes up Ready: 28 of 28 components, and Nova, Trino, Keycloak, Airflow and Superset answer behind a trusted certificate.

Not yet checked: the fresh server's end-to-end journey (a query, a refused second group, a pipeline run), and an in-place upgrade from v0.0.4. The fresh-node check of the Lakekeeper health endpoint did not answer, so the run stopped before those steps. **Coming from v0.0.4, install fresh instead of upgrading in place.**

### Breaking

- `StreamApp.status.lastCheckpointAt` is gone: nothing wrote it, so no object and no page loses a value it had. The Streams page no longer shows a `Checkpoint` column and `GET /api/streams` no longer returns `last_checkpoint_at` (stardelt/stardelt#1979).
- `PlatformInstance.spec.pillars.batch` and `PlatformInstance.spec.pillars.ml` are gone: the two fields were accepted and installed nothing. Airflow is the `pipelines` pillar, and the ML pillar has no implementation yet (stardelt/stardelt#1844).

### Known limitations

- A Spark driver can delete any pod in the platform namespace. Every group's `SparkCluster` driver, and the batch and stream drivers of pipelines and streams, share one Role there with `pods: create, delete`, so a member who may run Spark code can stop platform services such as Nova, Keycloak or Trino by deleting their pods. It cannot read Secrets, exec into pods, or create a pod that runs as anything but the `spark-executor` ServiceAccount with the stardelt Spark image, and it cannot read another group's tables. The public demo cannot reach it (#2896). Spark drivers move to a namespace of their own in 0.0.7 (#1112).

## v0.0.4

### Breaking

- The Spark runtime is `spark-4.1-py3.13`; there is no alias for `spark-4.1-py3.11`, so a `SparkCluster` or `Pipeline` that names the old runtime is refused (`unknown runtime`) until it is edited (#558).
- The notebook image and the Spark workers run Python 3.13 (the notebook base is `quay.io/jupyter/scipy-notebook:2026-11-16`); a notebook that pinned 3.11-only wheels must be updated (#78's decision, delivered in stardelt/stardelt-platform#1776).
- The library is installed from the repository tag `v0.0.4`; the `python/v*` tags end with `python/v0.4.3`.

### Highlights

- The operator installs the platform: `PlatformInstance` + `Lakehouse`, and `operator/parity/steps.tsv` records every platform install step it covers (stardelt/stardelt-operator#6, stardelt/stardelt-operator#547).
- Nova: Pipelines (SQL, notebook, dbt), Runs with logs, Reports (`/reports/<namespace>/<pipeline>`), Notebooks with `viewers`, Lineage, Connections, Destinations, Compute (`SparkCluster`), Streams and Ask (stardelt/stardelt-nova#188, stardelt/stardelt-nova#240, stardelt/stardelt-nova#469, stardelt/stardelt-nova#772, stardelt/stardelt-nova#1007).
- Grants are enforced in the catalog: a `Catalog` declares `grants`, `access-sync` writes them to Lakekeeper, and Trino is the trusted engine, so `SECURITY DEFINER` views work (#486/#487).
- Storage credentials are vended: new catalogs carry `sts-enabled`, so a client gets a table-scoped, read-only credential instead of the platform key (#484, #490).
- Workloads can sign in with a Kubernetes ServiceAccount token (authentication only; grants decide) (#562/#538).
- dbt runs as a pipeline task (`kind: dbt`), with its own image (#10/#11/#112) and the demo's shop project.
- The public demo (`demo`/`demo`, group `visitors`) shows pipelines, a stream, a notebook report, a Connection, a destination and a sandboxed Spark (stardelt/stardelt-platform#904, #477).
- The CLI, the `stardelt` Python package and the MCP server ship as wheels next to `install.yaml`, `platform-minimal.yaml` and `versions.yaml` (#448).
- A fresh install starts: `trino-warehouses` is seeded with the warehouses the platform declares, so the coordinator no longer crash-loops until the first access-sync succeeds (#1615).
- The operator's catalog enforces permissions through the OpenFGA it deploys, instead of the Lakekeeper `allowall` authorizer (#1617).

### Upgrade

- This is the first release: there is nothing to upgrade from, and no data migration.
- From the next release on, a release upgrades the one before it (N−1); the `0.0.x` line makes no API-stability promise (see "Upgrade and versions" in the documentation).
