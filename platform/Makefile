# stardelt Platform — install/upgrade/uninstall against your current kube-context.
#
# Every target that changes a cluster first prints the kube-context it will act on
# (`_context`). Pin it with EXPECT_CONTEXT so a stale `kubectl config use-context`
# cannot send an install or uninstall to the wrong cluster:
#   EXPECT_CONTEXT=stardelt-dev make install-core
#
# Usage:
#   make install              # install all components into the stardelt namespace
#   NAMESPACE=mycluster make install
#   make pf                   # open port-forwards

NAMESPACE ?= stardelt
GHCR_SECRET ?= ghcr-creds
SECRET ?= $(GHCR_SECRET)

# Pinned chart versions
CNPG_VERSION       := 0.29.1
PLUGIN_BARMAN_CLOUD_VERSION := 0.9.0
SEAWEEDFS_VERSION  := 4.55.0
LAKEKEEPER_VERSION := 0.14.0
OPENFGA_VERSION    ?= 0.4.1
TRINO_VERSION      := 1.45.0
AIRFLOW_VERSION    := 1.22.0
KAFKA_BOOTSTRAP    ?=
RELOADER_VERSION   := 2.2.20
OPENBAO_VERSION    := 0.30.8
EXTERNAL_SECRETS_VERSION := 2.15.0
SUPERSET_VERSION   := 0.22.8
JUPYTERHUB_VERSION := 4.4.5
STRIMZI_VERSION    := 1.3.1
SPARK_OPERATOR_VERSION := 2.5.2

# Pinned image versions (no chart: plain manifests in manifests/keycloak.yaml).
# Mirrored in manifests/keycloak.yaml, chart/values.yaml
# (identity.keycloak.image.tag) and operator/crates/stardelt-operator/src/keycloak.rs (IMAGE);
# scripts/check-version-parity.sh checks all four.
KEYCLOAK_VERSION   := 26.8.2

# `--atomic`: a timed-out upgrade rolls back to its previous revision instead of leaving the
# release `pending-upgrade`, which refuses every later upgrade ("another operation is in
# progress"); measured three times on the dev cluster (airflow 91, jupyterhub 85,
# stardelt-operator 157 on 2026-11-22).
HELM_FLAGS := --namespace $(NAMESPACE) --create-namespace --wait --atomic --timeout 10m

# Lakekeeper only (#1384): the chart's opa sidecar is refused by a `restricted` namespace until
# scripts/lakekeeper-opa-security.sh patches it, so --wait would time out and --atomic would
# roll back before the patch. step-lakekeeper waits itself, after the patch.
HELM_FLAGS_NOWAIT := --namespace $(NAMESPACE) --create-namespace --timeout 10m

SUPERSET_IMAGE := ghcr.io/stardelt/superset:dev
JUPYTER_IMAGE  := ghcr.io/stardelt/jupyter-singleuser:dev


# The image tag the dev channel follows. `dev` moves on every merge; every merged
# commit also carries an immutable `sha-<short>`, which is what you deploy when you
# want a specific commit on the cluster rather than the newest one:
#   make dev-refresh APP=nova TAG=sha-1a2b3c4
TAG ?= dev
# `dev-refresh` leaves TAG empty unless the caller set it, so each app uses its own default
# tag in scripts/pin-image.sh (`dev` for Nova and the operator, `demo` for the Airflow loader).
REFRESH_TAG := $(if $(filter command line environment,$(origin TAG)),$(TAG),)

# SLIM=1 applies the small-node overrides in helm-values/slim/ (for cx33 / 8 GB).
TRINO_EXTRA := $(if $(filter 1,$(SLIM)),-f helm-values/slim/trino.yaml,)
# Query-log feed (stardelt-nova#116): Trino's event listener posts to Nova's internal port.
TRINO_QUERYLOG := -f helm-values/trino-query-log.yaml
# An extra `-f` for the identity branch of `make trino`, applied last. Empty in
# the normal case; `make catalog-enforce-rollback` passes
# helm-values/trino-identity-file-only.yaml, which keeps the file access control
# alone (the bridge off). The engine's principal stays the Keycloak `sub` in both
# states: the group file is written by access-sync by `sub` since platform#312, and
# there is no second writer to flip it.
TRINO_IDENTITY_OVERLAY ?=

# Extra `-f`/`--set` arguments for the umbrella chart, e.g.
#   make chart-template CHART_EXTRA="-f chart/values-slim.yaml"
CHART_EXTRA ?=

# 1 (default): members' notebook pods reach the public internet (manifests/notebook-public-egress.yaml).
# 0: `make install-notebooks` deletes that policy instead, so a notebook reaches only the platform.
NOTEBOOK_PUBLIC_EGRESS ?= 1

# Base domain for the platform IdP (install-identity): Keycloak at id.<BASE_DOMAIN>,
# client redirect URIs on the app subdomains. Same default as `dev-dns`.
BASE_DOMAIN ?= $(or $(INGRESS_HOST),alpha.dev.stardelt.io)

.PHONY: _context help deps lint install install-core install-notebooks install-spark install-spark-demo install-identity install-operator openfga trino catalogs upgrade uninstall build-superset-image push-superset-image build-jupyter-image push-jupyter-image pf pin pin-images dev-refresh dev-watch dev-status check-pins check-cnpg-pin verify-pins spike-superset-dashboards spike-pyiceberg-catalog-token verify-spark-guard verify-spark-group-write verify-spark-demo-sandbox verify-demo-visitor dev-up dev-down dev-dns dev-dns-down platform-config check-hub-config demo-inventory demo-inventory-check demo-notebook exit-status verify-product-path verify-product-path-create verify-usage perf-smoke verify-cli spike-trino-idle spike-trino-row-filters perf-compare verify-perf perf-pipelines perf-concurrency perf-spark perf-highwater perf-ingest perf-report migrate-metadata-db
.PHONY: chart-deps chart-template chart-install
.PHONY: verify-backups verify-backups-identity verify-backups-nova verify-backups-openfga verify-backups-all verify-restore verify-images verify-streaming verify-stream-path verify-compute verify-compute-egress verify-maintenance verify-cronjobs verify-cron-schedule verify-restarts verify-fresh-node verify-fresh-node-product e2e-fresh-node e2e-cleanup verify-backup-config verify-realm-admin verify-seaweedfs-ports verify-metrics verify-pod-security verify-pod-security-baseline verify-warehouse-scale verify-warehouse-autostop sync-realm-admin sync-realm-user-management
.PHONY: backups verify-pgdump offsite-backup export-recovery-secrets import-recovery-secrets
.PHONY: sync-oidc-clients verify-oidc-clients verify-mcp verify-trino-tls verify-trino-ports verify-superset-ports verify-airflow-openbao-ports verify-cnpg-ports verify-control-plane-ports verify-default-deny-ingress verify-trino-auth verify-trino-system-catalog verify-trino-graceful-shutdown sync-trino-group-sync-client sync-pipeline-runner-client sync-dev-client sync-mcp-client sync-mcp-exchange sync-catalog-audience openbao test-openbao-policies seaweedfs-admin
.PHONY: external-secrets verify-external-secrets eso-stores
.PHONY: perf-baseline

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*##' $(MAKEFILE_LIST) | \
	  awk 'BEGIN {FS = ":.*## "}; {printf "  \033[36m%-28s\033[0m %s\n", $$1, $$2}'

deps: ## Check required CLI tools
	@bash scripts/check-deps.sh

# Show which cluster a mutating target is about to act on; with EXPECT_CONTEXT set,
# refuse to continue unless the current kube-context matches it exactly.
EXPECT_CONTEXT ?=
_context:
	@command -v kubectl >/dev/null 2>&1 || { echo "kubectl not found (run 'make deps')" >&2; exit 1; }
	@ctx="$$(kubectl config current-context 2>/dev/null || true)"; \
	 [ -n "$$ctx" ] || { echo "no kubectl current-context: set KUBECONFIG or run 'kubectl config use-context'" >&2; exit 1; }; \
	 server="$$(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}' 2>/dev/null || true)"; \
	 echo "› kube-context: $$ctx ($$server)"; \
	 if [ -n "$(EXPECT_CONTEXT)" ] && [ "$$ctx" != "$(EXPECT_CONTEXT)" ]; then \
	   echo "refusing: current-context is '$$ctx' but EXPECT_CONTEXT is '$(EXPECT_CONTEXT)'" >&2; exit 1; \
	 fi; \
	 if git rev-parse --git-dir >/dev/null 2>&1 && git ls-remote --exit-code origin HEAD >/dev/null 2>&1; then \
	   git fetch -q origin 2>/dev/null || true; \
	   behind="$$(git rev-list --count HEAD..origin/main 2>/dev/null || echo 0)"; \
	   if [ "$$behind" -gt 0 ]; then \
	     echo "› warning: this checkout is $$behind commit(s) behind origin/main — 'git pull' before applying, or an older revision may strip live fields (#62)" >&2; \
	   fi; \
	 fi

lint: ## Syntax-check (bash -n) + ShellCheck the scripts under scripts/ and dev/
	@bash scripts/lint.sh

# The node's memory budget is the ceiling for every Spark size (platform#373): requests
# decide what still fits (at 99 % of allocatable a new request stays Pending), and the
# pods above their request are the ones the kubelet evicts first. Read-only, no cluster
# change: three kubectl calls and a table.
.PHONY: node-budget
node-budget: ## Memory requests, limits and use on the node, and the root filesystem's headroom
	@python3 scripts/node-budget.py

perf-baseline: ## Measure the Trino baseline on the dev node (manual)
	@python3 perf/baseline.py

# ---------------------------------------------------------------------------
# Backup guards (issue #59): a client-side `kubectl apply` from a stale checkout
# silently strips spec.backup from the live Cluster, which turns WAL archiving
# into a successful no-op — every operator-visible signal stays green while the
# bucket stops growing. verify-backup-config is the post-apply guard the install
# targets run; verify-backups is the full bucket-vs-database check, to run after
# any change to the backup path (a scheduled wrapper is future work on #59).
# ---------------------------------------------------------------------------
SKIP_OBJECTS    ?=
# The CloudNative-PG Cluster the guards read.
PG_CLUSTER      ?= lakekeeper-pg

verify-backup-config: _context ## Assert the live Cluster still declares spec.backup (post-apply guard)
	@NAMESPACE=$(NAMESPACE) CLUSTER=$(PG_CLUSTER) bash scripts/verify-backups.sh --config-only

verify-seaweedfs-ports: _context ## Only SeaweedFS reaches its unsigned ports (platform#1100)
	@NS=$(NAMESPACE) bash scripts/verify-seaweedfs-ports.sh

verify-metrics: _context ## Every metrics endpoint a scraper can reach answers Prometheus text (#607)
	@NS=$(NAMESPACE) bash scripts/verify-metrics.sh

# platform#131 step A: Nova's two annotations, the job's status.scale and the worker Deployment
# must agree. Read-only.
.PHONY: verify-warehouse-scale
verify-warehouse-scale: _context ## The three writers of a warehouse's scale state agree
	@NS=$(NAMESPACE) bash scripts/verify-warehouse-scale.sh

# #30 step A: every Ready class is temporarily set to autoStop=1m, the engine must reach 0 and
# come back through the wake annotation. Restores the classes; ~10 minutes.
verify-warehouse-autostop: _context ## The idle policy reaches 0 and wakes (patches the classes for ~10 minutes)
	@bash scripts/verify-warehouse-autostop.sh

# Every running pod passes `restricted`; the Kubernetes Pod Security floor has no exception.
verify-pod-security: _context ## Every running pod is admitted by a `restricted` Pod Security namespace (#1096)
	@NS=$(NAMESPACE) bash scripts/verify-pod-security.sh # the namespace enforces restricted (#1095)

verify-pod-security-baseline: _context ## Every running pod is admitted by a `baseline` Pod Security namespace (#1096)
	@NS=$(NAMESPACE) bash scripts/verify-pod-security.sh --level baseline \
	  --allow-namespace-level baseline   # a baseline probe of the same pods; the namespace enforces restricted (#1095)

verify-backups: _context ## Verify WAL archiving for real: config + the bucket covers every queued WAL segment + agreement with pg_stat_archiver. SKIP_OBJECTS=1 drops the S3 half
	@NAMESPACE=$(NAMESPACE) CLUSTER=$(PG_CLUSTER) SKIP_OBJECTS="$(SKIP_OBJECTS)" \
	  bash scripts/verify-backups.sh

verify-backups-nova: _context ## Verify WAL archiving for nova-pg (same checks as verify-backups, Nova's state store)
	@NAMESPACE=$(NAMESPACE) CLUSTER=nova-pg SKIP_OBJECTS="$(SKIP_OBJECTS)" \
	  bash scripts/verify-backups.sh

verify-backups-identity: _context ## Verify WAL archiving for keycloak-pg (same checks as verify-backups, identity database)
	@NAMESPACE=$(NAMESPACE) CLUSTER=keycloak-pg SKIP_OBJECTS="$(SKIP_OBJECTS)" \
	  bash scripts/verify-backups.sh

verify-backups-openfga: _context ## Verify WAL archiving for openfga-pg (same checks as verify-backups, the permission store)
	@NAMESPACE=$(NAMESPACE) CLUSTER=openfga-pg SKIP_OBJECTS="$(SKIP_OBJECTS)" \
	  bash scripts/verify-backups.sh

# ---------------------------------------------------------------------------
# pg_dump backups (platform#366): Superset and Airflow keep their state in
# Bitnami StatefulSets, which CloudNative-PG's spec.backup cannot cover. A
# CronJob dumps them into s3://backups/pgdump/<app>/ (14 days); verify-pgdump
# runs one, restores the object into a scratch database and compares the table
# count with the live one — the #59 principle, applied to a logical dump.
# ---------------------------------------------------------------------------
PG_DUMP ?= all
CONFIRM ?=

backups: _context ## Apply the pg_dump CronJobs for Superset and Airflow (verify-pgdump proves them)
	@kubectl apply -f manifests/pg-dump-backup.yaml
	@$(MAKE) --no-print-directory offsite-backup

verify-pgdump: _context ## Run the pg_dump CronJob(s) once, restore the dump into a scratch database, compare table counts. PG_DUMP=superset|airflow|all
	@NAMESPACE=$(NAMESPACE) PG_DUMP=$(PG_DUMP) bash scripts/verify-pgdump.sh

.PHONY: migrate-metadata-db
# APP defaults to all in the recipe only: a global APP ?= all would change
# `make pin`, `make dev-refresh` and `make dev-watch`, which use APP as "one app
# selected", while a target-specific default would override APP from the environment.
migrate-metadata-db: _context ## Move Superset/Airflow metadata from the Bitnami StatefulSets into the CNPG Clusters (manual, one-time cutover)
	@NAMESPACE='$(NAMESPACE)' APP='$(or $(APP),all)' CONFIRM='$(CONFIRM)' bash scripts/migrate-metadata-db.sh

# ---------------------------------------------------------------------------
# Off-cluster copy (platform#395, design platform#368): the rclone CronJob
# copies the three backup buckets (backups, lakehouse-backup, notebooks) to
# the operator's own S3 destination. Without Secret backup-offsite it applies,
# runs as a no-op and verify-backups-all reports it NOT CONFIGURED; see
# docs/backups.md.
# ---------------------------------------------------------------------------
offsite-backup: _context ## Apply the off-cluster copy CronJob (configure it with Secret backup-offsite; see docs/backups.md)
	@kubectl apply -f manifests/offsite-backup.yaml

# ---------------------------------------------------------------------------
# Coverage guard (platform#367): every PVC has a mechanism and a recent backup,
# or an accepted exception written down in the script. verify-pgdump and
# verify-backups* prove the mechanisms; this one answers "is anything missing?"
# It is a manual target (no schedule yet): run it after the nightly window.
# ---------------------------------------------------------------------------
MAX_AGE_HOURS ?= 36

verify-backups-all: _context ## Every PVC has a backup mechanism and a recent backup, or an accepted, ticketed exception (manual)
	@NAMESPACE=$(NAMESPACE) MAX_AGE_HOURS=$(MAX_AGE_HOURS) bash scripts/verify-backups-all.sh

verify-restore: _context ## Restore the catalog database from its backup into a scratch namespace, check it, delete it (manual)
	@NAMESPACE=$(NAMESPACE) bash scripts/verify-restore.sh

verify-images: _context ## Every pinned stardelt image is readable with the cluster's pull credential (manual)
	@NAMESPACE=$(NAMESPACE) SECRET=$(SECRET) bash scripts/verify-images.sh

verify-streaming: _context ## The broker, the Spark Operator's watch and every StreamApp are wired (manual)
	@NS=$(NAMESPACE) bash scripts/verify-streaming.sh

.PHONY: verify-stream-path
verify-stream-path: _context ## One Kafka message becomes one sink row, end to end (live; creates and removes its own stream)
	@NS=$(NAMESPACE) bash scripts/verify-stream-path.sh

verify-compute: _context ## The SparkCluster CRD, runtime catalogue, Nova RBAC and every cluster's reconcile state (manual)
	@NS=$(NAMESPACE) bash scripts/verify-compute.sh

verify-compute-egress: _context ## The compute namespace reaches only its allowed peers (#1112 slice 8)
	@NS=$(NAMESPACE) bash scripts/verify-compute-egress.sh

.PHONY: verify-spark-cluster
verify-spark-cluster: _context ## One SparkCluster up and down: identity, guards, the executor path and the catalog (manual)
	@NS=$(NAMESPACE) bash scripts/verify-spark-cluster.sh

.PHONY: verify-spark-namespace
verify-spark-namespace: _context ## No Spark driver Role is left in the platform namespace (#1112 slice 7)
	@NS=$(NAMESPACE) bash scripts/verify-spark-namespace.sh

.PHONY: verify-spark-driver-identity
verify-spark-driver-identity: _context ## Every group SparkCluster's driver ServiceAccount, its status identity and the catalog audience (#493, #1100, #1102)
	@NS=$(NAMESPACE) bash scripts/verify-spark-driver-identity.sh

.PHONY: verify-spark-group-read
verify-spark-group-read: _context ## A session on a group SparkCluster reads Iceberg as the group (#493, #1169)
	@NS=$(NAMESPACE) bash scripts/verify-spark-cluster-read.sh

.PHONY: verify-spark-group-write
verify-spark-group-write: _context ## A session on a group SparkCluster writes Iceberg as the group, then drops its scratch schema (#493)
	@NS=$(NAMESPACE) bash scripts/verify-spark-cluster-write.sh

.PHONY: verify-spark-pipeline
verify-spark-pipeline: _context ## One spark-pipeline task pod: run a graph as the demo principal, read the table back (manual; creates and drops a schema; CLUSTER defaults to GROUP (demo) and names a cluster whose owner group is GROUP)
	@NAMESPACE=$(NAMESPACE) CLUSTER=$(CLUSTER) bash scripts/verify-spark-pipeline.sh

.PHONY: verify-wap
verify-wap: _context ## A publish: wap run publishes on a passing check and publishes nothing on a failing one (#114)
	@NS=$(NAMESPACE) bash scripts/verify-wap.sh

verify-spark-guard: _context ## The Spark Connect driver may create executor pods only (platform#1096)
	@NS=$(NAMESPACE) bash scripts/verify-spark-pod-guard.sh

.PHONY: verify-spark-no-platform-key
verify-spark-no-platform-key: _context ## The platform storage key is absent from the shared Spark server's driver, executors, user code and executor admission (#75; FAIL until the removal slice)
	@NS=$(NAMESPACE) bash scripts/verify-spark-no-platform-key.sh

.PHONY: verify-spark-janitor
verify-spark-janitor: _context ## The janitor's dry run keeps the map a live Spark driver created (JANITOR_DRY_RUN=1, max age 1s)
	@NS=$(NAMESPACE) bash scripts/verify-spark-janitor.sh

.PHONY: verify-spark-demo-sandbox
verify-spark-demo-sandbox: _context ## The demo Spark sandbox: restricted PSS, no token, no internet, data plane reachable
	@NS=$(NAMESPACE) bash scripts/verify-spark-demo-sandbox.sh

.PHONY: verify-spark-demo-query
verify-spark-demo-query: _context ## One session through the demo Spark sandbox: range(10) = 10 from a visitor-labelled client pod
	@bash scripts/verify-spark-demo-query.sh

.PHONY: verify-spark-demo-security
verify-spark-demo-security: _context ## The demo sandbox's containment: no non-granted catalog, no storage, no token, no internet (manual; starts one pod)
	@NS=$(NAMESPACE) DEMO_NS=stardelt-demo-spark bash scripts/verify-spark-demo-security.sh

.PHONY: verify-demo-visitor
verify-demo-visitor: _context ## The public demo as a visitor: no leak, the dbt pipeline visible, the sandbox running (read-only requests)
	@NOVA=$(STARDELT_NOVA_URL) ISSUER=$(ISSUER) bash scripts/verify-demo-visitor.sh

.PHONY: verify-product-path
verify-product-path: _context ## The visitor's whole path as `demo`: search, table metadata, a statement and its rows, the query log (read-only)
	@NOVA=$(STARDELT_NOVA_URL) ISSUER=$(ISSUER) bash scripts/verify-product-path.sh

.PHONY: verify-product-path-create
verify-product-path-create: _context ## The product-path test's create half as `product-path`: create, schedule, run, log, delete
	@NOVA=$(STARDELT_NOVA_URL) ISSUER=$(ISSUER) bash scripts/verify-product-path.sh --create

.PHONY: verify-access-requests
verify-access-requests: _context ## The visitor's access-request API: create, read, withdraw and the three refusals (#489)
	@NOVA=$(STARDELT_NOVA_URL) ISSUER=$(ISSUER) bash scripts/verify-access-requests.sh

.PHONY: verify-table-health
verify-table-health: _context ## The freshness promise round-trips as the visitor (#402)
	@NOVA=$(STARDELT_NOVA_URL) ISSUER=$(ISSUER) bash scripts/verify-table-health.sh

.PHONY: verify-usage
verify-usage: _context ## The usage answer adds up by group, states the estimate, and refuses scope=all to a visitor
	@NOVA=$(STARDELT_NOVA_URL) ISSUER=$(ISSUER) bash scripts/verify-usage.sh

.PHONY: perf-smoke
perf-smoke: _context ## The interactive path's latency as the visitor: five statements, p50/p95, one JSON (#53)
	@NOVA=$(STARDELT_NOVA_URL) ISSUER=$(ISSUER) bash scripts/perf-smoke.sh

.PHONY: perf-compare
perf-compare: _context ## Compare the latest perf-smoke run with perf/perf-baseline.json (#53)
	@python3 perf/compare.py

.PHONY: perf-pipelines
perf-pipelines: _context ## N pipeline runs at once: start-to-finish p50/p95 as one person (#53)
	@python3 perf/pipelines.py

.PHONY: perf-concurrency
perf-concurrency: _context ## N statements in flight through Nova as the visitor: p50/p95 per level (#53)
	@python3 perf/concurrency.py

.PHONY: perf-ingest
perf-ingest: _context ## Rows per second into Iceberg as demo: the Sizing page's ingest column (#53)
	@python3 perf/ingest.py

.PHONY: perf-spark
perf-spark: _context ## One Spark Connect workload: session, aggregate, shuffle, join, write (#53)
	@bash perf/spark.sh

.PHONY: perf-highwater
perf-highwater: _context ## Peak CPU/memory per pod while one pipeline run executes (#53)
	@python3 perf/highwater.py -- python3 perf/pipelines.py

.PHONY: verify-perf
verify-perf: _context ## The interactive path's latency as the visitor, against the committed baseline (#53)
	@bash scripts/perf-smoke.sh && PERF_STRICT=1 python3 perf/compare.py

.PHONY: perf-report
perf-report: _context ## One table per perf workload, newest run of each (#53)
	@python3 perf/report.py

.PHONY: verify-cli
verify-cli: _context ## The shipped CLI as the visitor: whoami, a query, the bundle, the skill, the history
	@NOVA=$(STARDELT_NOVA_URL) ISSUER=$(ISSUER) bash scripts/verify-cli.sh # the shipped CLI as demo

.PHONY: verify-evals
verify-evals: _context ## Evals end to end as the visitor: a value eval is stored, judged pass and fail, scoped, and deleted
	@NOVA=$(STARDELT_NOVA_URL) ISSUER=$(ISSUER) bash scripts/verify-evals.sh

.PHONY: verify-ask
verify-ask: _context ## Ask answers end to end: a stub ModelEndpoint is probed Ready, and one question comes back as checked SQL
	@NAMESPACE=$(NAMESPACE) bash scripts/verify-ask.sh

.PHONY: verify-pipeline-validate
verify-pipeline-validate: _context ## The validate route accepts, refuses with the named rule, and writes nothing
	@NOVA=$(STARDELT_NOVA_URL) ISSUER=$(ISSUER) bash scripts/verify-pipeline-validate.sh

verify-maintenance: _context ## Every Catalog's maint-<catalog> CronJob, its staggered schedule and its principal (manual)
	@NS=$(NAMESPACE) bash scripts/verify-maintenance.sh

verify-cronjobs: _context ## The newest Job of every CronJob succeeded or is running (the janitor's/ddns's silent failures)
	@NAMESPACE=$(NAMESPACE) bash scripts/verify-cronjobs.sh

verify-cron-schedule: _context ## Every CronJob fired at least once within its own schedule (a stop after a success)
	@NAMESPACE=$(NAMESPACE) bash scripts/verify-cronjobs.sh --max-age

.PHONY: verify-pod-leftovers clean-failed-pods
verify-pod-leftovers: _context ## No Failed pod older than an hour (unless its CronJob succeeded since) and every CNPG cluster healthy (stardelt/stardelt#2446, #2601)
	@NAMESPACE=$(NAMESPACE) bash scripts/verify-pod-leftovers.sh

clean-failed-pods: _context ## Delete the Failed/Evicted pod objects an eviction left behind (stardelt/stardelt#2446)
	@NAMESPACE=$(NAMESPACE) bash scripts/clean-failed-pods.sh $(if $(DRY_RUN),--dry-run,)

verify-airflow-actions: _context ## Prove Nova's Airflow service user can run, pause and resume a pipeline
	@bash scripts/verify-airflow-actions.sh

.PHONY: verify-airflow-runs
verify-airflow-runs: _context ## Every unpaused DAG's newest run: state, age, and a failure names the DAG
	@NS=$(NAMESPACE) bash scripts/verify-airflow-runs.sh

.PHONY: rotate-airflow-jwt verify-airflow-jwt
rotate-airflow-jwt: _context ## Rotate the Airflow JWT secret and roll both consumers together
	@NS=$(NAMESPACE) bash scripts/rotate-airflow-jwt.sh

verify-airflow-jwt: _context ## The Airflow api-server and scheduler hold the Secret's JWT key
	@NS=$(NAMESPACE) bash scripts/verify-airflow-jwt.sh

.PHONY: verify-pegelonline
verify-pegelonline: _context ## The PEGELONLINE example live: the applied Pipeline, its three checks, the view (#1995)
	@NS=$(NAMESPACE) bash scripts/verify-pegelonline.sh

# The operator's image carries its API and Helm applies chart/crds/ on `helm install` only.
# `pin-image.sh` and `install-operator` apply the CRDs; this proves the live schema is the
# checkout's, so a merge that moved the binary but not the schema cannot pass silently
# (operator#386 on 2026-11-08: the live platforminstances CRD had no clusterOperation).
.PHONY: verify-crds
verify-crds: _context ## The live CRD schemas match the operator checkout (needs ../operator)
	@OPERATOR_DIR=$(OPERATOR_DIR) bash scripts/verify-crds.sh

.PHONY: verify-pins
verify-pins: _context ## The live Deployment images match the checked-in pins
	@bash scripts/verify-pins.sh

.PHONY: spike-trino-idle
spike-trino-idle: _context ## What a query does while no Trino worker runs (#30 step A)
	bash scripts/spike-trino-idle-workers.sh

.PHONY: spike-trino-row-filters
spike-trino-row-filters: _context ## Can the Trino OPA plugin apply row filters and column masks (#1485, #50)
	@bash scripts/spike-trino-row-filters.sh

.PHONY: spike-materialized-views
spike-materialized-views: _context ## Can Trino create, refresh and query a materialized view on the Iceberg catalog? (#32)
	@bash scripts/spike-materialized-views.sh

.PHONY: spike-refresh-table
spike-refresh-table: _context ## A scheduled CREATE OR REPLACE / DELETE + INSERT refresh: its cost, atomicity and grants (#32)
	@bash scripts/spike-refresh-table.sh

.PHONY: spike-point-in-time-join
spike-point-in-time-join: _context ## Does Trino 484 join features as of each event, and what does it cost? (#41)
	@bash scripts/spike-point-in-time-join.sh

.PHONY: spike-superset-dashboards
spike-superset-dashboards: _context ## Measure Superset's dashboard export/import API (#115)
	@bash scripts/spike-superset-dashboards.sh

.PHONY: spike-pyiceberg-catalog-token
spike-pyiceberg-catalog-token: _context ## Measure PyIceberg with the projected catalog token (#492)
	@NS=$(NAMESPACE) bash scripts/spike-pyiceberg-catalog-token.sh

.PHONY: spike-laptop-catalog
spike-laptop-catalog: _context ## A laptop client signs in to the Iceberg REST catalog, reads and appends, and is refused without a grant (#77)
	@NS=$(NAMESPACE) bash scripts/spike-laptop-catalog.sh

.PHONY: spike-delta-migration
spike-delta-migration: _context ## Can Trino read a Delta table in place and iceberg-delta-lake snapshot it into Iceberg (#81)
	@NS=$(NAMESPACE) bash scripts/spike-delta-migration.sh

.PHONY: spike-external-catalog
spike-external-catalog: _context ## Can Trino and Spark read a remote Iceberg REST catalog while writes are refused (#71)
	@NS=$(NAMESPACE) bash scripts/spike-external-catalog.sh

.PHONY: spike-delta-sharing
spike-delta-sharing: _context ## Can a standard Delta Sharing client read one Iceberg table from a hand-written server (#49)
	@NS=$(NAMESPACE) bash scripts/spike-delta-sharing.sh

# #492 question 2: which credential a notebook/dbt task pod still needs. Creates one pod,
# prints the rows it can take, deletes it. The standing rollout permission covers this.
# Q1 needs the Connect ingress and Q5 the catalog ingress, so a full answer is two runs:
# `LABELS=component=worker,release=airflow,stardelt.io/spike=task-pod-catalog-token` for Q5.
.PHONY: spike-task-pod-catalog-token
spike-task-pod-catalog-token: _context ## Measure which credential a notebook/dbt task pod needs (#492)
	@NS=$(NAMESPACE) bash scripts/spike-task-pod-catalog-token.sh

.PHONY: spike-superset-nova-identity
spike-superset-nova-identity: _context ## Which Superset user Nova acts as, and where its password lives (#115)
	@bash scripts/spike-superset-nova-identity.sh

.PHONY: spike-airflow-assets
spike-airflow-assets: _context ## Airflow 3.2 assets: all/any schedules and an event posted as Nova's user (#66)
	@NS=$(NAMESPACE) bash scripts/spike-airflow-assets.sh

.PHONY: spike-airflow-backfill
spike-airflow-backfill: _context ## Airflow 3's backfill API and a missed schedule under catchup=False (#117)
	@NS=$(NAMESPACE) bash scripts/spike-airflow-backfill.sh

.PHONY: spike-mlflow-auth
spike-mlflow-auth: _context ## MLflow's sign-in options: basic auth, and the OIDC plugin against the realm (#40)
	@bash scripts/spike-mlflow-auth.sh

# verify-pins proves the live Nova image digest is the pin; this proves the document inside that
# image is the one nova/openapi/nova.json carries at the commit the pin names (#951, #95).
.PHONY: verify-contract
verify-contract: _context ## The live Nova contract matches nova/openapi/nova.json at the pinned commit
	@bash scripts/verify-contract.sh

.PHONY: verify-s3-sts
verify-s3-sts: _context ## The gateway speaks STS: identity put, an AssumeRole session at one table prefix, a sibling prefix refused
	@NS=$(NAMESPACE) bash scripts/verify-s3-sts.sh

.PHONY: verify-storage-capacity
verify-storage-capacity: _context ## The volume budget: a free slot for a new bucket, and no collection verify-s3-sts leaked (#1354)
	@NS=$(NAMESPACE) bash scripts/verify-storage-capacity.sh

# A collection is one bucket's volumes (7 slots each). `make verify-s3-sts` deletes its bucket but
# not its collection, so every run leaves `sts-verify-<digits>` behind; the volume server forgets
# nothing (#1350). This is the reclaim: the collection list comes from the check above, so the
# table it prints and the deletions cannot drift apart.
.PHONY: reclaim-sts-collections
reclaim-sts-collections: _context ## Delete the sts-verify collections verify-s3-sts leaked, then re-measure (deletes volumes; needs YES=1)
	@[ "$${YES:-}" = 1 ] || { echo "✗ this deletes volumes; run: YES=1 make reclaim-sts-collections" >&2; exit 1; }
	@leaked="$$(NS=$(NAMESPACE) bash scripts/verify-storage-capacity.sh --list-leaked)"; \
	if [ -z "$$leaked" ]; then echo "› no leaked sts-verify collection"; exit 0; fi; \
	before="$$(NS=$(NAMESPACE) bash scripts/verify-storage-capacity.sh 2>&1 | head -n 1)"; \
	echo "› before: $${before#✗ }"; \
	reclaimed=""; n=0; \
	for name in $$leaked; do \
	  printf 'lock\ncollection.delete -collection %s -apply\nunlock\n' "$$name" | \
	    kubectl -n $(NAMESPACE) exec -i seaweedfs-master-0 -- /usr/bin/weed shell -master=localhost:9333 >/dev/null || exit 1; \
	  reclaimed="$${reclaimed:+$$reclaimed, }$$name"; n=$$((n + 1)); \
	done; \
	echo "› reclaimed $$reclaimed ($$n collections)"; \
	NS=$(NAMESPACE) bash scripts/verify-storage-capacity.sh

.PHONY: verify-restarts
verify-restarts: _context ## Restart counts of the restart-prone Deployments (read-only; a not-Ready pod fails)
	@NS=$(NAMESPACE) bash scripts/verify-restarts.sh

.PHONY: verify-fresh-node
verify-fresh-node: _context ## The operator install is up: instance Ready, Pod Security floor, Deployments, ports (the upgrade/delete phases are run directly)
	@NAMESPACE=$(NAMESPACE) bash scripts/verify-fresh-node.sh

.PHONY: verify-fresh-node-product
verify-fresh-node-product: _context ## The readiness checks plus Airflow, Superset, Lakekeeper and Nova's sign-in page (run directly after a fresh node: it needs the port-forwards)
	@NAMESPACE=$(NAMESPACE) bash scripts/verify-fresh-node.sh product

.PHONY: e2e-fresh-node e2e-cleanup
e2e-fresh-node: _context ## One throwaway Hetzner server: fresh node, operator install, verify, deleted again (needs YES=1, FRESH_DOMAIN=<domain>; RELEASE_DIR=<release folder> installs its install.yaml + platform-minimal.yaml instead of the checkout; UPGRADE_FROM=<previous release folder> installs that release first, then upgrades to RELEASE_DIR in place)
	@if [ '$(YES)' != 1 ] && [ '$(DRY_RUN)' != 1 ]; then echo "would create one throwaway Hetzner server (cpx42), verify it and delete it — re-run with YES=1 FRESH_DOMAIN=<domain>"; exit 1; fi
	@YES=1 FRESH_DOMAIN='$(FRESH_DOMAIN)' DRY_RUN='$(DRY_RUN)' FRESH_NODE_TYPE='$(FRESH_NODE_TYPE)' RELEASE_DIR='$(RELEASE_DIR)' UPGRADE_FROM='$(UPGRADE_FROM)' bash scripts/e2e-fresh-node.sh up

e2e-cleanup: ## Delete every stardelt-fresh-* server this checkout started (safe to re-run)
	@bash scripts/e2e-fresh-node.sh down

.PHONY: check-spark-runtimes-live
check-spark-runtimes-live: _context ## The live Spark runtime catalogue matches chart/files/spark-runtimes.json
	@NAMESPACE=$(NAMESPACE) bash scripts/check-spark-runtimes.sh --live

.PHONY: verify-operator-values verify-operator-quiet
verify-operator-values: _context ## The running operator carries the golden values the pins were merged with
	@bash scripts/verify-operator-values.sh

.PHONY: verify-superset-nova-identity
verify-superset-nova-identity: _context ## The Superset user Nova acts as: the Secret, its role and one real export (#115)
	@NS=$(NAMESPACE) bash scripts/verify-superset-nova-identity.sh

verify-operator-quiet: _context ## The operator is quiet on an idle cluster: no status write, <2 reconciles per object, <50 m CPU, <50 KB/s (#274 rule 7)
	@NS=$(NAMESPACE) bash scripts/verify-operator-quiet.sh

.PHONY: verify-connections
verify-connections: _context ## The live connection path is wired (CRD field, reader Role, loader image)
	@bash scripts/verify-connections.sh

# ---------------------------------------------------------------------------
# Recovery keys (platform#396, design platform#368): a database backup is
# useless without the keys that encrypted what is inside it, and those keys
# exist only as Secrets in the cluster's own datastore. export writes them to
# one encrypted file OUTSIDE this repository (the default is the operator's home
# directory; the script refuses a path inside the work tree); import puts them
# back, first, before the databases and the object store. See docs/backups.md
# → "Recovery keys".
# ---------------------------------------------------------------------------
FILE ?= $(HOME)/stardelt-recovery-secrets.enc

export-recovery-secrets: _context ## Write the keys that make backups readable to an encrypted file (FILE=..., RECOVERY_PASSPHRASE in the environment)
	@NAMESPACE=$(NAMESPACE) FORCE=$(FORCE) bash scripts/recovery-secrets.sh export "$(FILE)"

import-recovery-secrets: _context ## Restore the recovery keys from the encrypted file (FILE=..., CHECK=1 decrypts and lists the names only)
	@NAMESPACE=$(NAMESPACE) bash scripts/recovery-secrets.sh import $(if $(filter 1,$(CHECK)),--check,) "$(FILE)"

# ---------------------------------------------------------------------------
# Helm repo setup
# ---------------------------------------------------------------------------
.PHONY: _helm-repos
_helm-repos:
	@echo "› adding helm repos"
	@helm repo add cnpg           https://cloudnative-pg.github.io/charts           2>/dev/null || true
	@helm repo add seaweedfs      https://seaweedfs.github.io/seaweedfs/helm         2>/dev/null || true
	@helm repo add lakekeeper     https://lakekeeper.github.io/lakekeeper-charts/   2>/dev/null || true
	@helm repo add openfga        https://openfga.github.io/helm-charts              2>/dev/null || true
	@helm repo add trino          https://trinodb.github.io/charts                   2>/dev/null || true
	@helm repo add apache-airflow https://airflow.apache.org                         2>/dev/null || true
	@helm repo add superset       https://apache.github.io/superset                  2>/dev/null || true
	@helm repo add jupyterhub     https://jupyterhub.github.io/helm-chart/           2>/dev/null || true
	@helm repo add stakater       https://stakater.github.io/stakater-charts         2>/dev/null || true
	@helm repo add openbao        https://openbao.github.io/openbao-helm            2>/dev/null || true
	@helm repo add external-secrets https://charts.external-secrets.io             2>/dev/null || true
	@helm repo add strimzi        https://strimzi.io/charts/                        2>/dev/null || true
	@helm repo add spark-operator  https://kubeflow.github.io/spark-operator    2>/dev/null || true
	@helm repo update

# ---------------------------------------------------------------------------
# Nova's base domain. Nova builds every app deep-link and both *embedded* apps
# (Dashboards = Superset, Notebooks = JupyterHub) from `NOVA_BASE_DOMAIN`. With
# no base domain `/api/apps/links` and `/api/embeds` answer with empty URLs and
# both pages show an empty state — a fresh cluster looked "not set up" while
# Superset and JupyterHub were healthy. The value lives in a ConfigMap, not
# inline, because re-applying nova-deployment.yaml would otherwise wipe it; the
# umbrella chart passes platform.baseDomain straight to Nova instead.
# ---------------------------------------------------------------------------
platform-config: _context ## Converge ConfigMap stardelt-platform-config (Nova's base domain)
	@desired="$(BASE_DOMAIN)"; \
	current="$$(kubectl -n $(NAMESPACE) get configmap stardelt-platform-config -o jsonpath='{.data.baseDomain}' 2>/dev/null || true)"; \
	if [ "$$current" = "$$desired" ]; then \
	  echo "› stardelt-platform-config: baseDomain=$$desired (unchanged)"; \
	else \
	  kubectl -n $(NAMESPACE) create configmap stardelt-platform-config \
	    --from-literal=baseDomain="$$desired" --dry-run=client -o yaml | kubectl apply -f - >/dev/null; \
	  echo "› stardelt-platform-config: baseDomain=$$desired"; \
	  if kubectl -n $(NAMESPACE) get deploy nova >/dev/null 2>&1; then \
	    echo "  › restarting Nova so it reads the new value"; \
	    kubectl -n $(NAMESPACE) rollout restart deploy/nova >/dev/null; \
	  fi; \
	fi

# ---------------------------------------------------------------------------
# Install
# ---------------------------------------------------------------------------
install: step-preflight ## Install all stardelt components (idempotent)
	@$(MAKE) --no-print-directory step-namespace
	@$(MAKE) --no-print-directory step-reloader
	@$(MAKE) --no-print-directory step-cnpg
	@$(MAKE) --no-print-directory step-barman-cloud-plugin
	@$(MAKE) --no-print-directory step-cnpg-cluster
	@$(MAKE) --no-print-directory step-storage
	@$(MAKE) --no-print-directory step-openfga
	@$(MAKE) --no-print-directory step-catalog-clients
	@$(MAKE) --no-print-directory step-lakekeeper
	@$(MAKE) --no-print-directory step-trino
	@$(MAKE) --no-print-directory step-app-secrets
	@$(MAKE) --no-print-directory step-airflow
	@$(MAKE) --no-print-directory step-superset
	@$(MAKE) --no-print-directory step-pgdump
	@$(MAKE) --no-print-directory step-nova
	@echo "› Default-deny ingress NetworkPolicy: manifests/default-deny-ingress-network-policy.yaml"
	@kubectl apply -f manifests/default-deny-ingress-network-policy.yaml
	@$(MAKE) --no-print-directory step-pins
	@echo ""
	@echo "stardelt installed. Run 'make pf' to open port-forwards."

# ---------------------------------------------------------------------------
# The steps of `make install` and of `scripts/platform.sh` (platform#422).
#
# Every step is a target of its own, so the platform flow can name the step that
# broke, say what it does, how to undo it and what to look at. `make install`
# and `scripts/platform.sh install` call the same targets in the same order, so
# a step has exactly one implementation and one order.
#
# The steps are idempotent: each converges the live state to what this
# repository declares and leaves it alone when it is already there.
# ---------------------------------------------------------------------------
.PHONY: step-preflight step-namespace step-reloader step-cnpg step-barman-cloud-plugin step-cnpg-cluster step-s3-secrets roll-cnpg-image
.PHONY: step-storage step-openfga step-catalog-clients step-lakekeeper step-access-sync
.PHONY: step-trino step-app-secrets step-airflow step-superset step-pgdump step-nova
.PHONY: step-apps step-pins step-verify

step-preflight: deps _context _helm-repos ## Tools, the kube-context and the Helm repos

step-namespace: _context ## The namespace's Pod Security labels: restricted enforced, restricted warned and audited (#1096)
	@echo "› Namespace: Pod Security restricted enforced, restricted warned and audited"
	@sed "s/^  name: stardelt$$/  name: $(NAMESPACE)/" manifests/namespace.yaml | kubectl apply -f -

step-reloader: ## Reloader: restarts a workload when a credential it reads changes
	@echo "› Reloader (restarts workloads when a credential they read changes)"
	@echo "› Control-plane ingress policies: manifests/control-plane-network-policy.yaml"
	@kubectl apply -f manifests/control-plane-network-policy.yaml
	@helm upgrade --install reloader stakater/reloader --version $(RELOADER_VERSION) $(HELM_FLAGS) -f helm-values/reloader.yaml

step-cnpg: ## The CloudNative-PG operator (the Postgres clusters need it)
	@echo "› CloudNative-PG operator"
	@echo "› Control-plane ingress policies: manifests/control-plane-network-policy.yaml"
	@kubectl apply -f manifests/control-plane-network-policy.yaml
	@helm upgrade --install cnpg cnpg/cloudnative-pg \
	  --version $(CNPG_VERSION) \
	  $(HELM_FLAGS) -f helm-values/cnpg.yaml

step-barman-cloud-plugin: ## The barman-cloud CNPG plugin and the six ObjectStores (platform#192)
	@echo "› CloudNativePG barman-cloud plugin"
	@echo "› Control-plane ingress policies: manifests/control-plane-network-policy.yaml"
	@kubectl apply -f manifests/control-plane-network-policy.yaml
	@helm upgrade --install barman-cloud cnpg/plugin-barman-cloud \
	  --version $(PLUGIN_BARMAN_CLOUD_VERSION) \
	  $(HELM_FLAGS) -f helm-values/barman-cloud.yaml
	@echo "› the six backup stores (one per database)"
	@kubectl apply -f manifests/cnpg-objectstore.yaml

step-cnpg-cluster: ## The catalog's Postgres cluster, its backup guard and the daily base backup
	@echo "› CNPG Cluster (Lakekeeper Postgres)"
	@kubectl apply -f manifests/cnpg-postgres.yaml
	@echo "› Postgres ingress policies: manifests/cnpg-network-policy.yaml"
	@kubectl apply -f manifests/cnpg-network-policy.yaml
	@echo "› guard: the live Cluster must still declare its backup config"
	@$(MAKE) --no-print-directory verify-backup-config
	@kubectl -n $(NAMESPACE) wait --for=condition=Ready --timeout=300s cluster/lakekeeper-pg
	@echo "› Daily base backups: the catalog's cluster and the permission store's"
	@# WAL alone recovers to a point in time but replays every segment since the
	@# volume was created; the base backup is what makes a restore fast. The file
	@# carries both schedules, and a cluster that does not exist yet simply has an
	@# idle schedule until its own step creates it.
	@kubectl apply -f manifests/cnpg-backup-schedule.yaml

step-s3-secrets: ## The S3 key pair (generated once, kept across installs)
	@NAMESPACE=$(NAMESPACE) bash scripts/s3-secrets.sh

step-storage: step-s3-secrets ## The object store (SeaweedFS), the notebooks, volumes and archive buckets
	@echo "› SeaweedFS"
	@# Before the upgrade, not after it: the chart's post-upgrade bucket hook runs inside
	@# `helm upgrade` and meets the policy that is already live — the previous install's.
	@# Applying first makes an upgrade that ships a new policy meet its own (platform#1244).
	@echo "› Internal ports: only SeaweedFS reaches the filer, master and volume servers (platform#1100)"
	@kubectl apply -f manifests/seaweedfs-network-policy.yaml
	@echo "› S3 gateway (8333): only admitted callers reach seaweedfs-s3 (stardelt/stardelt#4148)"
	@kubectl apply -f manifests/seaweedfs-s3-network-policy.yaml
	@helm upgrade --install seaweedfs seaweedfs/seaweedfs \
	  --version $(SEAWEEDFS_VERSION) \
	  $(HELM_FLAGS) \
	  -f helm-values/seaweedfs.yaml
	@echo "› Versioned notebooks bucket (published notebooks, platform#290)"
	@$(MAKE) --no-print-directory notebooks-bucket
	@echo "› Volumes bucket (the files of Volume resources, #92)"
	@$(MAKE) --no-print-directory volumes-bucket
	@echo "› Object-store archive: the lakehouse-backup bucket and its daily copy (platform#462)"
	@$(MAKE) --no-print-directory backup-bucket
	@kubectl apply -f manifests/object-store-backup.yaml

# OpenFGA (platform#302): the permission store for the catalog cutover. Only
# where the platform has an IdP — authorization is checked against a person's
# OIDC subject, and a bare install has nothing to check.
step-openfga: ## The catalog's permission store (OpenFGA), only where there is an IdP
	@if kubectl -n $(NAMESPACE) get configmap stardelt-identity >/dev/null 2>&1; then \
	  echo "› OpenFGA: the catalog's permission store"; \
	  kubectl apply -f manifests/openfga-pg.yaml; \
	  kubectl -n $(NAMESPACE) wait --for=condition=Ready --timeout=300s cluster/openfga-pg; \
	fi
	@if kubectl -n $(NAMESPACE) get configmap stardelt-identity >/dev/null 2>&1; then $(MAKE) --no-print-directory verify-backup-config PG_CLUSTER=openfga-pg; fi
	@if kubectl -n $(NAMESPACE) get configmap stardelt-identity >/dev/null 2>&1; then \
	  echo "› OpenFGA ingress: only the Lakekeeper catalog and migration pods"; \
	  kubectl apply -f manifests/openfga-network-policy.yaml; \
	fi
	@if kubectl -n $(NAMESPACE) get configmap stardelt-identity >/dev/null 2>&1; then $(MAKE) --no-print-directory openfga; fi

# Catalog service clients (platform#282): svc-catalog-* for every caller of the
# catalog. Before Lakekeeper, because authentication is on (platform#285): the
# bootstrap Job below presents svc-catalog-bootstrap on its very first call, so
# the Secret must exist before the release that enables validation.
step-catalog-clients: ## The svc-catalog-* secrets, before the release that validates them
	@if kubectl -n $(NAMESPACE) get configmap stardelt-identity >/dev/null 2>&1; then \
	  echo "› Catalog service clients (platform#282): svc-catalog-* for every caller of the catalog"; \
	  $(MAKE) --no-print-directory sync-catalog-clients; \
	fi

step-lakekeeper: ## The Iceberg REST catalog, its bootstrap and the ingress NetworkPolicy
	@kubectl -n $(NAMESPACE) get configmap stardelt-identity >/dev/null 2>&1 || { \
	  echo "Lakekeeper needs OpenFGA, and OpenFGA needs the platform IdP: there is no ConfigMap $(NAMESPACE)/stardelt-identity." >&2; \
	  echo "On a new cluster run: make install-core, then make install-identity BASE_DOMAIN=<domain>, then make install (dev/home-k3s/README.md)." >&2; \
	  exit 2; }
	@echo "› Lakekeeper"
	@helm upgrade --install lakekeeper lakekeeper/lakekeeper \
	  --version $(LAKEKEEPER_VERSION) \
	  $(HELM_FLAGS_NOWAIT) \
	  -f helm-values/lakekeeper.yaml \
	  $$(NAMESPACE=$(NAMESPACE) bash scripts/render-catalogs.sh bridge-arg) \
	  $$(NAMESPACE=$(NAMESPACE) bash scripts/render-catalogs.sh admin-arg)
	@NAMESPACE=$(NAMESPACE) bash scripts/lakekeeper-opa-security.sh
	@kubectl -n $(NAMESPACE) rollout status deployment/lakekeeper --timeout=10m
	@echo "› Lakekeeper bootstrap"
	@kubectl apply -f manifests/lakekeeper-bootstrap.yaml
	@echo "› catalog ingress NetworkPolicy (only the components that need it)"
	@kubectl apply -f manifests/lakekeeper-network-policy.yaml
	@echo "› Access sync: one warehouse per Catalog (platform#305)"
	@if kubectl -n $(NAMESPACE) get configmap stardelt-identity >/dev/null 2>&1; then \
	  $(MAKE) --no-print-directory access-sync; \
	fi

step-access-sync: ## One warehouse per Catalog, from the realm's groups
	@if kubectl -n $(NAMESPACE) get configmap stardelt-identity >/dev/null 2>&1; then \
	  $(MAKE) --no-print-directory access-sync; \
	fi

step-trino: ## The query engine (coordinator + worker)
	@echo "› Trino"
	@$(MAKE) --no-print-directory trino

step-app-secrets: ## The Airflow/Superset Secrets (generated once, kept across installs)
	@echo "› Airflow/Superset Secrets (generated once, kept across installs)"
	@NAMESPACE=$(NAMESPACE) bash scripts/app-secrets.sh

step-airflow: ## Airflow and the pipeline templates
	@echo "› Airflow"
	@echo "› CNPG Cluster (Airflow Postgres)"
	@kubectl apply -f manifests/airflow-pg.yaml
	@$(MAKE) --no-print-directory verify-backup-config PG_CLUSTER=airflow-pg
	@kubectl -n $(NAMESPACE) wait --for=condition=Ready --timeout=300s cluster/airflow-pg
# The Airflow task template reads `tokenEndpointInCluster`, so repair the ConfigMap before the upgrade.
	@NAMESPACE=$(NAMESPACE) BASE_DOMAIN=$(BASE_DOMAIN) bash scripts/identity-contract-preflight.sh
	@kubectl apply -f manifests/airflow-auth-manager.yaml
	@# A non-hook Job is patched on every upgrade and a Job's pod template is
	@# immutable, so a failed upgrade's --atomic rollback fails on the same patch and leaves the release `failed`; recreate the two Jobs instead.
	@kubectl -n $(NAMESPACE) delete job --ignore-not-found airflow-create-user airflow-run-airflow-migrations
	@echo "› Airflow ingress policies: manifests/airflow-network-policy.yaml"
	@kubectl apply -f manifests/airflow-network-policy.yaml
	@helm upgrade --install airflow apache-airflow/airflow \
	  --version $(AIRFLOW_VERSION) \
	  $(HELM_FLAGS) \
	  -f helm-values/airflow.yaml \
	  --set-string kafka.bootstrap=$(KAFKA_BOOTSTRAP)
	@kubectl apply -f manifests/airflow-pipelines.yaml
	@kubectl apply -f manifests/spark-batch-rbac.yaml
	@kubectl apply -f manifests/pipeline-notebook-egress.yaml
	@kubectl -n $(NAMESPACE) create configmap airflow-group-roles-script --from-file=sync.py=scripts/airflow-group-roles.py --dry-run=client -o yaml | kubectl apply -f -
	@kubectl apply -f manifests/airflow-group-roles.yaml

step-superset: ## Superset
	@echo "› Superset"
	@echo "› CNPG Cluster (Superset Postgres)"
	@kubectl apply -f manifests/superset-pg.yaml
	@$(MAKE) --no-print-directory verify-backup-config PG_CLUSTER=superset-pg
	@kubectl -n $(NAMESPACE) wait --for=condition=Ready --timeout=300s cluster/superset-pg
	@# The ServiceAccount and the read-only Catalogs Role must exist before the chart's
	@# init Job runs (it converges the group roles); the CronJob keeps later groups in sync.
	@kubectl apply -f manifests/superset-group-roles.yaml >/dev/null
	@# The init Job's role script lives in the repo (#287); --set-file puts it into
	@# the extra-config ConfigMap so Helm carries it and there is one copy to edit.
	@echo "› Superset ingress policies: manifests/superset-network-policy.yaml"
	@kubectl apply -f manifests/superset-network-policy.yaml
	@helm upgrade --install superset superset/superset \
	  --version $(SUPERSET_VERSION) \
	  $(HELM_FLAGS) \
	  -f helm-values/superset.yaml \
	  --set-file "extraConfigs.superset-analyst-role\.py=scripts/superset-analyst-role.py" \
	  --set-file "extraConfigs.superset-nova-user\.py=scripts/superset-nova-user.py" \
	  --set-file "extraConfigs.superset-group-roles\.py=scripts/superset-group-roles.py"

step-pgdump: ## The daily logical dumps of the Airflow and Superset databases
	@echo "› Postgres dumps: Superset and Airflow databases (daily, 14 days)"
	@kubectl apply -f manifests/pg-dump-backup.yaml

step-nova: ## Nova (state store first, then the base domain, then the Deployment)
	@echo "› Nova (state store first: the Deployment reads its Secret)"
	@echo "› Nova's base domain (deep-links and the embedded apps are built from it)"
	@$(MAKE) --no-print-directory platform-config
	@kubectl apply -f manifests/nova-pg.yaml
	@$(MAKE) --no-print-directory verify-backup-config PG_CLUSTER=nova-pg
	@kubectl -n $(NAMESPACE) wait --for=condition=Ready --timeout=300s cluster/nova-pg
	@kubectl apply -f manifests/nova-deployment.yaml

step-apps: step-app-secrets step-airflow step-superset step-pgdump step-nova ## The apps: Airflow, Superset and Nova
	@echo "› Default-deny ingress NetworkPolicy: manifests/default-deny-ingress-network-policy.yaml"
	@kubectl apply -f manifests/default-deny-ingress-network-policy.yaml

step-pins: ## The image digests this cluster runs
	@if [ "$(SKIP_PINS)" = "1" ]; then \
	  echo "› Pin images: held still (SKIP_PINS=1 — a moving dev tag is not convergent)"; \
	else \
	  echo "› Pin images to the digests CI published"; \
	  $(MAKE) --no-print-directory pin-images; \
	fi

step-verify: ## The verify targets the upgrade path runs after it converged the cluster
	@$(MAKE) --no-print-directory verify-trino-auth verify-catalog-permissions verify-backups-all verify-streaming verify-crds verify-pins verify-restarts check-spark-runtimes-live verify-operator-values verify-connections verify-maintenance

.PHONY: verify-release
verify-release: _context ## One line per check a release depends on; runs all, exits 1 on a failure; a check that proved nothing is reported, not failed (#401, #540)
	@bash scripts/verify-release.sh; code=$$?; \
	 if [ $$code -eq 3 ]; then echo "verify-release: nothing was proved (see the ? rows)" >&2; exit 0; fi; \
	 exit $$code

.PHONY: exit-status
exit-status: _context ## The 0.0.4 exit list as one command: every line, its probe and PASS/FAIL (#401)
	@bash scripts/exit-status.sh

install-core: deps _context _helm-repos ## Install the core only (storage+catalog+query+Nova)
	@echo "› Reloader (restarts workloads when a credential they read changes)"
	@helm upgrade --install reloader stakater/reloader --version $(RELOADER_VERSION) $(HELM_FLAGS) -f helm-values/reloader.yaml
	@# After the Reloader install has created the namespace: the manifest names `stardelt`.
	@echo "› Control-plane ingress policies: manifests/control-plane-network-policy.yaml"
	@kubectl apply -f manifests/control-plane-network-policy.yaml

	@echo "› [1/7] CloudNative-PG operator"
	@helm upgrade --install cnpg cnpg/cloudnative-pg \
	  --version $(CNPG_VERSION) \
	  $(HELM_FLAGS) -f helm-values/cnpg.yaml

	@echo "› [2/7] Generated credentials (S3 key pair, once)"
	@NAMESPACE=$(NAMESPACE) bash scripts/s3-secrets.sh

	@echo "› [3/7] CNPG Cluster (Lakekeeper Postgres)"
	@kubectl apply -f manifests/cnpg-postgres.yaml
	@echo "› [3/7] Postgres ingress policies: manifests/cnpg-network-policy.yaml"
	@kubectl apply -f manifests/cnpg-network-policy.yaml
	@echo "› [3/7] guard: the live Cluster must still declare its backup config"
	@$(MAKE) --no-print-directory verify-backup-config
	@kubectl -n $(NAMESPACE) wait --for=condition=Ready --timeout=300s cluster/lakekeeper-pg

	@echo "› [4/7] SeaweedFS"
	@echo "› [4/7] S3 gateway ingress NetworkPolicy: manifests/seaweedfs-s3-network-policy.yaml"
	@kubectl apply -f manifests/seaweedfs-s3-network-policy.yaml
	@helm upgrade --install seaweedfs seaweedfs/seaweedfs \
	  --version $(SEAWEEDFS_VERSION) \
	  $(HELM_FLAGS) \
	  -f helm-values/seaweedfs.yaml

	@echo "› [5/7] Lakekeeper (allowall: install-core has no IdP for OpenFGA)"
	@helm upgrade --install lakekeeper lakekeeper/lakekeeper \
	  --version $(LAKEKEEPER_VERSION) \
	  $(HELM_FLAGS) \
	  -f helm-values/lakekeeper.yaml \
	  -f helm-values/lakekeeper-allowall.yaml

	@echo "› [6/7] Lakekeeper bootstrap"
	@kubectl apply -f manifests/lakekeeper-bootstrap.yaml
	@echo "› [6/7] catalog ingress NetworkPolicy (only the components that need it)"
	@kubectl apply -f manifests/lakekeeper-network-policy.yaml
	@NAMESPACE=$(NAMESPACE) bash scripts/lakekeeper-opa-security.sh

	@echo "› [7/7] Trino + Nova (state store first: the Deployment reads its Secret)"
	@$(MAKE) --no-print-directory trino
	@echo "› [7/7] Nova's base domain (deep-links and the embedded apps are built from it)"
	@$(MAKE) --no-print-directory platform-config
	@kubectl apply -f manifests/nova-pg.yaml
	@$(MAKE) --no-print-directory verify-backup-config PG_CLUSTER=nova-pg
	@kubectl -n $(NAMESPACE) wait --for=condition=Ready --timeout=300s cluster/nova-pg
	@kubectl apply -f manifests/nova-deployment.yaml

	@echo "› Default-deny ingress NetworkPolicy: manifests/default-deny-ingress-network-policy.yaml"
	@kubectl apply -f manifests/default-deny-ingress-network-policy.yaml

	@echo "› [8/8] Pin images to the digests CI published"
	@$(MAKE) --no-print-directory pin-images

	@echo ""
	@echo "Core installed. Run 'make pf' to reach Nova, Trino and Lakekeeper."

# ---------------------------------------------------------------------------
# Notebooks — JupyterHub (fits the cheap node alongside the core stack).
# ---------------------------------------------------------------------------
install-notebooks: deps _context _helm-repos ## Install JupyterHub (notebooks)
	@echo "› JupyterHub"
	@helm upgrade --install jupyterhub jupyterhub/jupyterhub \
	  --version $(JUPYTERHUB_VERSION) \
	  $(HELM_FLAGS) \
	  -f helm-values/jupyterhub.yaml
	@if [ "$(NOTEBOOK_PUBLIC_EGRESS)" = "0" ]; then \
	  kubectl delete -f manifests/notebook-public-egress.yaml --ignore-not-found; \
	else \
	  kubectl apply -f manifests/notebook-public-egress.yaml; \
	fi
	@kubectl -n $(NAMESPACE) rollout status deploy/hub --timeout=5m
	@echo "JupyterHub installed. Public service: proxy-public:80."

# ---------------------------------------------------------------------------
# OpenFGA — the catalog's permission store (platform#302, authz 1/8).
#
# Deployed next to Lakekeeper. The cutover (platform#304, `make catalog-authz`)
# switches `helm-values/lakekeeper.yaml` to `authz.backend: openfga`, so every
# catalog request is then checked against these tuples; `install-core` keeps
# `allowall` through `helm-values/lakekeeper-allowall.yaml`. Its own
# CloudNative-PG Cluster (manifests/openfga-pg.yaml)
# and daily base backups; `make verify-backup-config PG_CLUSTER=openfga-pg`
# is the post-apply guard.
# ---------------------------------------------------------------------------
openfga: deps _context _helm-repos ## Install OpenFGA (catalog permission store; not wired to Lakekeeper yet)
	@helm upgrade --install openfga openfga/openfga --version $(OPENFGA_VERSION) $(HELM_FLAGS) -f helm-values/openfga.yaml

# ---------------------------------------------------------------------------
# Spark — heavy compute over the same Iceberg catalog.
#
# The runtime catalogue `chart/files/spark-runtimes.json` is applied as ConfigMap
# `stardelt-spark-runtimes`; a group's `SparkCluster` reads it for its image and
# `sparkConf` (operator#460). The stream and batch guard policies come from
# `manifests/spark-stream-rbac.yaml` and `manifests/spark-batch-rbac.yaml`; the per-namespace
# bindings and driver identities from `manifests/spark-compute-rbac.yaml`,
# `manifests/spark-compute-guards.yaml` and the ConfigMap janitor in `stardelt-compute`.
# The shared Connect server the install used to run is gone
# (stardelt/stardelt#1829): a group's `SparkCluster` is the Connect server, and the
# operator applies these runtime pieces on its path too (provision.rs::ensure_spark).
# The namespace `stardelt-compute` is where every Spark driver and executor runs (#1112).
# The token-less `spark-executor` ServiceAccount comes from
# `manifests/spark-executor-serviceaccount.yaml` (#3097).
# ---------------------------------------------------------------------------
install-spark: deps _context ## Install the Spark runtime catalogue and the pieces a group SparkCluster and a stream need
	@kubectl apply -f manifests/spark-compute-namespace.yaml
	@kubectl apply -f manifests/spark-compute-rbac.yaml
	@kubeip="$$(kubectl get svc kubernetes -n default -o jsonpath='{.spec.clusterIP}')"; \
	  test -n "$$kubeip" || { echo "cannot read the kubernetes Service ClusterIP" >&2; exit 1; }; \
	  kubectl get endpoints kubernetes -n default -o json | python3 scripts/render-compute-network-policy.py --cluster-ip "$$kubeip" manifests/spark-compute-network-policy.yaml | kubectl apply -f -
	@jq '{apiVersion:"v1",kind:"ConfigMap",metadata:{name:"stardelt-spark-runtimes"},data:(with_entries(.value |= tojson))}' \
	  chart/files/spark-runtimes.json | kubectl -n $(NAMESPACE) apply -f -
	@kubectl apply -f manifests/spark-executor-serviceaccount.yaml
	@# The stream driver's admissions are ValidatingAdmissionPolicy, which is
	@# admissionregistration.k8s.io/v1, Kubernetes 1.30+. On an older cluster it cannot
	@# exist; say so instead of failing the install.
	@if kubectl api-resources --api-group=admissionregistration.k8s.io -o name 2>/dev/null \
	    | grep -qx 'validatingadmissionpolicies.admissionregistration.k8s.io'; then \
	  kubectl apply -f manifests/spark-stream-rbac.yaml; \
	  kubectl apply -f manifests/spark-compute-guards.yaml; \
	else \
	  echo "› spark stream RBAC: skipped — ValidatingAdmissionPolicy needs Kubernetes 1.30+"; \
	fi
	@sed -e 's/namespace: stardelt$$/namespace: stardelt-compute/' manifests/spark-confmap-janitor.yaml | kubectl apply -f -
	@$(MAKE) spark-confmap-janitor-config NAMESPACE=stardelt-compute
	@# #1112 slice 7 on the make path (#3085): the pre-slice-7 driver identities, the janitor and
	@# the guard bindings leave the platform namespace. Exit 2 = a driver still runs there.
	@NAMESPACE=$(NAMESPACE) bash scripts/spark-platform-namespace-cleanup.sh || { rc=$$?; \
	  if [ $$rc -eq 2 ]; then echo "› platform-namespace Spark cleanup skipped: upgrade the operator, then make spark-platform-namespace-cleanup"; else exit $$rc; fi; }
	@kubectl -n $(NAMESPACE) get configmap stardelt-spark-runtimes -o name
	@echo "Spark runtime ready: a group SparkCluster serves sc://spc-<name>-server.$(NAMESPACE).svc.cluster.local:15002 (in-cluster only)"
	@NS=$(NAMESPACE) bash scripts/verify-compute.sh

# ---------------------------------------------------------------------------
# The public demo's Spark sandbox (stardelt/stardelt#201 slice 1): a second Connect server in
# its own namespace, local mode, no ServiceAccount token, no Role, `restricted` Pod Security and
# egress to the data plane only. Additive: nothing points at it yet. Not part of `make install`;
# the sandbox is opt-in like `install-spark`.
# ---------------------------------------------------------------------------
.PHONY: install-spark-demo
install-spark-demo: _context ## The public demo's Spark sandbox: local mode, no token, no cluster rights (stardelt#201)
	@img=$$(python3 -c 'import json; print(next(iter(json.load(open("chart/files/spark-runtimes.json")).values()))["image"])'); \
	if [ -z "$$img" ]; then echo "install-spark-demo: no Spark image in chart/files/spark-runtimes.json" >&2; exit 1; fi; \
	sed -e "s|__SPARK_IMAGE__|$$img|g" manifests/spark-demo-sandbox.yaml | kubectl apply -f -
	@kubectl -n stardelt get secret ghcr-creds -o json \
	  | python3 -c 'import json,sys; s=json.load(sys.stdin); s["metadata"]={"name":"ghcr-creds","namespace":"stardelt-demo-spark"}; print(json.dumps(s))' \
	  | kubectl apply -f -
	@kubectl -n stardelt-demo-spark rollout status deploy/spark-demo --timeout=5m

# ---------------------------------------------------------------------------
# The Kubeflow Spark Operator (D42): the controller that runs a `StreamApp` as a
# `SparkApplication`. The operator's streaming pillar installs the same chart with the same values
# (stardelt-operator#293); this keeps the dev cluster — which runs this Makefile path — able to run
# a stream. Opt-in like `install-kafka` and `install-spark`.
# ---------------------------------------------------------------------------
install-spark-operator: deps _context _helm-repos ## Install the Kubeflow Spark Operator (StreamApp runtime)
	@kubectl apply -f manifests/control-plane-network-policy.yaml
	@helm upgrade --install spark-operator spark-operator/spark-operator \
	  --namespace $(NAMESPACE) --version $(SPARK_OPERATOR_VERSION) \
	  --values helm-values/spark-operator.yaml $(HELM_FLAGS)
	@kubectl -n $(NAMESPACE) rollout status deploy/spark-operator-controller --timeout=5m
	@kubectl -n $(NAMESPACE) apply -f manifests/spark-operator-metrics.yaml
	@echo "Spark Operator ready: SparkApplications in namespace $(NAMESPACE)"

# ---------------------------------------------------------------------------
# The streaming bus (D42): Strimzi and one KRaft Kafka, for the near-live example.
# The operator's streaming pillar installs the same bus (stardelt-operator#285/#287);
# this target keeps the dev cluster — which runs this Makefile path — able to run it.
# Opt-in like `install-notebooks` and `install-spark`: the bus is not part of `make install`.
# The controller's probes are patched after the release because the chart hard-codes a 1 s
# timeout (platform#665).
# ---------------------------------------------------------------------------
install-kafka: deps _context _helm-repos ## Install the streaming bus (Strimzi + one KRaft Kafka broker)
	@kubectl apply -f manifests/control-plane-network-policy.yaml
	@helm upgrade --install strimzi strimzi/strimzi-kafka-operator \
	  --namespace $(NAMESPACE) --version $(STRIMZI_VERSION) $(HELM_FLAGS) -f helm-values/strimzi.yaml
	@kubectl wait --for=condition=Established crd/kafkas.kafka.strimzi.io crd/kafkanodepools.kafka.strimzi.io --timeout=120s
	@kubectl -n $(NAMESPACE) apply -f manifests/kafka.yaml
	@kubectl -n $(NAMESPACE) wait kafka.kafka.strimzi.io/kafka --for=condition=Ready --timeout=10m
	@NAMESPACE=$(NAMESPACE) bash scripts/patch-strimzi-probes.sh
	@echo "Kafka ready: kafka.$(NAMESPACE).svc.cluster.local:9092 (in-cluster only)"
	@echo "Next: make step-airflow KAFKA_BOOTSTRAP=kafka-kafka-bootstrap.$(NAMESPACE).svc.cluster.local:9092"

# ---------------------------------------------------------------------------
# Trino — the query engine, and the one component whose authentication state
# depends on whether the platform has an IdP: with `stardelt-identity` present
# (make install-identity / the umbrella chart) every statement needs a Keycloak
# token or the service-account password (helm-values/trino-identity.yaml); on a
# bare `install-core` without identity there is nothing to authenticate against
# and Trino keeps the development default — anonymous, cluster-internal only.
#
# In the IdP case the coordinator also gets TLS (manifests/trino-tls.yaml): a
# namespace-local cert-manager CA, an HTTPS listener on 8443 for in-cluster
# clients, and `allow-insecure-over-http=false` so a plain-HTTP statement is
# refused instead of being trusted from X-Trino-User (platform#80). cert-manager
# must be installed for that (e.g. dev/playground/README.md); the Certificate is
# waited for before the upgrade so Trino never starts without its keystore.
# ---------------------------------------------------------------------------
trino: deps _context ## Install/upgrade Trino, with OAuth2+TLS when a platform IdP is present
	@NAMESPACE=$(NAMESPACE) bash scripts/nova-events-token.sh
	@NAMESPACE=$(NAMESPACE) BASE_DOMAIN=$(BASE_DOMAIN) bash scripts/identity-contract-preflight.sh
	@if kubectl -n $(NAMESPACE) get configmap stardelt-identity >/dev/null 2>&1; then \
	  echo "› Trino $(TRINO_VERSION) + helm-values/trino-identity.yaml (platform IdP present)"; \
	  kubectl get crd certificates.cert-manager.io >/dev/null 2>&1 || { \
	    echo "cert-manager CRDs not found — the identity install needs cert-manager to issue the" >&2; \
	    echo "Trino coordinator certificate (see dev/playground/README.md, 'cert-manager')." >&2; \
	    exit 1; \
	  }; \
	  echo "› Trino TLS anchor: CA + coordinator certificate (manifests/trino-tls.yaml)"; \
	  NAMESPACE=$(NAMESPACE) bash scripts/trino-tls-secret.sh; \
	  kubectl apply -f manifests/trino-tls.yaml; \
	  kubectl -n $(NAMESPACE) wait --for=condition=Ready certificate/trino-coordinator-tls --timeout=180s; \
	  if [ -z "$$(kubectl -n $(NAMESPACE) get configmap stardelt-identity -o jsonpath='{.data.trinoUrl}')" ]; then \
	    echo "  › warning: stardelt-identity has no trinoUrl — re-run scripts/identity-bootstrap.sh" >&2; \
	    echo "    ('make install-identity'), or Nova keeps its plain-HTTP default and cannot" >&2; \
	    echo "    reach the TLS listener." >&2; \
	  fi; \
	fi
	@if kubectl -n $(NAMESPACE) get configmap stardelt-identity >/dev/null 2>&1; then echo "› Trino warehouses and group file: ensure ConfigMaps trino-warehouses (resource-groups.json) and trino-group-file (groups.txt), then one access-sync (platform#312)"; fi
	@if kubectl -n $(NAMESPACE) get configmap stardelt-identity >/dev/null 2>&1; then $(MAKE) --no-print-directory trino-warehouse-configmaps || exit 1; fi
	@if kubectl -n $(NAMESPACE) get configmap stardelt-identity >/dev/null 2>&1; then $(MAKE) --no-print-directory access-sync || exit 1; fi
	@if kubectl -n $(NAMESPACE) get configmap stardelt-identity >/dev/null 2>&1; then $(MAKE) --no-print-directory access-sync-now || exit 1; fi
	@echo "› Trino ingress policy: manifests/trino-network-policy.yaml"
	@kubectl apply -f manifests/trino-network-policy.yaml
	@if kubectl -n $(NAMESPACE) get configmap stardelt-identity >/dev/null 2>&1; then \
	  helm upgrade --install trino trino/trino \
	    --version $(TRINO_VERSION) \
	    $(HELM_FLAGS) \
	    -f helm-values/trino.yaml $(TRINO_EXTRA) $(TRINO_QUERYLOG) \
	    -f helm-values/trino-identity.yaml \
	    $(TRINO_IDENTITY_OVERLAY) \
	    $$(NAMESPACE=$(NAMESPACE) bash scripts/render-catalogs.sh trino-args); \
	else \
	  echo "› Trino $(TRINO_VERSION) — no platform IdP, so no authentication (dev only)"; \
	  helm upgrade --install trino trino/trino \
	    --version $(TRINO_VERSION) \
	    $(HELM_FLAGS) \
	    -f helm-values/trino.yaml $(TRINO_EXTRA) $(TRINO_QUERYLOG); \
	fi

# ---------------------------------------------------------------------------
# Identity — optional platform IdP (Keycloak, realm `stardelt`).
# Needs the CNPG operator (install-core). Secrets are generated on first run and
# never printed; see scripts/identity-bootstrap.sh.
#
# The realm-admin guard (#81): `--import-realm` substitutes
# ${STARDELT_REALM_ADMIN_PASSWORD} once and never again, while Secret
# stardelt-realm-admin can be regenerated later — the two then disagree and the
# documented login fails while everything else stays green. sync-realm-admin
# re-applies the Secret's current value through the master-realm API (idempotent,
# reaches Keycloak through the Service), and verify-realm-admin proves it with a
# real password grant. install-identity runs both, in that order.
#
# The same import-time snapshot applies to the four app clients' secrets in
# Secret stardelt-oidc-clients and cost every app its sign-in on 2026-10-18
# (#85). sync-oidc-clients/verify-oidc-clients are that guard; install-identity
# runs them too, around keycloak-sync-trino-client.sh.
# ---------------------------------------------------------------------------
sync-realm-admin: _context ## Point realm `stardelt`'s admin password at Secret stardelt-realm-admin (idempotent)
	@NAMESPACE=$(NAMESPACE) bash scripts/sync-realm-admin.sh

verify-realm-admin: _context ## Prove the realm-admin Secret still signs in to realm `stardelt` (password grant, in-cluster)
	@NAMESPACE=$(NAMESPACE) bash scripts/verify-realm-admin.sh

# A DeployStage is four facts that must agree (object, rendered client, issuer/subject, the
# realm's GitHub IdP and its audience mapper); #57 slice 7 is the live check. Manual: it creates
# and deletes a DeployStage, so it is not in verify-release.sh's table.
.PHONY: verify-deploy-stage
verify-deploy-stage: _context ## A DeployStage renders one federated client and names the realm's GitHub IdP (manual; creates and deletes a stage)
	@NAMESPACE=$(NAMESPACE) bash scripts/verify-deploy-stage.sh

sync-realm-user-management: _context ## Grant realm `stardelt` admins the Users roles and enforce brute-force protection (idempotent)
	@NAMESPACE=$(NAMESPACE) bash scripts/sync-realm-user-management.sh

# The OIDC-client guard (#85): `--import-realm` substitutes the client secrets
# once, while Secret stardelt-oidc-clients can be regenerated later — the two
# then disagree and sign-in fails for every app that uses those clients while
# their /health stays green (happened live on 2026-10-18). sync-oidc-clients
# re-applies the Secret's values through the admin API (idempotent, probes the
# token endpoint first, delegates `trino` to keycloak-sync-trino-client.sh), and
# verify-oidc-clients proves each one with a real client-credentials request.
# install-identity runs both, with trino's own script in between.
SYNC_TRINO ?= 1
sync-oidc-clients: _context ## Point the realm's confidential clients at Secret stardelt-oidc-clients (idempotent)
	@NAMESPACE=$(NAMESPACE) SYNC_TRINO=$(SYNC_TRINO) bash scripts/sync-oidc-clients.sh

verify-oidc-clients: _context ## Prove every confidential client's secret still authenticates (token endpoint, in-cluster)
	@NAMESPACE=$(NAMESPACE) bash scripts/verify-oidc-clients.sh

verify-mcp: _context ## The hosted MCP endpoint answers its resource metadata and its 401 challenge
	@NOVA_HOST=$(NOVA_HOST) bash scripts/verify-mcp.sh

.PHONY: verify-mcp-tools
verify-mcp-tools: _context ## A signed-in MCP client lists the tools and the platform answers
	@NOVA_HOST=$(NOVA_HOST) bash scripts/verify-mcp-tools.sh

# platform#167: the group file used to go stale between applies — a removed
# admin kept their all-queries view with no bound. Since platform#312 the file
# (and the warehouses' resource groups) is converged by CronJob `access-sync`
# every 2 minutes, which reads the realm as this dedicated service-account
# client. The client exists before the CronJob starts ticking: install-identity
# runs this target, and the realm import only declares it for fresh realms.
sync-trino-group-sync-client: _context ## Converge the live realm's trino-group-sync client (secret + read-only grant, idempotent)
	@NAMESPACE=$(NAMESPACE) bash scripts/keycloak-sync-trino-group-sync-client.sh

# The service principal scheduled pipelines run as (scheduled jobs J0, platform#118): a
# confidential service-account client whose tokens carry the audience `trino`.
sync-pipeline-runner-client: _context ## Converge the live realm's pipeline-runner client (secret, audience mapper, no admin role; idempotent)
	@NAMESPACE=$(NAMESPACE) bash scripts/keycloak-sync-pipeline-runner-client.sh

# One principal per ServicePrincipal, owned by a realm group (scheduled jobs D20/D21,
# platform#244): client `sp-<name>`, Secret of the same name in the namespace, one audience
# mapper per requested audience, a groups mapper and membership of the owner group only.
.PHONY: sync-principal
sync-principal: _context ## Create or converge a ServicePrincipal client and its Secret (idempotent)
	@NAMESPACE=$(NAMESPACE) NAME=$(NAME) GROUP=$(GROUP) AUDIENCES=$(AUDIENCES) ROTATE=$(ROTATE) bash scripts/keycloak-sync-principal.sh

.PHONY: demo-access
demo-access: _context ## The group, pipeline principal and ServicePrincipal a first pipeline (and the demo) needs: GROUP=demo MEMBERS=ada,bo (needs YES=1)
	@NAMESPACE=$(NAMESPACE) GROUP='$(GROUP)' MEMBERS='$(MEMBERS)' YES='$(YES)' bash scripts/demo-access.sh

.PHONY: public-demo public-demo-check public-demo-off
public-demo: _context ## The public demo person demo/demo, its grants, playground and warehouse (lab only; needs YES=1)
	@NAMESPACE=$(NAMESPACE) YES='$(YES)' bash scripts/public-demo.sh
public-demo-check: _context ## Read-only: every public-demo rollout prerequisite, and the command that fixes a missing one
	@NAMESPACE=$(NAMESPACE) bash scripts/public-demo.sh --check
.PHONY: demo-inventory
demo-inventory: ## Read-only: every pipeline, stream and cluster a visitor sees, with owner, schedule and last run (#79)
	@python3 scripts/demo_inventory.py
.PHONY: demo-inventory-check
demo-inventory-check: ## Read-only: the demo converged — no legacy pipelines, viewers, a schedule and a green last run (#79)
	@python3 scripts/demo_inventory.py --check
.PHONY: verify-secret-annotations
verify-secret-annotations: ## Read-only: no Secret keeps a client secret in last-applied-configuration (#544)
	@NAMESPACE=$(NAMESPACE) python3 scripts/verify_secret_annotations.py
public-demo-off: _context ## Kill switch: disable the public demo person and sign it out (needs YES=1)
	@NAMESPACE=$(NAMESPACE) YES='$(YES)' bash scripts/public-demo.sh --off

.PHONY: demo-shop
demo-shop: _context ## The demo's shop pipelines: the shop bundle, the dbt run, viewers, and the twelve legacy ones gone (lab only; needs YES=1)
	@NAMESPACE=$(NAMESPACE) YES='$(YES)' STARDELT_NOVA_URL='$(STARDELT_NOVA_URL)' bash scripts/demo-shop.sh

.PHONY: demo-public-db
demo-public-db: _context ## The demo's public-database pipeline: RNAcentral through its Connection, into bronze.public_db (lab only; needs YES=1)
	@NAMESPACE=$(NAMESPACE) YES='$(YES)' STARDELT_NOVA_URL='$(STARDELT_NOVA_URL)' bash scripts/demo-public-db.sh

.PHONY: demo-notebook
demo-notebook: _context ## The demo's report notebook: published as group demo, readable by visitors (lab only; needs YES=1)
	@NAMESPACE=$(NAMESPACE) YES='$(YES)' STARDELT_NOVA_URL='$(STARDELT_NOVA_URL)' bash scripts/demo-notebook.sh

.PHONY: demo-stream
demo-stream: _context ## The demo's stream: a demo-owned StreamApp over the pegelonline topic, visible to visitors (lab only; needs YES=1)
	@NAMESPACE=$(NAMESPACE) YES='$(YES)' STARDELT_NOVA_URL='$(STARDELT_NOVA_URL)' bash scripts/demo-stream.sh

.PHONY: demo-cluster demo-cluster-check demo-cluster-off
demo-cluster: _context ## The demo's SparkCluster: owned by demo, visible to visitors, Running (#493)
	@NAMESPACE=$(NAMESPACE) bash scripts/demo-cluster.sh --on
demo-cluster-check: _context ## Read-only: the demo's SparkCluster is Running with its driver identity
	@NAMESPACE=$(NAMESPACE) bash scripts/demo-cluster.sh --check
demo-cluster-off: _context ## Remove the demo's SparkCluster (lab only; the finalizer prunes its driver identity; needs YES=1)
	@NAMESPACE=$(NAMESPACE) YES='$(YES)' bash scripts/demo-cluster.sh --off

.PHONY: demo-sts demo-sts-check demo-sts-off
.PHONY: demo-sts-visitors demo-sts-visitors-check demo-sts-visitors-off
demo-sts-visitors: _context ## Flip the three visitor catalogs to vended credentials (lab only; needs YES=1)
	@NAMESPACE=$(NAMESPACE) YES='$(YES)' bash scripts/demo-sts.sh --visitors-on
demo-sts-visitors-check: _context ## Read-only: do bronze, silver and gold vend table-scoped credentials
	@NAMESPACE=$(NAMESPACE) bash scripts/demo-sts.sh --visitors
demo-sts-visitors-off: _context ## The rollback of demo-sts-visitors (lab only; needs YES=1)
	@NAMESPACE=$(NAMESPACE) YES='$(YES)' bash scripts/demo-sts.sh --visitors-off

demo-sts: _context ## Flip a warehouse to vend table-scoped storage credentials (lab only; needs YES=1, WAREHOUSE=gold)
	@if [ '$(YES)' != 1 ]; then echo "would: set sts-enabled=true on warehouse $(or $(WAREHOUSE),gold)"; echo "nothing was changed — re-run with YES=1"; exit 1; fi
	@NAMESPACE=$(NAMESPACE) YES=1 WAREHOUSE=$(or $(WAREHOUSE),gold) bash scripts/demo-sts.sh --on
demo-sts-check: _context ## Read-only: does the warehouse vend table-scoped storage credentials
	@NAMESPACE=$(NAMESPACE) WAREHOUSE=$(or $(WAREHOUSE),gold) bash scripts/demo-sts.sh --check
demo-sts-off: _context ## The rollback of demo-sts: sts-enabled=false on the warehouse (needs YES=1, WAREHOUSE=gold)
	@if [ '$(YES)' != 1 ]; then echo "would: set sts-enabled=false on warehouse $(or $(WAREHOUSE),gold)"; echo "nothing was changed — re-run with YES=1"; exit 1; fi
	@NAMESPACE=$(NAMESPACE) YES=1 WAREHOUSE=$(or $(WAREHOUSE),gold) bash scripts/demo-sts.sh --off

.PHONY: demo-connection demo-connection-off
demo-connection: _context ## The demo's first Connection: RNAcentral's public PostgreSQL, its secret in OpenBao and the managed store (lab only; needs YES=1)
	@NAMESPACE=$(NAMESPACE) YES='$(YES)' bash scripts/demo-connection.sh
demo-connection-off: _context ## Remove the demo Connection and its secret path (lab only; needs YES=1)
	@NAMESPACE=$(NAMESPACE) YES='$(YES)' bash scripts/demo-connection.sh --off

.PHONY: public-demo-catalogs
public-demo-catalogs: _context ## The public demo's bronze/silver/gold Catalogs, before the shop deploy (lab only; needs YES=1)
	@if [ '$(YES)' != 1 ]; then \
	  echo "would: apply the Catalogs bronze, silver and gold (owner group demo, label stardelt.io/managed-by=public-demo)"; \
	  echo "nothing was changed — re-run with YES=1"; exit 1; \
	fi
	@kubectl apply -f manifests/public-demo-catalogs.yaml

.PHONY: demo-reset-sync demo-reset-install demo-reset-now demo-reset-grant demo-dbt-grant demo-dbt-grant-check
demo-reset-sync: _context ## Refresh the demo-reset script ConfigMap and its CronJob without running a reset (safe after a merge)
	@kubectl -n $(NAMESPACE) create configmap demo-reset-script --from-file=job.py=scripts/demo-reset-job.py \
	  --dry-run=client -o yaml | kubectl apply -f - >/dev/null
	@kubectl apply -f manifests/demo-reset.yaml
demo-reset-install: demo-reset-sync demo-reset-grant ## Install CronJob demo-reset (removes the visitors' pipelines and empties the public demo's playground at 03:00 UTC) and run it once
	@$(MAKE) --no-print-directory demo-reset-now
demo-reset-grant: _context ## Give the reset principal the playground warehouse's modify role (platform#1310)
	@NAMESPACE=$(NAMESPACE) bash scripts/demo-reset-grant.sh
demo-dbt-grant: _context ## Let the demo's dbt run drop and rename its own tables: Lakekeeper modify for pipeline-demo (lab only; needs YES=1)
	@NAMESPACE=$(NAMESPACE) YES='$(YES)' bash scripts/demo-dbt-grant.sh
demo-dbt-grant-check: _context ## Read-only: does pipeline-demo hold modify where the shop's dbt project writes
	@NAMESPACE=$(NAMESPACE) bash scripts/demo-dbt-grant.sh --check
demo-reset-now: _context ## Run one demo-reset Job now, wait for it and print its log
	@name=demo-reset-now-$$(date +%s); \
	  kubectl -n $(NAMESPACE) create job --from=cronjob/demo-reset "$$name" >/dev/null; \
	  kubectl -n $(NAMESPACE) wait --for=condition=complete "job/$$name" --timeout=900s >/dev/null \
	    || { kubectl -n $(NAMESPACE) logs "job/$$name" 2>/dev/null || true; \
	         echo "job $$name did not complete — see the log above" >&2; exit 1; }; \
	  kubectl -n $(NAMESPACE) logs "job/$$name"

.PHONY: delete-principal
delete-principal: _context ## Delete a ServicePrincipal client and its Secret (stardelt-managed only; needs YES=1)
	@NAMESPACE=$(NAMESPACE) NAME=$(NAME) YES=$(YES) bash scripts/keycloak-sync-principal.sh --delete

# Every caller of the Iceberg REST catalog gets its own confidential service client
# (platform#282, step 1 of the catalog turn-on): the Trino coordinator, Nova, the Spark
# Connect driver, the Airflow task pods and the bootstrap Job. Step 2 (platform#303) adds
# the two permission managers — the OPA bridge sidecar in the Lakekeeper pod and the
# operator's Catalog controller. Each token carries the audience `lakekeeper`, and
# Lakekeeper validates it since platform#285. A new caller gets a client the same way:
# `make sync-catalog-clients`, or `make sync-principal KIND=service NAME=<name>
# AUDIENCES=lakekeeper`; its Secret holds client-id/client-secret/token-url, and the
# NetworkPolicy must admit the pod.
CATALOG_CLIENTS := catalog-trino catalog-nova catalog-spark catalog-airflow catalog-bootstrap catalog-bridge catalog-operator

.PHONY: sync-catalog-clients
sync-catalog-clients: _context ## Create/converge the seven svc-catalog-* service clients and their Secrets (idempotent)
	@NAMESPACE=$(NAMESPACE) KIND=service NAME=catalog-trino AUDIENCES=lakekeeper,lakekeeper-trino ROTATE=$(ROTATE) bash scripts/keycloak-sync-principal.sh
	@NAMESPACE=$(NAMESPACE) KIND=service NAME=catalog-nova AUDIENCES=lakekeeper ROTATE=$(ROTATE) bash scripts/keycloak-sync-principal.sh
	@NAMESPACE=$(NAMESPACE) KIND=service NAME=catalog-spark AUDIENCES=lakekeeper ROTATE=$(ROTATE) bash scripts/keycloak-sync-principal.sh
	@NAMESPACE=$(NAMESPACE) KIND=service NAME=catalog-airflow AUDIENCES=lakekeeper ROTATE=$(ROTATE) bash scripts/keycloak-sync-principal.sh
	@NAMESPACE=$(NAMESPACE) KIND=service NAME=catalog-bootstrap AUDIENCES=lakekeeper ROTATE=$(ROTATE) bash scripts/keycloak-sync-principal.sh
	@NAMESPACE=$(NAMESPACE) KIND=service NAME=catalog-bridge AUDIENCES=lakekeeper ROTATE=$(ROTATE) bash scripts/keycloak-sync-principal.sh
	@NAMESPACE=$(NAMESPACE) KIND=service NAME=catalog-operator AUDIENCES=lakekeeper ROTATE=$(ROTATE) bash scripts/keycloak-sync-principal.sh
	@# The chart's OPA bridge reads its scope from that one Secret (scopeSecretKey, default
	@# `scope`) and defaults it to the client scope `lakekeeper`, which this realm does not have
	@# (400 invalid_scope); `openid` is a default scope of every client, and the aud-lakekeeper
	@# mapper still puts the audience on the token. A merge of the same value changes nothing,
	@# so a rerun that changes nothing leaves the Secret's resourceVersion alone.
	@kubectl -n $(NAMESPACE) patch secret svc-catalog-bridge --type merge -p '{"stringData":{"scope":"openid"}}'

# ---------------------------------------------------------------------------
# Catalog authorization (platform#304, authz 3/8) — the OpenFGA cutover.
#
# A live operation: take a CloudNative-PG backup, upgrade Lakekeeper to
# `authz.backend: openfga`, re-bootstrap the catalog, reconcile OpenFGA and
# write the grants, then run the verification table. Idempotent: a second run
# reports every step as already done. A mistake locks the catalog out (403) —
# the recovery path is in the script and in docs/catalogs.md. Never switch back
# to `allowall` by improvising; that is a maintainer decision.
# ---------------------------------------------------------------------------
.PHONY: catalog-authz
catalog-authz: _context ## Cut Lakekeeper over to OpenFGA authorization (idempotent; scripts/catalog-authz-bootstrap.sh)
	@NAMESPACE=$(NAMESPACE) LAKEKEEPER_VERSION=$(LAKEKEEPER_VERSION) HELM_FLAGS="$(HELM_FLAGS)" bash scripts/catalog-authz-bootstrap.sh

.PHONY: delete-catalog-clients
delete-catalog-clients: _context ## Delete the seven svc-catalog-* service clients and their Secrets (stardelt-managed only; needs YES=1)
	@NAMESPACE=$(NAMESPACE) KIND=service NAME=catalog-trino YES=$(YES) bash scripts/keycloak-sync-principal.sh --delete
	@NAMESPACE=$(NAMESPACE) KIND=service NAME=catalog-nova YES=$(YES) bash scripts/keycloak-sync-principal.sh --delete
	@NAMESPACE=$(NAMESPACE) KIND=service NAME=catalog-spark YES=$(YES) bash scripts/keycloak-sync-principal.sh --delete
	@NAMESPACE=$(NAMESPACE) KIND=service NAME=catalog-airflow YES=$(YES) bash scripts/keycloak-sync-principal.sh --delete
	@NAMESPACE=$(NAMESPACE) KIND=service NAME=catalog-bootstrap YES=$(YES) bash scripts/keycloak-sync-principal.sh --delete
	@NAMESPACE=$(NAMESPACE) KIND=service NAME=catalog-bridge YES=$(YES) bash scripts/keycloak-sync-principal.sh --delete
	@NAMESPACE=$(NAMESPACE) KIND=service NAME=catalog-operator YES=$(YES) bash scripts/keycloak-sync-principal.sh --delete

# ---------------------------------------------------------------------------
# Access sync (platform#305, authz 4/8; platform#306, 5/8; platform#312,
# warehouses) — `Catalog` objects become Lakekeeper warehouses, their
# `owner`/`grants` become grants on them, and `SqlWarehouse` objects become the
# coordinator's resource groups and the Trino group file.
#
# CronJob `access-sync` (every 2 minutes) converges every Catalog into one
# Lakekeeper warehouse, turns each declared Keycloak group into a Lakekeeper role
# whose assignees are the group's members, writes the catalog's grants onto the
# warehouse, and writes `status.phase` / `status.warehouseId` plus the
# `GrantsReady` / `Drift` conditions back; scripts/access-sync-job.py holds the
# rules, the design and the "what is not built" list (per-catalog buckets). The
# script reaches the Pod on ConfigMap `access-sync-script`, refreshed here from the
# file on every apply so there is one source of truth.
#
# The same tick renders every `SqlWarehouse` into ConfigMap `trino-warehouses`
# (key `resource-groups.json`, loaded once by the coordinator — a change restarts
# it, platform#313) and writes the `stardelt-admins` line plus one `wh-<name>`
# line per warehouse into `trino-group-file` (key `groups.txt`, re-read within
# 30 s). Both ConfigMaps are created empty here and never by the job: its Role has
# no `create`, and applying an empty object over one access-sync owns would wipe
# the content.
#
# Needs the identity install: the job signs in to the catalog as
# `svc-catalog-operator` (project_admin) and reads groups from the realm as
# `trino-group-sync`, so a bare `install-core` — anonymous catalog, no IdP — gets
# no CronJob.
# ---------------------------------------------------------------------------
.PHONY: access-sync access-sync-now trino-warehouse-configmaps
access-sync: _context ## Create/refresh the script ConfigMap and apply CronJob access-sync
	@$(MAKE) --no-print-directory trino-warehouse-configmaps
	@kubectl -n $(NAMESPACE) create configmap access-sync-script --from-file=job.py=scripts/access-sync-job.py \
	  --dry-run=client -o yaml | kubectl apply -f - >/dev/null
	@kubectl apply -f manifests/spark-compute-namespace.yaml
	@kubectl apply -f manifests/access-sync.yaml

trino-warehouse-configmaps: _context ## Create ConfigMaps trino-warehouses/trino-group-file when missing (access-sync fills them)
	@# Only when missing: `kubectl apply` of a ConfigMap over one the sync has already
	@# written would blank the file (and, for trino-warehouses, trigger a coordinator
	@# restart on the next `make trino`).
	@# trino-warehouses is seeded from manifests/trino-warehouses-seed.json — the same
	@# document the operator writes (access_sync.rs SEED_RESOURCE_GROUPS, #1615): an empty
	@# resource-groups.json is not valid JSON, so the coordinator crash-loops on it.
	@for cm in trino-warehouses trino-group-file; do \
	  kubectl -n $(NAMESPACE) get configmap "$$cm" >/dev/null 2>&1 || { \
	    if [ "$$cm" = trino-warehouses ]; then \
	      echo "› ConfigMap $$cm does not exist — creating it with the seed (access-sync fills it)"; \
	      kubectl -n $(NAMESPACE) create configmap "$$cm" \
	        --from-file=resource-groups.json=manifests/trino-warehouses-seed.json \
	        --dry-run=client -o yaml | kubectl apply -f - >/dev/null; \
	    else \
	      echo "› ConfigMap $$cm does not exist — creating it empty (access-sync fills it)"; \
	      kubectl -n $(NAMESPACE) create configmap "$$cm" --from-literal=groups.txt= \
	        --dry-run=client -o yaml | kubectl apply -f - >/dev/null; \
	    fi; \
	  }; \
	done

access-sync-now: _context ## Run one access-sync Job now, wait for it and print its log
	@name=access-sync-now-$$(date +%s); \
	  kubectl -n $(NAMESPACE) create job --from=cronjob/access-sync "$$name" >/dev/null; \
	  kubectl -n $(NAMESPACE) wait --for=condition=complete "job/$$name" --timeout=150s >/dev/null \
	    || { kubectl -n $(NAMESPACE) logs "job/$$name" 2>/dev/null || true; \
	         echo "job $$name did not complete — see the log above" >&2; exit 1; }; \
	  kubectl -n $(NAMESPACE) logs "job/$$name"

.PHONY: refresh-s3-credentials
refresh-s3-credentials: _context ## Re-push the Secret's S3 key pair to every platform warehouse (rotation, #2174)
	@$(MAKE) --no-print-directory access-sync
	@name=access-sync-refresh-$$(date +%s); \
	  kubectl -n $(NAMESPACE) create job --from=cronjob/access-sync "$$name" --dry-run=client -o json \
	    | python3 -c 'import json,sys; job=json.load(sys.stdin); c=job["spec"]["template"]["spec"]["containers"][0]; c["command"]=c["command"]+["--refresh-storage-credentials"]; job["spec"]["backoffLimit"]=0; job["spec"]["activeDeadlineSeconds"]=300; json.dump(job,sys.stdout)' \
	    | kubectl -n $(NAMESPACE) create -f - >/dev/null \
	    || { echo "the refresh Job could not be created" >&2; exit 1; }; \
	  kubectl -n $(NAMESPACE) wait --for=condition=complete "job/$$name" --timeout=300s >/dev/null \
	    || { kubectl -n $(NAMESPACE) logs "job/$$name" 2>/dev/null || true; \
	         echo "job $$name did not complete — see the log above" >&2; exit 1; }; \
	  kubectl -n $(NAMESPACE) logs "job/$$name"

.PHONY: verify-access-sync-script
verify-access-sync-script: _context ## The live access-sync ConfigMap carries the repository's script
	python3 scripts/check_access_sync_live.py

# ---------------------------------------------------------------------------
# More catalogs (platform#308, authz 6/8) — the Catalog objects become Trino
# catalogs and bridge mappings.
#
# A `Catalog` that access-sync turned Ready needs three more things to be usable:
# the OPA bridge must map its Trino catalog name to its warehouse, the Trino
# coordinator needs a catalog properties file, and the engine has to load it.
# scripts/render-catalogs.sh reads the objects and renders both arguments — no
# list of names lives in this repo; `warehouse` stays in the values files
# (helm-values/trino-identity.yaml repeats its properties, see the header there).
#
# Needs the identity install, like access-sync: the first step runs the CronJob as
# Job, so a cluster without a realm and `svc-catalog-operator` fails there and
# nothing reaches Lakekeeper.
#
# Trino cannot load a catalog live (the chart mounts a read-only ConfigMap), so
# an added or removed catalog rolls the coordinator and the worker — about a
# minute, and the coordinator restart drops running queries: pick a quiet moment.
# A run with nothing new renders the same ConfigMap and leaves both pods alone.
# ---------------------------------------------------------------------------
.PHONY: catalogs
catalogs: _context ## Converge Catalogs into Trino catalogs + bridge mappings (restarts Trino when the set changed)
	@$(MAKE) --no-print-directory access-sync-now
	@helm upgrade --install lakekeeper lakekeeper/lakekeeper \
	  --version $(LAKEKEEPER_VERSION) \
	  $(HELM_FLAGS_NOWAIT) \
	  -f helm-values/lakekeeper.yaml \
	  $$(NAMESPACE=$(NAMESPACE) bash scripts/render-catalogs.sh bridge-arg) \
	  $$(NAMESPACE=$(NAMESPACE) bash scripts/render-catalogs.sh admin-arg)
	@NAMESPACE=$(NAMESPACE) bash scripts/lakekeeper-opa-security.sh
	@kubectl -n $(NAMESPACE) rollout status deployment/lakekeeper --timeout=10m
	@$(MAKE) --no-print-directory trino

# ---------------------------------------------------------------------------
# Dev seed (platform#309, layout platform#365) — a small, repeatable permission
# set a person can check by hand: two domain groups (`finops`, `analytics`) and
# three seed people (plus the existing `analyst`). The baseline layout is the
# maintainer's two Catalogs (warehouse, shared); the seed
# creates groups, people and their Secret but does NOT apply
# dev/seed/catalogs.yaml unless SEED_CATALOGS=1 (that is how a deleted baseline
# Catalog comes back). The differentiated fixtures (finance, product, sandbox,
# with seed.nation) are opt-in: `make seed-permission-fixtures YES=1`.
#
# The seed is a development aid, never an install step: it refuses when
# ConfigMap `stardelt-identity` says environment=production, and every mutating
# target needs YES=1. Passwords are generated at run time and stored only in
# Secret `dev-seed-users` (one key per user name) — never printed, never
# committed. A second seed run changes nothing; `unseed` deletes only what
# carries the Keycloak attribute `stardelt-managed=seed`, the two warehouse
# classes `medium`/`large` and that Secret — never `small` (the default class),
# a Catalog, a Lakekeeper warehouse, or data.
#
# The warehouses (platform#313) come with every seed run: dev/seed/warehouses.yaml
# is the three classes `small` (default, `stardelt-users`), `medium` (`finops`) and
# `large` (`analytics`). Applying it changes ConfigMap `trino-warehouses`, and
# Reloader restarts the coordinator for that (running queries end) — this is the one
# restart the class change needs.
# ---------------------------------------------------------------------------
.PHONY: seed-dev-access unseed-dev-access seed-permission-fixtures unseed-permission-fixtures
.PHONY: verify-catalog-permissions
seed-dev-access: _context ## Create the dev seed groups, people, Secret and the three warehouses (and the baseline Catalogs and their maintenance principal with SEED_CATALOGS=1; needs YES=1)
	@NAMESPACE=$(NAMESPACE) YES=$(YES) SEED_CATALOGS=$(SEED_CATALOGS) bash scripts/seed-dev-access.sh

unseed-dev-access: _context ## Remove the dev seed users, groups, Secret and the medium/large warehouses (keeps small and every Catalog; needs YES=1)
	@NAMESPACE=$(NAMESPACE) YES=$(YES) bash scripts/seed-dev-access.sh --unseed

seed-permission-fixtures: _context ## Create the opt-in finance/product/sandbox Catalogs and their seed.nation tables (needs YES=1)
	@NAMESPACE=$(NAMESPACE) YES=$(YES) bash scripts/seed-dev-access.sh --fixtures

unseed-permission-fixtures: _context ## Remove the opt-in finance/product/sandbox Catalogs (never a baseline one; needs YES=1)
	@NAMESPACE=$(NAMESPACE) YES=$(YES) bash scripts/seed-dev-access.sh --unseed-fixtures

verify-catalog-permissions: _context ## Prove the live Catalog grants against the OPA bridge (exit 1 on any mismatch)
	@NAMESPACE=$(NAMESPACE) bash scripts/verify-catalog-permissions.sh

.PHONY: verify-catalog-workload-auth
verify-catalog-workload-auth: _context ## The catalog accepts workload ServiceAccount tokens, and refuses the OIDC and API-server audiences (#492, #562)
	@NS=$(NAMESPACE) bash scripts/verify-catalog-workload-auth.sh

.PHONY: verify-workload-identity
verify-workload-identity: _context ## Every ServicePrincipal's ServiceAccount exists, mounts no token, and its catalog principal matches (#492, #650, #684)
	@NS=$(NAMESPACE) bash scripts/verify-workload-identity.sh

# ---------------------------------------------------------------------------
# The switch (platform#311, authz 8/8): Trino asks the OPA bridge, and the
# engine's user becomes the Keycloak `sub`.
#
# Before this, Trino authorizes by helm-values/trino-identity.yaml's file rules
# alone: every signed-in person may address every catalog, and a `Catalog`
# object's grants are enforced only on the catalog side — visible in Nova and
# Superset, which take their catalog list from the engine. After it, the
# `Catalog` grants decide, and a catalog nobody granted is not listed at all.
#
# Fail-closed: with `access-control.config-files` naming the bridge, an
# unreachable or wrong bridge denies every statement, including `SELECT 1`. So
# the gates run first, in this order, and the target stops at the first
# failure:
#
#   1. `make access-sync-now` — every Catalog's grants are on its warehouse,
#      the role assignees are `oidc~<sub>` (the ids Trino will present), and the
#      group file and resource groups are converged (platform#312);
#   2. `make verify-catalog-permissions` — the nine-question matrix answered by
#      the bridge itself (the questions the engine will ask);
#   3. `bash scripts/bridge-replay.sh --data-only` — the same answers against
#      the *captured* Trino requests (platform#333), so a request shape the
#      bridge mishandles fails here and not on a person's screen;
#   4. the Lakekeeper release with `OPABridge.adminUsers` (the same group, read
#      from the group file step 1 wrote), so an administrator is not vetoed by
#      the bridge;
#   5. `make trino` — the new values, both access-control files, the principal.
#
# Then the verification table in the ticket, by hand: the matrix per seed
# person, Superset, a notebook, Nova, Airflow, and the latency of one scan.
# `make catalog-enforce-rollback` is the way back. `deps` is a prerequisite, so a
# missing tool cannot stop the rollback after it has started changing state.
#
# The engine's principal is the Keycloak `sub` in both states, and the group file
# is written by access-sync by `sub` (platform#312): the rollback takes the bridge
# out of the authorization path, it does not change who the engine thinks a person
# is. `TRINO_IDENTITY_OVERLAY` is the only knob that differs between the two.
# ---------------------------------------------------------------------------
.PHONY: catalog-enforce catalog-enforce-rollback
catalog-enforce: deps _context ## Switch Trino to the permission bridge and the sub principal (gated; see the header)
	@$(MAKE) --no-print-directory access-sync-now
	@$(MAKE) --no-print-directory verify-catalog-permissions
	@NAMESPACE=$(NAMESPACE) bash scripts/bridge-replay.sh --data-only
	@echo "› Lakekeeper: the bridge's administrators, from the group file"
	@helm upgrade --install lakekeeper lakekeeper/lakekeeper \
	  --version $(LAKEKEEPER_VERSION) \
	  $(HELM_FLAGS_NOWAIT) \
	  -f helm-values/lakekeeper.yaml \
	  $$(NAMESPACE=$(NAMESPACE) bash scripts/render-catalogs.sh bridge-arg) \
	  $$(NAMESPACE=$(NAMESPACE) bash scripts/render-catalogs.sh admin-arg)
	@NAMESPACE=$(NAMESPACE) bash scripts/lakekeeper-opa-security.sh
	@kubectl -n $(NAMESPACE) rollout status deployment/lakekeeper --timeout=10m
	@$(MAKE) --no-print-directory trino
	@kubectl -n $(NAMESPACE) rollout status deploy/trino-coordinator --timeout=5m
	@echo ""
	@echo "stardelt: Trino now authorizes through the permission bridge (user = Keycloak sub)."
	@echo "  Verify by hand (ticket #311): show catalogs / read / write / create per person,"
	@echo "  Superset, a notebook, Nova, Airflow, and the latency of one scan."
	@echo "  Roll back with: make catalog-enforce-rollback"

catalog-enforce-rollback: deps _context ## Put Trino back on the file rules alone (recovery; see docs/catalogs.md)
	@# The recovery for a failed cell of the switch's verification: take the OPA
	@# bridge out of the access-control chain and leave everything else as it is.
	@# The principal stays the Keycloak `sub` and the group file is the one
	@# access-sync writes (platform#312), so there is no window in which the file
	@# and the engine compare different strings. `deps` is a prerequisite, so a
	@# missing tool cannot stop it after it has started changing state.
	@echo "› Trino: helm-values/trino-identity-file-only.yaml (file access control only)"
	@$(MAKE) --no-print-directory trino \
	  TRINO_IDENTITY_OVERLAY="-f helm-values/trino-identity-file-only.yaml"
	@kubectl -n $(NAMESPACE) rollout status deploy/trino-coordinator --timeout=5m
	@echo ""
	@echo "stardelt: Trino is back on the file rules alone — every signed-in person"
	@echo "  addresses every catalog again, and the Catalog grants enforce nothing."
	@echo "  The bridge's adminUsers list still holds sub ids until the next Lakekeeper"
	@echo "  apply; harmless while the bridge is not an authorizer."
	@echo "  Switch on again with: make catalog-enforce"

# ---------------------------------------------------------------------------
# The bridge contract (platform#333): what Trino sends the OPA authorizer, and
# what the bridge answers. `capture` runs the coordinator image as a throwaway
# pod with a stub authorizer that says yes and records every body; the fixture
# is the evidence, refreshed after a Trino upgrade. `replay` asks the live
# bridge the captured questions for the four seed principals and prints one
# table — no cluster change, one throwaway pod admitted by `lakekeeper-ingress`.
# `latency` is the timing companion (platform#359): `FilterCatalogs` with every
# catalog, five cold runs, min/median/max, one `AccessCatalog` and one
# `SelectFromColumns`, and the same answers from the chart's own rules — the gate
# that `SHOW CATALOGS` stays under 0.2 s (`make catalog-authz` runs it).
# `differential` is the correctness gate of the decision table: the front entry
# points against the chart's own rules, every catalog, every table that exists,
# every principal. `test-bridge-policies` proves the same policy in CI against a
# stub Lakekeeper that counts calls.
# `catalog-authz` and `catalog-enforce` (#311) run `replay --data-only` as a
# gate: the questions a query depends on must be answered correctly.
# ---------------------------------------------------------------------------
.PHONY: bridge-capture bridge-replay bridge-differential bridge-latency test-bridge-policies
bridge-capture: _context ## Capture the OPA requests Trino sends (rewrites scripts/tests/fixtures/trino-opa-requests.json)
	@NAMESPACE=$(NAMESPACE) bash scripts/bridge-capture.sh

bridge-replay: _context ## Replay the captured OPA requests against the live bridge (exit 1 on an error, empty answer or wrong data row)
	@NAMESPACE=$(NAMESPACE) bash scripts/bridge-replay.sh

bridge-differential: _context ## Prove the front entry points equal the chart's own rules (every catalog, every table, every principal; exit 1 on a difference)
	@NAMESPACE=$(NAMESPACE) bash scripts/bridge-replay.sh --differential

bridge-latency: _context ## Measure FilterCatalogs and one single question on the live bridge (exit 1 above 0.2 s / 0.05 s median or on any changed answer)
	@NAMESPACE=$(NAMESPACE) bash scripts/bridge-latency.sh

test-bridge-policies: ## Prove the decision-table policy against a stub Lakekeeper (needs helm with the lakekeeper repo + the opa binary)
	@bash scripts/test-bridge-policies.sh

.PHONY: verify-bridge-policy
verify-bridge-policy: _context ## Prove the deployed OPA bridge loaded the policy document and answers both entry points
	@NAMESPACE=$(NAMESPACE) bash scripts/verify-bridge-policy.sh

# The public client developer tools on a laptop sign in with (platform#157): the device grant and
# PKCE to a loopback address. `make sync-dev-client DEV_CLIENT_ENABLED=false` switches it off.
sync-dev-client: _context ## Converge the live realm's stardelt-dev client (device grant, PKCE, loopback redirects; idempotent)
	@NAMESPACE=$(NAMESPACE) DEV_CLIENT_ENABLED=$(or $(DEV_CLIENT_ENABLED),true) bash scripts/keycloak-sync-dev-client.sh

# The public client MCP agents sign in with (stardelt-nova#112): PKCE, loopback redirects and the
# device grant, tokens carrying only the MCP resource audience <Nova publicUrl>/mcp.
sync-mcp-client: _context ## Converge the live realm's stardelt-mcp client (MCP audience, PKCE, loopback redirects; idempotent)
	@NAMESPACE=$(NAMESPACE) MCP_AUDIENCE=$(MCP_AUDIENCE) bash scripts/keycloak-sync-mcp-client.sh

sync-mcp-exchange: _context ## Enable the realm's MCP token exchange (actor nova) and prove the exchanged token against Trino
	@NAMESPACE=$(NAMESPACE) SUBJECT_USER=$(SUBJECT_USER) SUBJECT_PASSWORD_FILE=$(SUBJECT_PASSWORD_FILE) bash scripts/keycloak-sync-mcp-exchange.sh

.PHONY: sync-github-idp
sync-github-idp: _context ## Converge the realm's GitHub Actions identity provider a DeployStage names (#57; idempotent)
	@NAMESPACE=$(NAMESPACE) bash scripts/keycloak-sync-github-idp.sh

# The audience `openbao` on the tokens of Nova, the notebook hub and the developer client, so the
# secret store's JWT sign-in accepts them (platform#160, decision D27).
.PHONY: sync-store-audience
sync-store-audience: _context ## Converge the live realm so Nova, hub and dev-client tokens carry the secret store's audience (idempotent)
	@NAMESPACE=$(NAMESPACE) bash scripts/keycloak-sync-store-audience.sh

# The audience `superset` on Nova's tokens, so Nova may exchange a person's token for one that
# Superset's request loader accepts (#3060): the CLI, MCP and the Agent write dashboards as the person.
.PHONY: sync-superset-audience
sync-superset-audience: _context ## Converge the live realm so Nova may exchange a person's token for the superset audience (idempotent)
	@NAMESPACE=$(NAMESPACE) STORE_AUDIENCE=superset STORE_AUDIENCE_KEY=included.client.audience STORE_CLIENTS=nova \
	  bash scripts/keycloak-sync-store-audience.sh

# The audience `nova` on the notebook hub's and the developer client's tokens, so a notebook can
# call Nova with the token it already has (platform#290, notebook publishing; spike platform#268 B2).
.PHONY: sync-nova-audience
sync-nova-audience: _context ## Converge the live realm so hub and dev-client tokens carry Nova's audience (idempotent)
	@NAMESPACE=$(NAMESPACE) bash scripts/keycloak-sync-nova-audience.sh

# The audience `lakekeeper` on the notebook hub's and the developer client's tokens, so a notebook's
# Spark session talks to the catalog as the signed-in person (platform#317).
.PHONY: sync-catalog-audience
sync-catalog-audience: _context ## Converge the live realm so hub and dev-client tokens carry the catalog's audience (idempotent)
	@NAMESPACE=$(NAMESPACE) bash scripts/keycloak-sync-catalog-audience.sh

# External Secrets Operator (decision D23): syncs a secret store into Kubernetes Secrets. Opt-in.
external-secrets: deps _context _helm-repos ## Install External Secrets Operator (opt-in)
	@kubectl apply -f manifests/control-plane-network-policy.yaml
	@helm upgrade --install external-secrets external-secrets/external-secrets --version $(EXTERNAL_SECRETS_VERSION) $(HELM_FLAGS) -f helm-values/external-secrets.yaml

verify-external-secrets: _context ## Prove external secret mode: ESO, a Fake store, the synced Secret
	@NAMESPACE=$(NAMESPACE) bash scripts/verify-external-secrets.sh

roll-cnpg-image: _context ## Roll a Postgres Cluster whose imageName carries a new digest (platform#1619)
	@NAMESPACE=$(NAMESPACE) bash scripts/roll-cnpg-image.sh $(CLUSTERS)

# The sandbox secret store (decision D23, platform#160): OpenBao, opt-in, never part of `install`. Production
# installs use the customer's own store through External Secrets and do not run this. The seal key and the
# volume belong together: never delete Secret openbao-seal-key while the volume of pod openbao-0 exists.
openbao: deps _context _helm-repos ## Install the sandbox secret store (OpenBao, opt-in): auto-unseal, KV v2, JWT sign-in with the platform IdP
	@NAMESPACE=$(NAMESPACE) bash scripts/openbao-seal-key.sh
	@# --wait=false deliberately overrides $(HELM_FLAGS): a fresh store is not Ready until it
	@# has been initialised, and initialisation is the next step. `helm --wait` therefore can
	@# only time out on a first install (measured: "context deadline exceeded" after 10m with
	@# openbao-0 Running 0/1). openbao-bootstrap.sh polls the API itself and initialises.
	@# --atomic=false: `--atomic` implies `--wait` whatever the flag order, so the atomic flag
	@# that $(HELM_FLAGS) now carries would re-arm the wait and, on the timeout, uninstall the
	@# releases it had just created (measured on helm 3.18.4: 25s, "failed, and has been
	@# uninstalled due to atomic being set"). Both flags are switched off together.
	@kubectl apply -f manifests/openbao-network-policy.yaml
	@helm upgrade --install openbao openbao/openbao --version $(OPENBAO_VERSION) $(HELM_FLAGS) --wait=false --atomic=false -f helm-values/openbao.yaml
	@# The bootstrap execs into the pod, so it must exist — not be Ready.
	@kubectl -n $(NAMESPACE) wait --for=create --timeout=120s pod/openbao-0
	@NAMESPACE=$(NAMESPACE) bash scripts/openbao-bootstrap.sh
	@# The connections step port-forwards into the pod, and the upgrade just replaced it: wait for
	@# the new pod to be Ready, or the port-forward dies with connection refused (platform#1613).
	@kubectl -n $(NAMESPACE) wait --for=condition=Ready --timeout=180s pod/openbao-0
	@NAMESPACE=$(NAMESPACE) OWNER_GROUPS="$(OWNER_GROUPS)" bash scripts/openbao-connections.sh
	@$(MAKE) openbao-group-policies-config
	@kubectl -n $(NAMESPACE) apply -f manifests/openbao-group-policies.yaml >/dev/null || true
	@echo "› Nova's address for the store (its own ConfigMap: a platform install must not drop it)"
	@# The address is deliberately not in manifests/nova-deployment.yaml: that file is
	@# applied by every install, and a hard-coded URL for the opt-in store made Nova answer
	@# 502 "error sending request" on a cluster that never installed OpenBao. This ConfigMap
	@# exists exactly when the store does; Nova reads it optionally and answers 503 without it.
	@kubectl -n $(NAMESPACE) create configmap stardelt-secret-store \
	  --from-literal=url=http://openbao.$(NAMESPACE).svc.cluster.local:8200 \
	  --dry-run=client -o yaml | kubectl apply -f - >/dev/null
	@# A store installed before Nova: no Deployment to roll, and Nova reads the ConfigMap when
	@# its own step creates it. Every other install restarts Nova so the new address takes.
	@if kubectl -n $(NAMESPACE) get deploy nova >/dev/null 2>&1; then \
	  kubectl -n $(NAMESPACE) rollout restart deploy/nova >/dev/null && echo "  › Nova restarted to read the address"; \
	else \
	  echo "  › Nova is not deployed yet; it will read the address when it is"; \
	fi

test-openbao-policies: ## Prove the connection policies against a throwaway local OpenBao (needs the bao binary)
	@bash scripts/test-openbao-policies.sh

# One SecretStore per owner group (and one for `managed`), each with its own role that reads only
# that group's path (decisions D23/D27, platform#220). Opt-in, needs `make external-secrets` first.
STORE_GROUPS ?=
eso-stores: ## Create one External Secrets store per owner group and for managed connections
	@NAMESPACE=$(NAMESPACE) bash scripts/eso-openbao-store.sh managed $(STORE_GROUPS)

# platform#80: the in-cluster path must refuse plain HTTP and authenticate a
# bearer token over TLS. TRINO_VERIFY_USER_PASSWORD=… adds the user check.
verify-trino-tls: _context ## Prove the in-cluster Trino path is TLS-only and token-authenticated
	@NAMESPACE=$(NAMESPACE) bash scripts/verify-trino-tls.sh

verify-trino-ports: _context ## Only admitted callers reach Trino's coordinator and worker ports (stardelt/stardelt#4129)
	@NS=$(NAMESPACE) bash scripts/verify-trino-ports.sh

verify-superset-ports: _context ## Only admitted callers reach Superset web and Redis ports (stardelt/stardelt#4130)
	@NS=$(NAMESPACE) bash scripts/verify-superset-ports.sh

verify-airflow-openbao-ports: _context ## Only admitted callers reach Airflow and OpenBao ports (stardelt/stardelt#4146)
	@NS=$(NAMESPACE) bash scripts/verify-airflow-openbao-ports.sh

verify-cnpg-ports: _context ## Only admitted callers reach the CNPG Postgres ports (stardelt/stardelt#4147)
	@NS=$(NAMESPACE) bash scripts/verify-cnpg-ports.sh

verify-control-plane-ports: _context ## Only admitted callers reach the control-plane ports (stardelt/stardelt#4207)
	@NS=$(NAMESPACE) bash scripts/verify-control-plane-ports.sh

verify-default-deny-ingress: _context ## Only admitted callers reach any platform port and the ingress controller is admitted (stardelt/stardelt#4208)
	@NS=$(NAMESPACE) bash scripts/verify-default-deny-ingress.sh

# The path clients take, end to end: anonymous refusal, the service-account Secret,
# the user's own token (TRINO_VERIFY_USER_PASSWORD=… adds that check), and
# Superset's own stored connection — the one that went stale in platform#278.
# The person check runs as the public demo login (demo/demo, the documented public account) so a release cannot pass with it skipped.
TRINO_VERIFY_USER ?= demo
TRINO_VERIFY_USER_PASSWORD ?= demo
verify-trino-auth: _context ## Prove Trino's authentication end to end, including Superset's stored connection
	@NAMESPACE=$(NAMESPACE) TRINO_VERIFY_USER=$(TRINO_VERIFY_USER) TRINO_VERIFY_USER_PASSWORD=$(TRINO_VERIFY_USER_PASSWORD) \
	  bash scripts/verify-trino-auth.sh

# platform#416 (decision on #366, option A): `system` is read-only for signed-in people so
# dbt can list relations; CALL, the runtime tables and tpch/tpcds stay denied.
verify-trino-system-catalog: _context ## Prove `system` is read-only for people (dbt can list) and CALL stays denied
	@NAMESPACE=$(NAMESPACE) bash scripts/verify-trino-system-catalog.sh

# platform#486 (decision #393, option A): Trino is Lakekeeper's trusted engine through the
# audience `lakekeeper-trino`, which only svc-catalog-trino carries — so a SECURITY DEFINER
# view (Trino's and dbt's default) can be created, and no other client can write its owner.
verify-trusted-engine: _context ## Prove Trino creates a SECURITY DEFINER view and no other client may set its owner
	@NAMESPACE=$(NAMESPACE) bash scripts/verify-trusted-engine.sh

# platform#131 A1: a worker drains before it exits. The chart's own connection test cannot
# run on this install (platform#1536), so its weight-2 graceful-shutdown hook never runs;
# this is that hook's proof. It deletes one worker pod.
.PHONY: verify-trino-graceful-shutdown
verify-trino-graceful-shutdown: _context ## A deleted worker drains first; the chart's own test cannot pass here
	@NS=$(NAMESPACE) bash scripts/verify-trino-graceful-shutdown.sh

install-identity: deps _context ## Install the platform IdP (Keycloak) at id.$(BASE_DOMAIN)
	@kubectl get crd clusters.postgresql.cnpg.io >/dev/null 2>&1 || { \
	  echo "CloudNative-PG CRDs not found — run 'make install-core' first" >&2; exit 1; }
	@echo "› [1/11] Secrets + realm/identity ConfigMaps (base domain $(BASE_DOMAIN))"
	@NAMESPACE=$(NAMESPACE) BASE_DOMAIN=$(BASE_DOMAIN) bash scripts/identity-bootstrap.sh
	@echo "› [2/11] CNPG Cluster (Keycloak Postgres)"
	@kubectl apply -f manifests/keycloak.yaml
	@echo "› [2/11] guard: only a scraper reads the management port"
	@kubectl apply -f manifests/keycloak-network-policy.yaml
	@echo "› [2/11] guard: the live Cluster must still declare its backup config"
	@$(MAKE) --no-print-directory verify-backup-config PG_CLUSTER=keycloak-pg
	@kubectl -n $(NAMESPACE) wait --for=condition=Ready --timeout=300s cluster/keycloak-pg
	@echo "› [3/11] Keycloak $(KEYCLOAK_VERSION)"
	@kubectl -n $(NAMESPACE) rollout status deploy/keycloak --timeout=10m
	@echo "› [4/11] Heal realm-admin drift: the Secret is the source of truth, not the import"
	@$(MAKE) --no-print-directory sync-realm-admin
	@echo "› [5/11] guard: the documented realm admin must still sign in"
	@$(MAKE) --no-print-directory verify-realm-admin
	@echo "› [6/11] Realm admins manage users (roles + brute force on a live realm)"
	@$(MAKE) --no-print-directory sync-realm-user-management
	@echo "› [7/11] Heal app-client drift: Secret stardelt-oidc-clients is the source of truth too"
	@$(MAKE) --no-print-directory sync-oidc-clients SYNC_TRINO=0
	@echo "› [8/11] Sync the live realm's Trino client (import skips an existing realm)"
	@NAMESPACE=$(NAMESPACE) TRINO_PUBLIC_URL=https://trino.$(BASE_DOMAIN) \
	  bash scripts/keycloak-sync-trino-client.sh
	@echo "› [9/11] Sync the live realm's group-sync client (read-only Keycloak reader, platform#167/#312)"
	@$(MAKE) --no-print-directory sync-trino-group-sync-client
	@echo "› [9/11] Sync the live realm's pipeline-runner client (scheduled pipelines, platform#118)"
	@$(MAKE) --no-print-directory sync-pipeline-runner-client
	@echo "› [9/11] Sync the live realm's developer sign-in client (stardelt-dev, platform#157)"
	@$(MAKE) --no-print-directory sync-dev-client
	@echo "› [11/11] The MCP client for AI agents"
	@$(MAKE) --no-print-directory sync-mcp-client
	@echo "› [11/11] Sync the realm's GitHub Actions identity provider (a DeployStage's CI sign-in, #57)"
	@$(MAKE) --no-print-directory sync-github-idp
	@echo "› [9/11] Sync the live realm's secret-store audience (platform#160)"
	@$(MAKE) --no-print-directory sync-store-audience
	@echo "› [9/11] Sync the live realm's Superset audience on Nova (dashboards as the person, #3060)"
	@$(MAKE) --no-print-directory sync-superset-audience
	@echo "› [10/11] guard: every client secret must authenticate at the token endpoint"
	@$(MAKE) --no-print-directory verify-oidc-clients
	@echo "› [10/11] Sync the live realm's Nova audience (notebook publishing, platform#290)"
	@$(MAKE) --no-print-directory sync-nova-audience
	@echo "› [10/11] Sync the live realm's catalog audience (Spark in notebooks, platform#317)"
	@$(MAKE) --no-print-directory sync-catalog-audience
	@echo "› [10/11] Catalog callers get their own service clients (svc-catalog-*, platform#282)"
	@$(MAKE) --no-print-directory sync-catalog-clients
	@echo "› [11/11] Put the query engine behind the platform identity (TLS on the coordinator)"
	@$(MAKE) --no-print-directory trino
	@# Nova reads its Trino endpoint from the identity ConfigMap (authMode turned
	@# sign-in on, trinoUrl turns on the in-cluster TLS endpoint) and both are
	@# process environment, not watched files: without this restart a fresh
	@# install would keep running the dev-mode, plain-HTTP Nova it started with.
	@if kubectl -n $(NAMESPACE) get deploy nova >/dev/null 2>&1; then \
	  echo "› Nova: re-apply the manifest and restart so it re-reads the identity contract"; \
	  kubectl apply -f manifests/nova-pg.yaml; \
	  kubectl -n $(NAMESPACE) wait --for=condition=Ready --timeout=300s cluster/nova-pg; \
	  kubectl apply -f manifests/nova-deployment.yaml; \
	  cmrv="$$(kubectl -n $(NAMESPACE) get configmap stardelt-identity -o jsonpath='{.metadata.resourceVersion}' 2>/dev/null || true)"; \
	  lastrv="$$(kubectl -n $(NAMESPACE) get deploy nova -o jsonpath='{.spec.template.metadata.annotations.stardelt\.io/identity-rev}' 2>/dev/null || true)"; \
	  if [ "$$cmrv" != "$$lastrv" ]; then \
	    kubectl -n $(NAMESPACE) rollout restart deploy/nova >/dev/null; \
	    kubectl -n $(NAMESPACE) patch deploy nova --type=merge \
	      -p "{\"spec\":{\"template\":{\"metadata\":{\"annotations\":{\"stardelt.io/identity-rev\":\"$$cmrv\"}}}}}" >/dev/null; \
	    kubectl -n $(NAMESPACE) rollout status deploy/nova --timeout=3m; \
	  else \
	    echo "  › identity unchanged — Nova keeps its pod (no restart)"; \
	  fi; \
	fi
	@echo "Keycloak installed. Issuer: https://id.$(BASE_DOMAIN)/realms/stardelt"
	@echo "Admin console: https://id.$(BASE_DOMAIN)/admin/stardelt/console/ (sign in as admin, then Users)"
	@echo "Realm admin password: kubectl -n $(NAMESPACE) get secret stardelt-realm-admin -o jsonpath='{.data.password}' | base64 -d"
	@echo "  (the install re-applies it: rotate by changing the Secret, then 'make sync-realm-admin')"
	@echo "Client secrets: Secret stardelt-oidc-clients, one key per client; the install re-applies it,"
	@echo "  so 'make sync-oidc-clients' is all a rotation needs — 'make verify-oidc-clients' proves it"

# ---------------------------------------------------------------------------
# Control plane — the stardelt Operator (dev: from the sibling checkout).
# ---------------------------------------------------------------------------
OPERATOR_DIR ?= ../operator
# The image is pinned in `helm-values/operator.yaml`; bump its digest after an operator merge.
install-operator: _context ## Install the stardelt Operator (needs ../operator)
	@test -f $(OPERATOR_DIR)/chart/Chart.yaml || { \
	  echo "operator chart not found at $(OPERATOR_DIR)/chart — set OPERATOR_DIR"; exit 1; }
	@# The namespace carries the Pod Security floor: `helm --create-namespace` creates it without
	@# labels, and the operator then finds no `pod-security.kubernetes.io/*` label to keep
	@# (stardelt/stardelt#1706). Same order as the release's install.yaml (namespace first), and
	@# `name` is rendered from $(NAMESPACE) like `make step-namespace`. An existing namespace keeps
	@# the labels it has: an administrator's own Pod Security level is not overwritten.
	@kubectl get namespace $(NAMESPACE) >/dev/null 2>&1 || \
	  sed "s/^  name: stardelt$$/  name: $(NAMESPACE)/" manifests/namespace.yaml | kubectl apply -f -
	@# After the namespace exists: the manifest names `stardelt`.
	@kubectl apply -f manifests/control-plane-network-policy.yaml
	@helm upgrade --install stardelt-operator $(OPERATOR_DIR)/chart \
	  --namespace $(NAMESPACE) --create-namespace --wait --atomic --timeout 5m \
	  -f helm-values/operator.yaml \
	  --set 'imagePullSecrets[0].name=ghcr-creds'
	@# Helm applies chart/crds/ on `helm install` only, never on `helm upgrade`: an upgraded
	@# cluster keeps the CRD schema it was first installed with, and the API server then rejects
	@# any resource that uses a field added since ("unknown field spec.pillars.pipelines",
	@# stardelt-platform#539). The CRDs are generated in the operator repo, so they are applied
	@# from there every time, before verify-crds proves the live schemas are this checkout's.
	@kubectl apply --server-side --force-conflicts -f $(OPERATOR_DIR)/chart/crds/
	@$(MAKE) --no-print-directory verify-crds
	@echo "Operator installed. CRDs: Catalog, Connection, DeployStage, IngestionSource, Lakehouse, ModelEndpoint, Pipeline, PlatformInstance, ServicePrincipal, SparkCluster, SqlWarehouse, StreamApp, Volume."

# ---------------------------------------------------------------------------
# Uninstall
# ---------------------------------------------------------------------------
uninstall: _context ## Uninstall all stardelt components (reverse order)
	@echo "› removing manifests"
	@kubectl delete -f manifests/pg-dump-backup.yaml            --ignore-not-found
	@kubectl delete -f manifests/access-sync.yaml              --ignore-not-found
	@kubectl -n $(NAMESPACE) delete configmap access-sync-script --ignore-not-found
	@kubectl -n $(NAMESPACE) delete configmap trino-warehouses trino-group-file --ignore-not-found
	@kubectl delete -f manifests/spark-confmap-janitor.yaml --ignore-not-found
	@kubectl -n $(NAMESPACE) delete configmap spark-confmap-janitor-script --ignore-not-found
	@kubectl delete -f manifests/spark-operator-metrics.yaml --ignore-not-found
	@kubectl -n $(NAMESPACE) delete configmap stardelt-spark-runtimes --ignore-not-found
	@kubectl delete -f manifests/trino-network-policy.yaml    --ignore-not-found
	@kubectl delete -f manifests/superset-network-policy.yaml --ignore-not-found
	@kubectl delete -f manifests/airflow-network-policy.yaml  --ignore-not-found
	@kubectl delete -f manifests/cnpg-network-policy.yaml     --ignore-not-found
	@kubectl delete -f manifests/control-plane-network-policy.yaml --ignore-not-found
	@kubectl delete -f manifests/default-deny-ingress-network-policy.yaml --ignore-not-found
	@kubectl delete -f manifests/openbao-network-policy.yaml  --ignore-not-found
	@kubectl delete -f manifests/trino-tls.yaml               --ignore-not-found
	@kubectl delete -f manifests/nova-deployment.yaml        --ignore-not-found
	@kubectl delete -f manifests/nova-pg.yaml                --ignore-not-found
	@kubectl delete -f manifests/keycloak.yaml               --ignore-not-found
	@kubectl delete -f manifests/keycloak-network-policy.yaml --ignore-not-found
	@kubectl -n $(NAMESPACE) delete configmap keycloak-realm keycloak-env stardelt-identity --ignore-not-found
	@kubectl delete -f manifests/lakekeeper-network-policy.yaml --ignore-not-found
	@kubectl delete -f manifests/openfga-network-policy.yaml  --ignore-not-found
	@kubectl delete -f manifests/lakekeeper-bootstrap.yaml   --ignore-not-found
	@kubectl delete -f manifests/cnpg-postgres.yaml          --ignore-not-found
	@kubectl delete -f manifests/openfga-pg.yaml             --ignore-not-found

	@echo "› uninstalling helm releases"
	@# The store's address must go with the store: a leftover ConfigMap would tell the next
	@# install's Nova to reach a service that no longer exists (the 502 this fix removes).
	@kubectl -n $(NAMESPACE) delete configmap stardelt-secret-store --ignore-not-found
	@helm uninstall jupyterhub --namespace $(NAMESPACE) --ignore-not-found 2>/dev/null || true
	@helm uninstall superset   --namespace $(NAMESPACE) --ignore-not-found 2>/dev/null || true
	@kubectl delete -f manifests/airflow-pipelines.yaml --ignore-not-found
	@kubectl delete -f manifests/pipeline-notebook-egress.yaml --ignore-not-found
	@kubectl delete -f manifests/notebook-public-egress.yaml --ignore-not-found
	@helm uninstall airflow    --namespace $(NAMESPACE) --ignore-not-found 2>/dev/null || true
	@helm uninstall reloader   --namespace $(NAMESPACE) --ignore-not-found 2>/dev/null || true
	@helm uninstall external-secrets --namespace $(NAMESPACE) --ignore-not-found 2>/dev/null || true
	@helm uninstall openbao    --namespace $(NAMESPACE) --ignore-not-found 2>/dev/null || true
	@helm uninstall trino      --namespace $(NAMESPACE) --ignore-not-found 2>/dev/null || true
	@helm uninstall lakekeeper --namespace $(NAMESPACE) --ignore-not-found 2>/dev/null || true
	@helm uninstall openfga    --namespace $(NAMESPACE) --ignore-not-found 2>/dev/null || true
	@kubectl delete -f manifests/seaweedfs-network-policy.yaml --ignore-not-found
	@kubectl delete -f manifests/seaweedfs-s3-network-policy.yaml --ignore-not-found
	@helm uninstall seaweedfs  --namespace $(NAMESPACE) --ignore-not-found 2>/dev/null || true
	@helm uninstall cnpg       --namespace $(NAMESPACE) --ignore-not-found 2>/dev/null || true

	@echo "› removing cluster-scoped objects"
	@NAMESPACE=$(NAMESPACE) bash scripts/remove-cluster-objects.sh

	@echo "Uninstall complete. Kept (like PVCs): Secrets keycloak-admin, stardelt-realm-admin,"
	@echo "stardelt-oidc-clients, trino-internal-secret, trino-password-db, trino-tls-keystore,"
	@echo "trino-ca, trino-coordinator-tls,"
	@echo "airflow-fernet-key, airflow-webserver-key, airflow-jwt-secret,"
	@echo "airflow-admin, superset-secret-key, superset-admin (see scripts/app-secrets.sh)."

# ---------------------------------------------------------------------------
# Umbrella chart — the declarative counterpart of `install`/`install-core`.
#
# chart/ ships the same components (same chart versions, same values, same
# object names) as one Helm release named `stardelt`. Use it *instead of* the
# per-component targets above in a given namespace: both paths own the same
# object names, so a parallel install collides.
#
# Run `make chart-deps` once after a fresh clone and whenever chart/Chart.yaml
# changes; it fetches the sub-charts into chart/charts/ (git-ignored).
# ---------------------------------------------------------------------------
chart-deps: ## Fetch/refresh the umbrella chart's sub-charts (helm dependency update)
	@helm dependency update chart

chart-template: ## Render the umbrella chart without installing it
	@helm template stardelt chart --namespace $(NAMESPACE) $(CHART_EXTRA)

# The cluster-scoped token-reviewer pair (`chart/templates/nova.yaml`) has the same name in
# `manifests/nova-deployment.yaml` and in the operator's provision.rs, and neither path writes
# Helm's ownership metadata. A chart install over either path therefore fails Helm's ownership
# check; --take-ownership adopts the existing objects instead (stardelt#2510). Keep this comment
# out of the recipe: `make -n` prints `@#` recipe lines, which would make the flag look present.
chart-install: _context ## Install/upgrade the umbrella chart as release `stardelt`
	@NAMESPACE=$(NAMESPACE) bash scripts/app-secrets.sh
	@helm upgrade --install stardelt chart \
	  --namespace $(NAMESPACE) --create-namespace --take-ownership \
	  $(CHART_EXTRA)
	@# identity.mode=platform ships Keycloak; the same import-time drift applies to
	@# the chart path, so re-apply the Secret afterwards too — the realm admin
	@# (#81) and the OIDC client secrets (#85) — then the user-management roles
	@# and brute-force settings.
	@if kubectl -n $(NAMESPACE) get deploy keycloak >/dev/null 2>&1; then $(MAKE) --no-print-directory sync-realm-admin; fi
	@if kubectl -n $(NAMESPACE) get deploy keycloak >/dev/null 2>&1; then $(MAKE) --no-print-directory verify-realm-admin; fi
	@if kubectl -n $(NAMESPACE) get deploy keycloak >/dev/null 2>&1; then $(MAKE) --no-print-directory sync-realm-user-management; fi
	@if kubectl -n $(NAMESPACE) get deploy keycloak >/dev/null 2>&1; then $(MAKE) --no-print-directory sync-oidc-clients; fi
	@if kubectl -n $(NAMESPACE) get deploy keycloak >/dev/null 2>&1; then $(MAKE) --no-print-directory verify-oidc-clients; fi
	@if kubectl -n $(NAMESPACE) get deploy keycloak >/dev/null 2>&1; then $(MAKE) --no-print-directory sync-catalog-clients; fi
	@if kubectl -n $(NAMESPACE) get deploy keycloak >/dev/null 2>&1; then \
	  if kubectl -n $(NAMESPACE) get deploy nova >/dev/null 2>&1; then \
	    echo "› Nova: restart so it reads the catalog client the sync just created"; \
	    kubectl -n $(NAMESPACE) rollout restart deploy/nova; \
	  fi; \
	fi
	@echo ""
	@echo "stardelt installed from chart/. Run 'make pf' to open port-forwards."

# ---------------------------------------------------------------------------
# Superset image
# ---------------------------------------------------------------------------
pin: _context ## Pin a deployment to the newest published digest: make pin APP=nova|spark NS=stardelt TAG=dev
	@APP="$(APP)" NS="$(NAMESPACE)" TAG="$(TAG)" bash scripts/pin-image.sh

pin-images: _context ## The stable channel: pin every image AND write the digests the manifests carry
	@for app in nova stardelt-operator; do \
	  if kubectl -n $(NAMESPACE) get deploy $$app >/dev/null 2>&1; then \
	    APP=$$app NS=$(NAMESPACE) bash scripts/pin-image.sh || \
	      echo "  › could not pin $$app — leaving the tag in place"; \
	  fi; \
	done
	@if kubectl -n $(NAMESPACE) get deploy spark-connect >/dev/null 2>&1; then \
	  APP=spark DEPLOY=spark-connect NS=$(NAMESPACE) bash scripts/pin-image.sh || \
	    echo "  › could not pin spark — leaving the tag in place"; \
	fi
	@# The loader is the demos image (`demo`, airflow-api-server); its writer pins three
	# places in two files (helm-values/airflow.yaml, manifests/airflow-group-roles.yaml).
	@if kubectl -n $(NAMESPACE) get deploy airflow-api-server >/dev/null 2>&1; then \
	  APP=airflow NS=$(NAMESPACE) bash scripts/pin-image.sh || \
	    echo "  › could not pin airflow — leaving the tag in place"; \
	fi

dev-refresh: _context ## The fast channel: newest `dev`/`demo` build of the cluster-deployed stardelt images (APP=nova for one, NOWAIT=1 to not wait)
	@echo "› dev channel: the newest \`dev\`/\`demo\` build of the cluster-deployed stardelt images (nothing is written to the repository)"
	@echo "  (jupyter-singleuser and the demo tool images have no live object; they follow the weekly pin rollup and the next cluster upgrade)"
	@# The loader is the demos image (`demo`, airflow-api-server); `pin-image.sh` moves all
	@# four Airflow Deployments and their task-pod worker tag without writing a file.
	@if [ -n "$(APP)" ]; then \
	  WRITE_MANIFEST=0 APP=$(APP) NS=$(NAMESPACE) NOWAIT=$(NOWAIT) TAG=$(REFRESH_TAG) \
	    bash scripts/pin-image.sh; \
	else \
	  for app in nova stardelt-operator; do \
	    if kubectl -n $(NAMESPACE) get deploy $$app >/dev/null 2>&1; then \
	      WRITE_MANIFEST=0 APP=$$app NS=$(NAMESPACE) NOWAIT=$(NOWAIT) TAG=$(REFRESH_TAG) bash scripts/pin-image.sh || \
	        echo "  › could not refresh $$app — leaving the current digest in place"; \
	    fi; \
	  done; \
	  if kubectl -n $(NAMESPACE) get configmap stardelt-spark-runtimes >/dev/null 2>&1; then \
	    WRITE_MANIFEST=0 APP=spark NS=$(NAMESPACE) NOWAIT=$(NOWAIT) TAG=$(REFRESH_TAG) bash scripts/pin-image.sh || \
	      echo "  › could not refresh spark — leaving the current digest in place"; \
	  fi; \
	  if kubectl -n $(NAMESPACE) get deploy airflow-api-server >/dev/null 2>&1; then \
	    WRITE_MANIFEST=0 APP=airflow NS=$(NAMESPACE) NOWAIT=$(NOWAIT) TAG=$(REFRESH_TAG) bash scripts/pin-image.sh || \
	      echo "  › could not refresh airflow — leaving the current digest in place"; \
	  fi; \
	  if kubectl -n $(NAMESPACE) get deploy superset >/dev/null 2>&1; then \
	    WRITE_MANIFEST=0 APP=superset NS=$(NAMESPACE) NOWAIT=$(NOWAIT) TAG=$(REFRESH_TAG) bash scripts/pin-image.sh || \
	      echo "  › could not refresh superset — leaving the current digest in place"; \
	  fi; \
	fi

dev-watch: _context ## Follow one image's `dev` tag and roll it when CI publishes (APP=nova INTERVAL=15 ONESHOT=1 for a timer)
	@APP=$(APP) NS=$(NAMESPACE) INTERVAL=$(INTERVAL) ONESHOT=$(ONESHOT) TAG=$(TAG) bash scripts/dev-watch.sh

dev-status: _context ## Show what the cluster runs against what the manifests pin
	@NS=$(NAMESPACE) TAG=$(TAG) bash scripts/dev-status.sh

check-cnpg-pin: ## Fail when the CloudNativePG chart pin leaves 0.28.x before the backup-plugin migration (platform#192)
	@python3 scripts/check_cnpg_pin.py

check-pins: ## Fail when the registry's `dev`/`demo` digest moved ahead of a checked-in pin, or the operator's loader pin differs
	@python3 scripts/check_pin_freshness.py
	@OPERATOR_DIR=$(OPERATOR_DIR) bash scripts/check-operator-pins.sh
	@OPERATOR_DIR=$(OPERATOR_DIR) python3 scripts/check_golden_image.py

.PHONY: check-chart-upstream
check-chart-upstream: ## Every pinned chart version is still published upstream (needs network)
	@python3 scripts/check_chart_upstream.py

# The release row. `scripts/tests/test_verify_release.py` reads the Makefile target of the same
# name as the table entry, so the row and `make check-chart-upstream` are two names for one check.
.PHONY: verify-chart-upstream
verify-chart-upstream: ## The release row of check-chart-upstream (needs network)
	@python3 scripts/check_chart_upstream.py

check-hub-config: ## Fail when the notebook config disagrees with itself: the two values files, the culler, Nova's countdown
	@python3 scripts/check-hub-config.py

build-superset-image: ## Build the Superset image (ghcr.io/stardelt/superset:dev)
	@echo "› building $(SUPERSET_IMAGE)"
	@docker build -t $(SUPERSET_IMAGE) -f images/superset/Dockerfile images/superset

push-superset-image: ## Push the Superset image to ghcr.io
	@echo "› pushing $(SUPERSET_IMAGE)"
	@docker push $(SUPERSET_IMAGE)

build-jupyter-image: ## Build the Jupyter single-user image (ghcr.io/stardelt/jupyter-singleuser:dev)
	@echo "› building $(JUPYTER_IMAGE) (library and demos from this checkout)"
	@docker build -t $(JUPYTER_IMAGE) \
	  --build-context stardelt-python=../python --build-context stardelt-demos=../demos \
	  --build-arg STARDELT_RUNTIME=$(shell date +%Y.%m) \
	  -f images/jupyter/Dockerfile images/jupyter

push-jupyter-image: ## Push the Jupyter single-user image to ghcr.io
	@echo "› pushing $(JUPYTER_IMAGE)"
	@docker push $(JUPYTER_IMAGE)

# ---------------------------------------------------------------------------
# Published notebooks — the versioned bucket Nova writes notebook versions to
# (platform#290). The version, not the key, is what a scheduled notebook pins
# (spike #268 B1: byte-stable across overwrites, deletes and gateway restarts).
# The SeaweedFS chart's bucket hook only creates buckets, so this calls the S3
# API with the platform identity; re-running prints the same bucket/state line.
# ---------------------------------------------------------------------------
.PHONY: notebooks-bucket
notebooks-bucket: _context ## Create the versioned `notebooks` bucket for published notebooks (idempotent)
	@NAMESPACE=$(NAMESPACE) bash scripts/create-notebooks-bucket.sh

# The destination of the `lakehouse-backup` CronJob (manifests/object-store-backup.yaml): a
# plain bucket, no versioning (the sync is append-only). Without it every run of the job fails.
.PHONY: backup-bucket
backup-bucket: _context ## Create the `lakehouse-backup` bucket, the archive's destination (idempotent)
	@NAMESPACE=$(NAMESPACE) BUCKET=lakehouse-backup bash scripts/create-plain-bucket.sh

# The bucket of the volumes gateway (#92): the files of every `Volume` live under `<catalog>/<name>/`.
# Plain bucket, no versioning.
.PHONY: volumes-bucket
volumes-bucket: _context ## Create the `volumes` bucket, where Volume files live (idempotent)
	@NAMESPACE=$(NAMESPACE) BUCKET=volumes bash scripts/create-plain-bucket.sh

# ---------------------------------------------------------------------------
# Port-forwards
# ---------------------------------------------------------------------------
pf: ## Open port-forwards to in-cluster services
	@NAMESPACE=$(NAMESPACE) bash scripts/port-forwards.sh

# The object store's own web UI for cluster administrators (decision D28): a port-forward, nothing is exposed.
seaweedfs-admin: _context ## Open the object store's admin UI on http://127.0.0.1:23646 (login: Secret seaweedfs-admin-ui)
	@echo "› http://127.0.0.1:23646 — user admin; password: kubectl -n $(NAMESPACE) get secret seaweedfs-admin-ui -o jsonpath='{.data.password}' | base64 -d"
	@kubectl -n $(NAMESPACE) port-forward svc/seaweedfs-admin 23646:23646

# ---------------------------------------------------------------------------
# Hetzner k3s development cluster
# ---------------------------------------------------------------------------
dev-up: ## Provision the Hetzner k3s dev cluster (needs HCLOUD_TOKEN)
	@bash dev/hetzner-k3s/provision.sh

dev-down: ## Destroy the Hetzner k3s dev cluster
	@bash dev/hetzner-k3s/destroy.sh

dev-dns: ## Point the playground hostname (and wildcard) at the dev node
	@KUBECONFIG="$${KUBECONFIG:-$$HOME/.kube/stardelt-dev.yaml}"; \
	 IP=$$(kubectl --kubeconfig "$$KUBECONFIG" config view --minify -o jsonpath='{.clusters[0].cluster.server}' | sed -E 's#https://##; s#:.*##'); \
	 HOST="$${INGRESS_HOST:-alpha.dev.stardelt.io}"; \
	 echo "› $$HOST → $$IP"; \
	 IP="$$IP" NAME="$$HOST" bash dev/cloudflare-dns.sh upsert

dev-dns-down: ## Remove the playground DNS records
	@HOST="$${INGRESS_HOST:-alpha.dev.stardelt.io}"; \
	 NAME="$$HOST" bash dev/cloudflare-dns.sh delete

step-notebooks: install-notebooks ## JupyterHub (the notebooks) and the bucket they publish into

step-spark: install-spark ## The Spark runtime catalogue and the stream/janitor pieces a SparkCluster needs

step-spark-operator: install-spark-operator ## The Kubeflow Spark Operator (StreamApp runtime)

step-kafka: install-kafka ## The streaming bus (Strimzi + one KRaft Kafka)

# ---------------------------------------------------------------------------
# One command installs, one command upgrades (platform#422). The flow is
# scripts/platform.sh; these targets are its short names.
# ---------------------------------------------------------------------------
.PHONY: platform platform-dry-run platform-idempotence upgrade upgrade-idempotence

platform: ## Install the whole platform — one command, no arguments
	@bash scripts/platform.sh install

upgrade: ## Upgrade to this release: the pins move, the schemas migrate, the verify targets run
	@bash scripts/platform.sh upgrade

platform-dry-run: ## Show what the install would do — nothing is written
	@bash scripts/platform.sh install --check

platform-idempotence: ## Prove the install is idempotent: run it again, no resource version moves
	@bash scripts/platform.sh check install

upgrade-idempotence: ## Prove the upgrade is safe to run twice: run it again, no resource version moves
	@bash scripts/platform.sh check upgrade

# Create/refresh ConfigMap with openbao-connections script and templates for group sync (platform#483)
openbao-group-policies-config: _context
	@kubectl -n $(NAMESPACE) create configmap openbao-group-policies-script \
		--from-file=openbao-connections.sh=scripts/openbao-connections.sh \
		--from-file=sync.sh=scripts/sync-openbao-group-policies.sh \
		--from-file=connections-group.hcl=scripts/openbao-policies/connections-group.hcl \
		--from-file=connections-user.hcl=scripts/openbao-policies/connections-user.hcl \
		--from-file=connections-admin.hcl=scripts/openbao-policies/connections-admin.hcl \
		--from-file=connections-platform-read.hcl=scripts/openbao-policies/connections-platform-read.hcl \
		--from-file=connections-breakglass.hcl=scripts/openbao-policies/connections-breakglass.hcl \
		--from-file=breakglass-role.json=scripts/openbao-policies/breakglass-role.json \
		--dry-run=client -o yaml | kubectl apply -f - >/dev/null
	@echo "› openbao-group-policies script/configmap refreshed"

# The platform-namespace Spark leftovers of an install before #1112 slice 7 (#3085); the
# operator twin is the cleanup block of provision.rs::ensure_spark. `install-spark` runs it.
.PHONY: spark-platform-namespace-cleanup
spark-platform-namespace-cleanup: _context ## Delete the Spark driver identities, janitor and guard bindings left in the platform namespace
	@NAMESPACE=$(NAMESPACE) bash scripts/spark-platform-namespace-cleanup.sh

# Fill the janitor's script ConfigMap (platform#1173): the file stays a real script under
# scripts/ so `bash -n` and shellcheck see it, and the CronJob mounts this copy.
spark-confmap-janitor-config: _context
	@kubectl -n $(NAMESPACE) create configmap spark-confmap-janitor-script \
		--from-file=spark-confmap-janitor.sh=scripts/spark-confmap-janitor.sh \
		--dry-run=client -o yaml | kubectl apply -f - >/dev/null
	@echo "› spark-confmap-janitor script/configmap refreshed"
