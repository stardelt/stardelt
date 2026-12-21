# Moving Superset and Airflow metadata databases

Part of the [stardelt-platform](../README.md) manual.

Superset and Airflow keep their metadata (dashboards, datasets, saved queries,
run history, users) in PostgreSQL. Slice (a) of #3275 moved both databases to
CloudNative-PG `Cluster`s (`superset-pg` and `airflow-pg`) and pointed the
install paths at them; the data itself stayed in the old Bitnami StatefulSets.
This page is the manual, one-time cutover runbook that moves the rows with
`pg_dump` / `pg_restore`, using `scripts/migrate-metadata-db.sh` (target
`make migrate-metadata-db`).

**Not called by install.** The migration is never run by `make install`,
`make upgrade`, `make step-*`, the umbrella chart or a CronJob. Run it by hand,
in the window below.

## What moves

| App | Old (Bitnami StatefulSet) | New (CloudNative-PG Cluster) |
|---|---|---|
| Superset | pod `superset-postgresql-0`, Service `superset-postgresql:5432`, database/user `superset`/`superset`, PVC `data-superset-postgresql-0` | Cluster `superset-pg`, Service `superset-pg-rw`, database/owner `superset`, Secret `superset-pg-app` |
| Airflow | pod `airflow-postgresql-0`, Service `airflow-postgresql:5432`, database/user `postgres`/`postgres`, PVC `data-airflow-postgresql-0` | Cluster `airflow-pg`, Service `airflow-pg-rw`, database/owner `airflow`, Secret `airflow-pg-app` |

The old password comes from the existing app Secret: `superset-env` key
`DB_PASS` for Superset, `airflow-postgresql` key `postgres-password` for
Airflow. The new credentials come from the CNPG-generated Secret
`<app>-pg-app`. The script serves both to a scratch pod through a temporary
Secret (applied server-side, so no `last-applied-configuration` annotation) as
Secret references; neither value appears in a pod spec, argv, annotation or
log.

## Creating the Clusters on an existing install

An install that predates slice (a) has neither `superset-pg` / `airflow-pg` nor
their `ObjectStore`s. Do **not** run `make step-superset` or `make step-airflow`
to create them yet: each step applies the Cluster **and** immediately
`helm upgrade`s the app with the slice (a) values, pointing it at the new,
empty database before the rows have moved.

`helm-values/airflow.yaml`, `helm-values/superset.yaml`,
`manifests/airflow-group-roles.yaml`, `manifests/superset-group-roles.yaml` and
`platform/chart/values.yaml` on `main` are post-cutover values (Secret
`airflow-pg-app` / `superset-pg-app`). Before the migration the live
Airflow/Superset Deployments and the group-role CronJobs must keep the old
`airflow-metadata` / Superset Secrets and their old image digests: do not
`kubectl apply` those manifests, do not run `pin-image.sh` for those apps, and
treat `verify-pins.sh`'s pre-cutover FAIL rows as expected until `make
step-airflow` / `make step-superset` run after the migration.

Instead, apply the Clusters and their backup configuration directly. The
barman-cloud plugin is already installed; this sequence touches neither the old
StatefulSets nor the running apps:

```sh
cd platform
kubectl apply -f manifests/cnpg-objectstore.yaml          # adds superset-pg-backups, airflow-pg-backups
kubectl apply -f manifests/superset-pg.yaml manifests/airflow-pg.yaml
make verify-backup-config PG_CLUSTER=superset-pg
make verify-backup-config PG_CLUSTER=airflow-pg
kubectl -n stardelt wait --for=condition=Ready --timeout=300s cluster/superset-pg
kubectl -n stardelt wait --for=condition=Ready --timeout=300s cluster/airflow-pg
```

Only after both Clusters are Ready and backed up does the migration start.
`make step-superset` and `make step-airflow` run **after** the migration
succeeds, to roll the apps onto the populated Clusters.

## When to run

- While the old StatefulSets still hold the data, and **before** the slice (c)
  umbrella chart values take over.
- After the slice (a) Clusters are Ready (above).
- With the Superset and Airflow app pods scaled to 0 and the two 5-minute
  group-role CronJobs suspended, so nothing writes during the dump:

  ```sh
  kubectl -n stardelt patch cronjob superset-group-roles airflow-group-roles \
    -p '{"spec":{"suspend":true}}'
  ```

  Scale the app workloads to `--replicas=0`, and do **not** scale
  `sts/superset-postgresql` or `sts/airflow-postgresql` — the migration and the
  pre-cutover dump need those pods running:

  ```sh
  kubectl -n stardelt scale \
    deploy/superset deploy/superset-worker \
    deploy/airflow-api-server deploy/airflow-scheduler \
    deploy/airflow-dag-processor deploy/airflow-triggerer deploy/airflow-statsd \
    --replicas=0
  ```

  The script's preflight also refuses to start while a Superset/Airflow or
  group-role pod is Running or Pending, or while either group-role CronJob is
  not suspended. Unsuspend the CronJobs after `make step-*`:

  ```sh
  kubectl -n stardelt patch cronjob superset-group-roles airflow-group-roles \
    -p '{"spec":{"suspend":false}}'
  ```

**Back up the old databases first** (the #3275 maintainer condition is to back
up first on the lab). Slice (a) rewired the `superset-pg-dump` /
`airflow-pg-dump` CronJobs to the new CNPG Clusters (`PGHOST` is
`superset-pg-rw` / `airflow-pg-rw`), so `make backups` and `make verify-pgdump`
at cutover time check the new, empty side — they do **not** dump or verify the
Bitnami databases that hold the rows. This pre-cutover dump replaces that
ticket step: take a custom-format dump of each old pod, copy it off the
cluster into a private directory **outside** the repository (`0600`), and
check that `pg_restore --list` reads it (the password goes over stdin, never on
a command line):

```sh
cd platform
DUMP_DIR="${HOME}/stardelt-cutover-$(date -u +%Y%m%dT%H%M%SZ)"
install -d -m 700 "$DUMP_DIR"

kubectl -n stardelt get secret superset-env -o jsonpath='{.data.DB_PASS}' | base64 -d | \
  kubectl -n stardelt exec -i superset-postgresql-0 -- sh -ec \
  'IFS= read -r PGPASSWORD || true; export PGPASSWORD; pg_dump --format=custom --no-owner --no-privileges -U superset -d superset -f /tmp/superset-pre-cutover.dump'
kubectl -n stardelt cp superset-postgresql-0:/tmp/superset-pre-cutover.dump "$DUMP_DIR/superset-pre-cutover.dump"
kubectl -n stardelt exec superset-postgresql-0 -- rm -f /tmp/superset-pre-cutover.dump

kubectl -n stardelt get secret airflow-postgresql -o jsonpath='{.data.postgres-password}' | base64 -d | \
  kubectl -n stardelt exec -i airflow-postgresql-0 -- sh -ec \
  'IFS= read -r PGPASSWORD || true; export PGPASSWORD; pg_dump --format=custom --no-owner --no-privileges -U postgres -d postgres -f /tmp/airflow-pre-cutover.dump'
kubectl -n stardelt cp airflow-postgresql-0:/tmp/airflow-pre-cutover.dump "$DUMP_DIR/airflow-pre-cutover.dump"
kubectl -n stardelt exec airflow-postgresql-0 -- rm -f /tmp/airflow-pre-cutover.dump

chmod 600 "$DUMP_DIR"/*.dump
ls -l "$DUMP_DIR"
pg_restore --list "$DUMP_DIR/superset-pre-cutover.dump" >/dev/null
pg_restore --list "$DUMP_DIR/airflow-pre-cutover.dump" >/dev/null
find "$(git -C .. rev-parse --show-toplevel)" -name '*.dump' -print   # expect no output
```

Keep both archives outside the cluster in secure storage and delete the local
copies once they are stored. Without that snapshot, the old
`data-superset-postgresql-0` / `data-airflow-postgresql-0` PVCs (kept for 7
days, below) are the only safety net for the source data.

## Migration commands

Both apps:

```sh
cd platform
CONFIRM=yes make migrate-metadata-db
```

One app at a time (the script takes the same path and prints the same lines
for the selected app):

```sh
cd platform
APP=superset CONFIRM=yes make migrate-metadata-db
APP=airflow CONFIRM=yes make migrate-metadata-db
```

Without `CONFIRM=yes` the script exits 2 with usage and touches nothing. It
also exits 1 without creating a pod when the Cluster is missing or not Ready,
or the old pod, old PVC or `<app>-pg-app` Secret is missing.

Then roll the apps onto the populated Clusters:

```sh
cd platform
make step-superset
make step-airflow
```

## What the script checks and prints

For each selected app the script:

1. Runs a read-only preflight: Cluster `<app>-pg` exists and is Ready, old pod
   `<app>-postgresql-0` exists, old PVC `data-<app>-postgresql-0` exists,
   Secret `<app>-pg-app` exists, CronJob `<app>-group-roles` is suspended, no
   Superset/Airflow or group-role pod is Running or Pending, and no leftover
   `migrate-metadata-<app>` pod or `migrate-metadata-<app>-creds` Secret exists.
2. Creates a scratch pod `migrate-metadata-<app>` with the pinned CNPG
   PostgreSQL image (`ghcr.io/cloudnative-pg/postgresql:18.7-system-trixie@…`)
   and temporary credential Secret `migrate-metadata-<app>-creds` (the two
   passwords only as Secret references), both deleted and waited for by the
   cleanup trap on success and on failure. A cleanup failure exits 1 without
   printing PASS.
3. Counts tables in the target database with
   `select count(*) from information_schema.tables where table_schema not in
   ('pg_catalog','information_schema')`. The target must be empty (`0` tables),
   otherwise it stops before dumping and names the database to drop and
   recreate on the Cluster. It counts the old database the same way and stops
   if it has no tables.
4. Runs `pg_dump --format=custom --no-owner --no-privileges` into the pod's
   transient emptyDir, then `pg_restore --no-owner --no-privileges
   --exit-on-error --single-transaction` into the new database. A failure of
   either step exits 1 naming the app; `--single-transaction` leaves the target
   empty after a failed restore.
5. Recounts the new database and requires the count to equal the old database's
   count (and be greater than 0). On success it prints one line per app such as
   `superset: moved 27 tables (superset-postgresql-0 -> superset-pg-rw)`, then
   `migrate-metadata-db: PASS (superset=27 tables, airflow=27 tables)`, and the
   reminder that the old PVC stays for 7 days.

Exit status is 0 only when every selected app moved, the table counts match and
cleanup succeeded.

A failed `pg_restore` with `--single-transaction` leaves the target empty, so
a re-run is possible after fixing the cause. A post-restore table-count
mismatch or an interrupted run can leave a populated target; a later run then
reports `target <app>-pg is not empty (N tables) — drop and recreate database
<db> ...`. The `<app>-pg-app` role has no `CREATEDB`; use the Cluster's
superuser inside its primary pod:

```sh
kubectl -n stardelt exec superset-pg-1 -c postgres -- \
  psql -U postgres -d postgres -c 'DROP DATABASE superset; CREATE DATABASE superset OWNER superset;'
```

(and the same for `airflow-pg-1` / database `airflow`), then re-run
`APP=superset CONFIRM=yes make migrate-metadata-db` (or `APP=airflow`). If one
app already succeeded under `APP=all`, re-run only the failing app — the
populated app will fail the empty-target check first — or drop only that app's
database as above.

A `SIGKILL` cannot run the cleanup trap; if the script was killed hard, delete
`migrate-metadata-<app>` and `migrate-metadata-<app>-creds` by hand before
re-running (the preflight refuses while they exist).

## What it does not do

- It does not delete, patch or scale the old StatefulSets, old Services, old
  PVCs or old app Secrets.
- It does not compare rows — only the table count. Look at the apps after
  switching them over.
- It does not keep a backup of the old rows: the archive is deleted with the
  scratch pod. Take the old-database `pg_dump` above before the cutover; the
  retained old PVCs are the other safety net.
- The old PVCs `data-superset-postgresql-0` and `data-airflow-postgresql-0`
  stay for 7 days and are deleted in a later #3275 slice after a verified
  backup. The `pg_dump` CronJobs and old Secrets stay until that slice too.
- It does not change the umbrella chart values; backing up the new Clusters
  afterwards is CloudNative-PG's job (`superset-pg-daily`,
  `airflow-pg-daily`, WAL archiving with 14-day retention).

## Rollback

The old StatefulSets, Services, Secrets and PVCs are untouched, so the old
databases remain intact. To roll back, scale the app pods back to 0, switch the
app values back to the Bitnami database, and `helm upgrade` the releases from
those values (`make step-superset` / `make step-airflow` from a checkout at a
revision with the Bitnami values, or re-apply the previous release values),
then scale the apps up. The new Clusters can be left in place or dropped; no
old object was deleted.
