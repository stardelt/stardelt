#!/usr/bin/env bash
# Pin a deployment to the newest published digest of an image tag.
#
#   ./scripts/pin-image.sh nova              # ghcr.io/stardelt/nova:dev → namespace stardelt
#   ./platform/scripts/pin-image.sh nova     # from the repository root, same as below
#   ./scripts/pin-image.sh stardelt-operator stardelt main
#   ./scripts/pin-image.sh stardelt-operator            # also verifies the golden values in the live binary
#   APP=trino NS=lab TAG=v480 ./scripts/pin-image.sh
#   ./scripts/pin-image.sh airflow           # the loader (`:demo`, airflow-api-server, three files)
#   WRITE_MANIFEST_ONLY=1 ./scripts/pin-image.sh jupyter   # the notebook image, three files, no cluster
#   ./scripts/pin-image.sh superset          # the BI image: two files, three live objects (web, worker, group-roles CronJob)
#   SYNC_CHART=0 ./scripts/pin-image.sh stardelt-operator   # image + CRDs only, no helm render
#
# Why this exists: a moving tag is not an upgrade path. CI publishes `dev` on
# every merge to main, but a node that already has layers for that tag can keep
# serving the older image after a pod restart, so "the tag moved" and "the
# cluster changed" are different events. Deployments pin digests; this resolves
# the tag to its current digest in the registry and applies that.
#
# Works for public packages anonymously, and for private ones with `gh` logged
# in (the token is passed to the registry, never printed).
set -euo pipefail

# Every path below is relative to platform/ (manifests/, helm-values/, chart/files/). Resolve
# them from this script rather than the caller's cwd: from the repository root the old form
# rolled the Deployment and then died on the first file edit, leaving the two halves apart.
cd "$(dirname "${BASH_SOURCE[0]}")/.."

# The deployment an app runs in, when it is not named after the app. Spark has none: the
# shared `spark-connect` server is gone (#1829), and `pin-image.sh spark` writes the runtime
# catalogue, its fixture and the loader, plus the live ConfigMap. `DEPLOY=` still overrides.
deployment_for() {
  case "$1" in
    spark)   echo "" ;;
    delta-snapshot|delta-copy|dbt|agent) echo "" ;;
    airflow) echo "airflow-api-server" ;;
    jupyter) echo "" ;;
    *)       echo "$1" ;;
  esac
}

# The tag an app publishes, when it is not `dev`: the Airflow loader is built by
# stardelt-demos and published as `demo`, as are the demo tool images. `TAG=` still
# overrides it.
default_tag() {
  case "$1" in
    airflow|delta-snapshot|delta-copy|dbt) echo "demo" ;;
    *)       echo "dev" ;;
  esac
}

# The image an app publishes, when it is not the app name: the notebook image is
# `jupyter-singleuser`.
image_name() {
  case "$1" in
    jupyter) echo "jupyter-singleuser" ;;
    *)       echo "$1" ;;
  esac
}

APP="${1:-${APP:-nova}}"
NS="${2:-${NS:-stardelt}}"
TAG="${3:-${TAG:-$(default_tag "$APP")}}"
REGISTRY="${REGISTRY:-ghcr.io}"
OWNER="${OWNER:-stardelt}"
REPO="$OWNER/$(image_name "$APP")"
DEPLOY="${DEPLOY:-$(deployment_for "$APP")}"
CONTAINER="${CONTAINER:-}"

for tool in curl kubectl; do
  command -v "$tool" >/dev/null || { echo "$tool is required" >&2; exit 1; }
done

# Anonymous pull token first; GHCR issues one for public packages without auth.
token=$(curl -fsS "https://$REGISTRY/token?scope=repository:$REPO:pull&service=$REGISTRY" 2>/dev/null \
  | sed -n 's/.*"token":"\([^"]*\)".*/\1/p') || token=""

accept="application/vnd.oci.image.index.v1+json,application/vnd.docker.distribution.manifest.list.v2+json,application/vnd.docker.distribution.manifest.v2+json"

resolve() {
  curl -fsSI -H "Authorization: Bearer $1" -H "Accept: $accept" \
    "https://$REGISTRY/v2/$REPO/manifests/$TAG" 2>/dev/null \
    | tr -d '\r' | awk 'tolower($1)=="docker-content-digest:" {print $2}'
}

digest=$(resolve "$token" || true)

if [ -z "$digest" ] && command -v gh >/dev/null; then
  # Private package: the gh token carries read:packages for GHCR.
  gh_user=$(gh api user --jq .login 2>/dev/null || true)
  gh_token=$(gh auth token 2>/dev/null || true)
  if [ -n "$gh_user" ] && [ -n "$gh_token" ]; then
    basic=$(printf '%s:%s' "$gh_user" "$gh_token" | base64 | tr -d '\n')
    private_token=$(curl -fsS -H "Authorization: Basic $basic" \
      "https://$REGISTRY/token?scope=repository:$REPO:pull&service=$REGISTRY" 2>/dev/null \
      | sed -n 's/.*"token":"\([^"]*\)".*/\1/p') || private_token=""
    [ -n "$private_token" ] && digest=$(resolve "$private_token" || true)
  fi
fi

if [ -z "$digest" ]; then
  # Never substitute a constant here: the pin would silently stop moving (platform#530 added one
  # for the operator that was already a build behind). A tag that cannot be resolved is an error.
  echo "$REGISTRY/$REPO:$TAG not resolvable (private package needs read:packages?)" >&2
  exit 1
fi

# `PRINT_DIGEST=1` answers "what would you pin?" and touches nothing — `make dev-watch`
# and the CI checks read it. It exits before the first kubectl call, so it works without
# a cluster.
if [ "${PRINT_DIGEST:-0}" = "1" ]; then
  printf '%s\n' "$digest"
  exit 0
fi

# `WRITE_MANIFEST_ONLY=1` rewrites the pinned files and exits without a cluster: the weekly
# pin rollup (scripts/pin-rollup.sh) runs on a GitHub runner with no kubeconfig and needs
# the airflow writer below, which needs only the digest (platform#739).
CRDS_DIR=""
if [ "${WRITE_MANIFEST_ONLY:-0}" = "1" ]; then
  echo "› ${DEPLOY:+$NS/$DEPLOY: }manifest only (no cluster)"
fi

if [ "${WRITE_MANIFEST_ONLY:-0}" != "1" ] && [ -n "$DEPLOY" ]; then

if [ -z "$CONTAINER" ]; then
  CONTAINER=$(kubectl -n "$NS" get deploy "$DEPLOY" -o jsonpath='{.spec.template.spec.containers[0].name}')
fi

current=$(kubectl -n "$NS" get deploy "$DEPLOY" -o jsonpath="{.spec.template.spec.containers[?(@.name=='$CONTAINER')].image}")
# The reference keeps the tag for readability and adds the digest the kubelet resolves
# (`repo:dev@sha256:…`), the same form the manifests carry: the two must agree, or
# every `kubectl apply` flips the pod spec and rolls the pods for nothing.
pinned="$REGISTRY/$REPO:$TAG@$digest"
echo "› $NS/$DEPLOY $CONTAINER"
echo "    now:  $current"
echo "    new:  $pinned"

# Which CRD schema moves with the image: the one the image was built from, not whatever the
# operator checkout happens to have. The digest comes from the registry (the build of the
# merge on `origin/main`), so the schema must come from the same commit; a checkout that is
# behind applies an old schema and the dry run passes against the old files (platform#588:
# the image moved to a build whose `spec.stopped` the cluster's CRD did not have).
# ALLOW_STALE_CRDS=1 is the only way to accept the working tree while it is behind, and it
# names both revisions.
CRDS_DIR=""
CRDS_TMP=""
if [ "$APP" = "stardelt-operator" ] && [ "${APPLY_CRDS:-1}" = "1" ]; then
  op_dir="${OPERATOR_DIR:-../operator}"
  crds="$op_dir/chart/crds"
  if [ -d "$crds" ] && git -C "$op_dir" rev-parse --git-dir >/dev/null 2>&1; then
    head_rev=$(git -C "$op_dir" rev-parse HEAD)
    main_ref=""
    for ref in origin/main origin/master; do
      if git -C "$op_dir" rev-parse --verify --quiet "$ref" >/dev/null; then
        main_ref="$ref"
        break
      fi
    done
    if [ -n "$main_ref" ]; then
      main_rev=$(git -C "$op_dir" rev-parse "$main_ref")
      if [ "$head_rev" != "$main_rev" ]; then
        if [ "${ALLOW_STALE_CRDS:-0}" = "1" ]; then
          echo "  › WARNING: $op_dir is at ${head_rev:0:7}, $main_ref is ${main_rev:0:7} — applying the working tree's CRDs (ALLOW_STALE_CRDS=1)" >&2
        else
          CRDS_TMP=$(mktemp -d)
          trap 'rm -rf "$CRDS_TMP"' EXIT
          git -C "$op_dir" archive "$main_ref" chart/crds | tar -x -C "$CRDS_TMP"
          crds="$CRDS_TMP/chart/crds"
          echo "  › CRDs from $main_ref ${main_rev:0:7} (the checkout is at ${head_rev:0:7})"
        fi
      fi
    fi
  fi
  CRDS_DIR="$crds"
fi

# Validate the operator's CRDs before the image moves. `set -euo pipefail` turns a
# refused dry run into an immediate exit, so a CRD the API server rejects (platform#555:
# "estimated rule cost exceeds budget") cannot leave the cluster on a new binary with
# the old schema.
if [ -n "$CRDS_DIR" ]; then
  if [ -d "$CRDS_DIR" ]; then
    kubectl apply --server-side --force-conflicts --dry-run=server -f "$CRDS_DIR" >/dev/null
    echo "  › CRDs pass a server-side dry run"
  fi
fi

# #1126: an upgrade whose session died leaves the release `pending-*`, and helm then refuses
# every later one ("another operation is in progress") — after this script has already moved
# the Deployment. Stop before it moves. `helm status` failing means no release exists yet.
if [ "$APP" = "stardelt-operator" ] && [ "${SYNC_CHART:-1}" = "1" ]; then
  status_file="$(mktemp)"
  if helm -n "$NS" status stardelt-operator -o json >"$status_file" 2>/dev/null; then
    if ! python3 scripts/check_helm_release.py "$status_file"; then
      rm -f "$status_file"
      exit 1
    fi
  fi
  rm -f "$status_file"
fi

# The deployment and the manifest are updated independently: skipping the first because the
# cluster already matches must not skip the second, or the manifest keeps the old digest and
# the next `kubectl apply` puts it back. (That hole shipped once — the early exit said
# "already pinned" and left the file alone.)
# Compare the digests, not the strings: a reference without the tag names the same
# image, so it is already pinned and the pods are left alone.
current_digest=$(printf '%s' "$current" | sed -n 's/.*@\(sha256:[0-9a-f]*\)$/\1/p')

if [ "$current_digest" = "$digest" ]; then
  echo "already pinned"
else
  kubectl -n "$NS" set image "deploy/$DEPLOY" "$CONTAINER=$pinned" >/dev/null
  if [ "${NOWAIT:-0}" = "1" ]; then
    echo "  › not waiting for the rollout (NOWAIT=1)"
  else
    kubectl -n "$NS" rollout status "deploy/$DEPLOY" --timeout="${TIMEOUT:-300s}"
  fi
fi

# Superset serves one image from three objects: the web Deployment above, the Celery
# worker Deployment and the group-roles CronJob. `deployment_for` names one, so a pin
# used to move the web pod alone while the worker and the job kept the old build
# (platform#902). Do it here, outside the "already pinned" branch: that branch must
# never skip them, and this runs on every pin, not only on the first one.
if [ "$APP" = "superset" ]; then
  moved=""
  # Container names are surface names, not guesses: the chart runs the worker's
  # container as `superset`, the CronJob calls its container `sync`.
  if kubectl -n "$NS" get deploy superset-worker >/dev/null 2>&1; then
    kubectl -n "$NS" set image deploy/superset-worker "superset=$pinned" >/dev/null
    moved="$moved $NS/superset-worker"
  fi
  if kubectl -n "$NS" get cronjob superset-group-roles >/dev/null 2>&1; then
    kubectl -n "$NS" set image cronjob/superset-group-roles "sync=$pinned" >/dev/null
    moved="$moved $NS/superset-group-roles"
  fi
  if [ -n "$moved" ]; then
    echo "›$moved: image set to …@${digest:0:19}…"
    if [ "${NOWAIT:-0}" != "1" ] && kubectl -n "$NS" get deploy superset-worker >/dev/null 2>&1; then
      kubectl -n "$NS" rollout status deploy/superset-worker --timeout="${TIMEOUT:-300s}"
    fi
  fi
fi

# Airflow serves one image from four Deployments and only the API server runs DAGs for a request:
# the scheduler imports them and builds every task pod, so a loader pin that moves the API server
# alone leaves scheduled pipelines on the old code (platform#1460's label never reached a pod).
# Container names are the chart's: scheduler, dag-processor, triggerer.
if [ "$APP" = "airflow" ]; then
  moved=""
  for d in scheduler:airflow-scheduler dag-processor:airflow-dag-processor triggerer:airflow-triggerer; do
    container="${d%%:*}"; deploy="${d##*:}"
    if kubectl -n "$NS" get deploy "$deploy" >/dev/null 2>&1; then
      kubectl -n "$NS" set image "deploy/$deploy" "$container=$pinned" >/dev/null
      moved="$moved $NS/$deploy"
    fi
  done
  if [ -n "$moved" ]; then
    echo "›$moved: image set to …@${digest:0:19}…"
    # The KubernetesExecutor's task-pod image is a second copy of this pin
    # (`AIRFLOW__KUBERNETES_EXECUTOR__WORKER_CONTAINER_TAG`, rendered by the chart and pinned in
    # helm-values/airflow.yaml). A `kubectl set image` leaves it on the previous digest until a
    # `helm upgrade`, so a run's pods execute the loader code of the last full install (#1021).
    # Only the main container carries the tag: a bare `kubectl set env deploy/…` writes every
    # container of the pod template, including the chart's `*-log-groomer` sidecar, which
    # launches no task pod and whose env a later `helm upgrade` leaves behind (#2374).
    for pair in api-server:airflow-api-server scheduler:airflow-scheduler dag-processor:airflow-dag-processor triggerer:airflow-triggerer; do
      container="${pair%%:*}"; deploy="${pair##*:}"
      if kubectl -n "$NS" get deploy "$deploy" >/dev/null 2>&1; then
        kubectl -n "$NS" set env "deploy/$deploy" --containers="$container" \
          "AIRFLOW__KUBERNETES_EXECUTOR__WORKER_CONTAINER_TAG=$TAG@$digest" >/dev/null
        echo "›$NS/$deploy: worker tag $TAG@${digest:0:19}…"
      fi
    done
    if [ "${NOWAIT:-0}" != "1" ]; then
      for deploy in airflow-scheduler airflow-dag-processor airflow-triggerer; do
        kubectl -n "$NS" get deploy "$deploy" >/dev/null 2>&1 && \
          kubectl -n "$NS" rollout status "deploy/$deploy" --timeout="${TIMEOUT:-300s}"
      done
    fi
  fi
fi

fi # WRITE_MANIFEST_ONLY

# Keep the manifest in step, or the next `kubectl apply` puts the mutable tag back and a
# stale cached layer can serve an older image (that happened four times in one day, twice
# during an apply that looked like a no-op). The reference keeps the tag for readability
# and adds the digest the kubelet actually resolves: `:dev@sha256:…`.
#
# `WRITE_MANIFEST=0` skips this half and only moves the cluster: that is the fast dev
# loop (`make dev-refresh`), where the repository should not be dirtied for every merge
# on `main`. The stable path (`make pin-images`) is the one that writes the manifests,
# so a reproducible install still carries the digests it was tested with.
#
# The operator's image line is `tag:` under `image:` (helm-values/operator.yaml), not
# `image:`; its writer is the branch below.
case "$APP" in
  nova)  manifest="${MANIFEST:-manifests/nova-deployment.yaml}" ;;
  stardelt-operator) manifest="${MANIFEST:-helm-values/operator.yaml}" ;;
  *)     manifest="${MANIFEST:-}" ;;
esac

# The runtime catalogue is the platform's Spark image reference since #1828: the operator's
# SparkCluster reads it, and `make install-spark-demo`, `verify-spark-pod-guard`,
# `verify-spark-demo-sandbox`, the digest checks and `check_pin_freshness.py` read it too.
# Two more copies follow it in this one script, so a manual pin and the rollup cannot move
# one without the others (platform#998, #1083, #209). The shared server's manifest went with
# #1829, so this block is the whole spark writer.
if [ "${WRITE_MANIFEST:-1}" = "1" ] && [ "$APP" = "spark" ]; then
  python3 - "$REGISTRY/$REPO" "$digest" <<'PYEOF'
import re, sys


def write(repo, digest):
  # The runtime catalogue carries the same image for the operator's SparkCluster;
  # `scripts/check-spark-runtimes.sh` compares the two and fails when they drift. Keep the
  # writer here so the manual pin and the rollup cannot move one file without the other
  # (platform#998).
  catalogue = "chart/files/spark-runtimes.json"
  ctext = open(catalogue).read()
  ctext, cn = re.subn(
      r'("image":\s*"ghcr\.io/stardelt/spark:[^\s@]+)@sha256:[0-9a-f]{64}"',
      lambda m: f'{m.group(1)}@{digest}"',
      ctext,
  )
  if cn != 1:
      sys.exit(f"expected exactly one spark image in {catalogue}, found {cn}")
  open(catalogue, "w").write(ctext)
  print(f"› {catalogue}: image pinned to {repo}:…@{digest[:19]}…")

  # The measured executor shape in the pod-guard check carries the same image; the check
  # compares it with the catalogue and refuses when they drift (#209).
  fixture = "scripts/fixtures/spark-executor-pod.yaml"
  ftext = open(fixture).read()
  ftext, fn = re.subn(
      r'(image:\s*ghcr\.io/stardelt/spark:[^\s@]+)@sha256:[0-9a-f]{64}',
      lambda m: f'{m.group(1)}@{digest}',
      ftext,
  )
  if fn != 1:
      sys.exit(f"expected exactly one spark image in {fixture}, found {fn}")
  open(fixture, "w").write(ftext)
  print(f"› {fixture}: image pinned to {repo}:…@{digest[:19]}…")

  # A `spark-pipeline` task's own pod runs the same image (`PIPELINE_SPARK_IMAGE` in
  # helm-values/airflow.yaml). `scripts/check-spark-image-pin.sh` refuses the two when they
  # differ, and the rollup only sees this copy through this writer, so a spark roll that
  # skips it fails its own lint (#1083).
  loader = "helm-values/airflow.yaml"
  lines = open(loader).read().splitlines(keepends=True)
  for at, line in enumerate(lines):
      if re.search(r"name: PIPELINE_SPARK_IMAGE$", line):
          for below in range(at + 1, len(lines)):
              if re.match(r"^\s*value:", lines[below]):
                  lines[below], ln = re.subn(
                      r"sha256:[0-9a-f]{64}", digest, lines[below]
                  )
                  if ln != 1:
                      sys.exit(
                          f"expected one digest on {loader}:{below + 1}, found {ln}"
                      )
                  open(loader, "w").writelines(lines)
                  print(f"› {loader}: PIPELINE_SPARK_IMAGE pinned to {repo}:…@{digest[:19]}…")
                  break
          else:
              sys.exit(f"no value line after PIPELINE_SPARK_IMAGE in {loader}")
          break
  else:
      sys.exit(f"no PIPELINE_SPARK_IMAGE marker in {loader}")


write(sys.argv[1], sys.argv[2])
PYEOF
fi

if [ "${WRITE_MANIFEST:-1}" = "1" ] && [ -n "$manifest" ] && [ -f "$manifest" ] && grep -qE "^\s+image: $REGISTRY/$REPO:" "$manifest"; then
  python3 - "$manifest" "$REGISTRY/$REPO" "$digest" "$APP" <<'PYEOF'
import re, sys
path, repo, digest, app = sys.argv[1:5]
text = open(path).read()

# The Deployment's own image.
text, replaced = re.subn(
    rf"(^\s+image: ){re.escape(repo)}:([^\s@]+)(?:@sha256:[0-9a-f]+)?\s*$",
    lambda m: f"{m.group(1)}{repo}:{m.group(2)}@{digest}",
    text,
    flags=re.M,
)

if replaced:
    open(path, "w").write(text)
    print(f"› {path}: image pinned to {repo}:…@{digest[:19]}…")
PYEOF
fi

# The catalogue is a live ConfigMap, not only a file: a SparkCluster reads
# `configmap/stardelt-spark-runtimes` to choose its image, so a pin that writes the file
# alone leaves every cluster on the image the ConfigMap was last applied with. Measured
# 2026-11-15: the file said 759b73cb…, the lab's ConfigMap said 1acae614… six days later.
# Render it exactly as `make install-spark` does (Makefile:619-621).
if [ "$APP" = "spark" ] && [ "${WRITE_MANIFEST_ONLY:-0}" != "1" ] \
   && kubectl -n "$NS" get configmap stardelt-spark-runtimes >/dev/null 2>&1; then
  # The resolved digest is written into the applied ConfigMap even when WRITE_MANIFEST=0
  # leaves the tracked catalogue untouched (`make dev-refresh`): applying the on-disk file
  # would put the previous digest back on the cluster.
  rendered="$(python3 - chart/files/spark-runtimes.json "$digest" <<'PYEOF'
import json, re, sys
data = json.load(open(sys.argv[1]))
digest = sys.argv[2]
count = 0
for entry in data.values():
    if isinstance(entry, dict) and isinstance(entry.get("image"), str):
        image, n = re.subn(
            r"^(ghcr\.io/stardelt/spark:[^\s@]+)@sha256:[0-9a-f]{64}$",
            lambda m: f"{m.group(1)}@{digest}",
            entry["image"],
        )
        if n:
            entry["image"] = image
            count += n
if count != 1:
    sys.exit(
        f"expected exactly one ghcr.io/stardelt/spark image in {sys.argv[1]}, found {count}"
    )
print(json.dumps({
    "apiVersion": "v1",
    "kind": "ConfigMap",
    "metadata": {"name": "stardelt-spark-runtimes"},
    "data": {key: json.dumps(value) for key, value in data.items()},
}))
PYEOF
)"
  kubectl -n "$NS" apply -f - >/dev/null <<<"$rendered"
  echo "› $NS/configmap stardelt-spark-runtimes: image set to …@${digest:0:19}…"
fi

if [ "${WRITE_MANIFEST:-1}" = "1" ] && [ "$APP" = "stardelt-operator" ] && [ -f "$manifest" ]; then
  python3 - "$manifest" "$digest" <<'PYEOF'
import re, sys
path, digest = sys.argv[1:3]
text = open(path).read()
text, replaced = re.subn(
    r"(^\s+tag:\s*[^\s@]+)(?:@sha256:[0-9a-f]+)?\s*$",
    lambda m: f"{m.group(1)}@{digest}",
    text,
    flags=re.M,
)
if replaced != 1:
    sys.exit(f"expected exactly one `tag:` line in {path}, found {replaced}")
open(path, "w").write(text)
print(f"› {path}: image pinned to …@{digest[:19]}…")
PYEOF
fi

if [ "${WRITE_MANIFEST:-1}" = "1" ] && [ "$APP" = "airflow" ]; then
  # The loader is pinned three times, in two files, and none of them matches the
  # generic `image:` writer above: a bare `digest:` under `images.airflow` and a
  # `demo@sha256:…` tag value in helm-values/airflow.yaml, and the group-roles
  # CronJob image in manifests/airflow-group-roles.yaml. They must move together;
  # `scripts/check-airflow-pin.sh` is what proves that. Each pattern must match
  # exactly once, or the pin would silently drift from one of the three.
  python3 - "$digest" <<'PYEOF'
import re, sys
digest = sys.argv[1]

def rewrite(path, patterns):
    text = open(path).read()
    for pattern, repl in patterns:
        text, count = re.subn(pattern, repl, text, flags=re.M)
        if count != 1:
            sys.exit(f"expected exactly one {pattern!r} in {path}, found {count}")
    open(path, "w").write(text)
    print(f"› {path}: image pinned to …@{digest[:19]}…")

rewrite("helm-values/airflow.yaml", [
    (r"^(\s*digest: )sha256:[0-9a-f]{64}$", lambda m: m.group(1) + digest),
    # Only the worker tag's own value line: the dbt task image is also `…/dbt:demo@sha256:…`
    # and is pinned by its own path (stardelt/stardelt#1914, #1960).
    (r'^(\s*value: "?)demo@sha256:[0-9a-f]{64}', lambda m: m.group(1) + "demo@" + digest),
])
rewrite("manifests/airflow-group-roles.yaml", [
    (r"ghcr\.io/stardelt/airflow:demo@sha256:[0-9a-f]{64}",
     "ghcr.io/stardelt/airflow:demo@" + digest),
])
PYEOF
fi

if [ "${WRITE_MANIFEST:-1}" = "1" ] && [ "$APP" = "jupyter" ]; then
  # The notebook image is pinned three times and neither spelling matches the generic writer:
  # a quoted `tag:` under `singleuser.image` (helm-values/jupyterhub.yaml and the product
  # chart's jupyterhub.singleuser.image.tag in chart/values.yaml), and a full reference under
  # PIPELINE_NOTEBOOK_IMAGE. Find each block by its marker line, then the first key line
  # after it — the same rule scripts/check-notebook-image-pin.sh applies. Each must match
  # exactly once, or the pin drifts from one place.
  python3 - "$digest" <<'PYEOF'
import re, sys
digest = sys.argv[1]

def rewrite(path, marker, key):
    lines = open(path).read().splitlines(keepends=True)
    for i, line in enumerate(lines):
        if re.search(marker, line):
            for j in range(i + 1, len(lines)):
                if re.match(key, lines[j]):
                    new, count = re.subn(r"sha256:[0-9a-f]{64}", digest, lines[j])
                    if count != 1:
                        sys.exit(f"expected one digest on {path}:{j + 1}, found {count}")
                    lines[j] = new
                    open(path, "w").writelines(lines)
                    print(f"› {path}: notebook image pinned to …@{digest[:19]}…")
                    return
            sys.exit(f"no {key!r} line after {marker!r} in {path}")
    sys.exit(f"no {marker!r} line in {path}")

rewrite("helm-values/jupyterhub.yaml", r"name: ghcr\.io/stardelt/jupyter-singleuser$", r"^\s*tag:")
rewrite("helm-values/airflow.yaml", r"name: PIPELINE_NOTEBOOK_IMAGE$", r"^\s*value:")
rewrite("chart/values.yaml", r"name: ghcr\.io/stardelt/jupyter-singleuser$", r"^\s*tag:")
PYEOF
fi

if [ "${WRITE_MANIFEST:-1}" = "1" ]; then
  case "$APP" in
    delta-snapshot|delta-copy|dbt|agent)
      # The demo tool images are pinned once each in helm-values/airflow.yaml, under a
      # `PIPELINE_*_IMAGE` marker and its `value:` line. Find the marker, then the value
      # line after it; keep the `ghcr.io/stardelt/<app>:<tag>@` prefix and fail unless
      # both the marker and its value line are present exactly once.
      python3 - "$APP" "$REGISTRY/$REPO" "$TAG" "$digest" <<'PYEOF'
import re, sys
app, repo, tag, digest = sys.argv[1:5]
markers = {
    "delta-snapshot": "PIPELINE_DELTA_SNAPSHOT_IMAGE",
    "delta-copy": "PIPELINE_DELTA_COPY_IMAGE",
    "dbt": "PIPELINE_DBT_IMAGE",
    "agent": "PIPELINE_AGENT_IMAGE",
}
marker = markers[app]
path = "helm-values/airflow.yaml"
lines = open(path).read().splitlines(keepends=True)
marks = [
    i for i, line in enumerate(lines)
    if re.match(rf"^\s*- name: {re.escape(marker)}\s*$", line)
]
if len(marks) != 1:
    sys.exit(f"expected exactly one {marker} marker in {path}, found {len(marks)}")
start = marks[0] + 1
end = len(lines)
for i in range(start, len(lines)):
    if re.match(r"^\s*- name:", lines[i]):
        end = i
        break
values = [i for i in range(start, end) if re.match(r"^\s*value:", lines[i])]
if len(values) != 1:
    sys.exit(f"expected exactly one value line after {marker} in {path}, found {len(values)}")
i = values[0]
prefix = f"{repo}:{tag}"
new, count = re.subn(
    rf"^(\s*value:\s*){re.escape(prefix)}(?:@sha256:[0-9a-f]{{64}})?(\s*)$",
    lambda m: f"{m.group(1)}{prefix}@{digest}{m.group(2)}",
    lines[i],
)
if count != 1:
    sys.exit(f"expected value line with {prefix}@ in {path}:{i + 1}, found {count}")
lines[i] = new
open(path, "w").writelines(lines)
print(f"› {path}: {app} image pinned to …@{digest[:19]}…")
PYEOF
      ;;
  esac
fi

if [ "${WRITE_MANIFEST:-1}" = "1" ] && [ "$APP" = "superset" ]; then
  # Superset is pinned twice and neither spelling matches the generic writer: a quoted
  # `tag:` under `image:` and the group-roles CronJob's full reference. Both must move
  # together; scripts/check-superset-roles.sh proves it.
  python3 - "$digest" <<'PYEOF'
import re, sys
digest = sys.argv[1]

def rewrite(path, pattern):
    text = open(path).read()
    # The trailing `()` is an empty second group so the lambda below is the same for both
    # files: group(1) is the text before the digest, group(2) the text after it.
    text, count = re.subn(pattern + "()", lambda m: m.group(1) + digest + m.group(2), text, flags=re.M)
    if count != 1:
        sys.exit(f"expected exactly one Superset digest in {path}, found {count}")
    open(path, "w").write(text)
    print(f"› {path}: image pinned to …@{digest[:19]}…")

rewrite("helm-values/superset.yaml", r'(^\s*tag:\s*"dev@)sha256:[0-9a-f]{64}("\s*$)')
rewrite("manifests/superset-group-roles.yaml", r'(ghcr\.io/stardelt/superset:dev@)sha256:[0-9a-f]{64}')
PYEOF
fi

# The operator's image carries its API. Helm applies chart/crds/ on `helm install` only, never on
# `helm upgrade`, so a cluster keeps the schema it was first installed with while the new binary
# expects the new fields — and when the generated CRD itself is invalid the apply fails silently
# for the schema and only the image moves (stardelt-platform#539, stardelt-operator#267). Moving
# the operator's digest therefore moves its schemas too — resolved above from the same commit
# the image was built from, never from a checkout that may be behind.
# APPLY_CRDS=0 skips it; a missing checkout prints a note instead of failing, because this script
# runs for other images on machines without the operator repo.
if [ -n "$CRDS_DIR" ]; then
  if [ -d "$CRDS_DIR" ]; then
    kubectl apply --server-side --force-conflicts -f "$CRDS_DIR"
  else
    echo "  › no operator CRDs at $CRDS_DIR — the CRD schema was not updated (set OPERATOR_DIR)" >&2
  fi
fi

# The image and the CRDs are two of the operator's three halves; the third is the chart, and
# only `helm upgrade` applies it (`make install-operator`). A chart-only fix was pinned, rolled
# out and dark until a manual `helm upgrade` (operator#781's deletecollection rule, platform#1491).
# The helper names the digest explicitly, so a `WRITE_MANIFEST=0` run cannot render the old tag.
# `SYNC_CHART=0` keeps the old image+CRD path for a fast dev loop.
if [ "$APP" = "stardelt-operator" ] && [ "${SYNC_CHART:-1}" = "1" ] && [ "${WRITE_MANIFEST_ONLY:-0}" != "1" ]; then
  bash scripts/sync-operator-chart.sh "$digest" "$NS"
fi

# A pin and a rollout are two events, and the golden values are compiled into the operator binary:
# the Deployment can run the pinned image while the values in it are a merge behind. Measured
# 2026-11-18T13:0xZ: the rollout succeeded, verify-pins was green, and `make verify-operator-values`
# printed `FAIL (7 of 44 probes)` because the build predated #161. Ask the Deployment here, so a
# rollout either proves itself or fails loudly.
# WRITE_MANIFEST=0 is the dev loop: the file keeps its old digest and the new one is applied with
# `helm --set`, so the probe would compare two different things — skip it there.
# WRITE_MANIFEST_ONLY=1 has no cluster at all (#739) — the same reason `SYNC_CHART` above skips it.
if [ "$APP" = "stardelt-operator" ] && [ "${WRITE_MANIFEST:-1}" = "1" ] \
   && [ "${WRITE_MANIFEST_ONLY:-0}" != "1" ]; then
  bash scripts/verify-operator-values.sh
fi
