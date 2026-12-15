#!/usr/bin/env bash
# Spike (#3646 for #71): can Trino and Spark read a remote Iceberg REST catalog — an
# external open-source REST catalog and Unity Catalog OSS — while writes are refused,
# tokens stay in Kubernetes Secrets / environment indirection, and the platform's file +
# OPA access-control layers are still in front?
#
#   bash scripts/spike-external-catalog.sh
#   (or: make spike-external-catalog)
#
# #71 asks for two remote-catalog kinds (an external Iceberg REST catalog and Unity Catalog
# OSS) and two credential forms (OIDC/OAuth2 client credentials and a static bearer token
# that can expire and rotate, with expiry shown by Nova). This script measures what Trino
# 484's Iceberg REST connector needs, whether writes are refused cleanly, how the platform
# OPA bridge treats an unmapped catalog, whether the pinned Spark image reads the same
# table, and what happens on an upstream schema change or a catalog outage.
#
# Everything lives in one scratch namespace (default `spike-external-catalog`) and is
# created and removed by the EXIT, INT and TERM trap. The platform `stardelt` namespace,
# its releases and its values are never modified: the file rules ConfigMap, OPA
# policies/config and the image-pull Secret `ghcr-creds` are read and copied by name only.
# No platform bridge or catalog credential is copied, no token, client secret or S3 key is
# printed or written outside Kubernetes, and catalog properties carry only `${ENV:...}`
# placeholders. Open-source images only (Unity Catalog OSS, Apache Polaris, SeaweedFS,
# OPA); the throwaway Trino and Spark images are the platform pins.
#
# Prints one line per question:
#   R1: list/read + exact Trino catalog properties and credential forms
#   R2: CREATE/INSERT/DELETE/DROP refused, exact errors, direct-server write refusal
#   R3: ConfigMap scan, Secret/env indirection, token expiry metadata, rotation behaviour
#   R4: platform file rules + OPA layer: member read, non-member refusal, unmapped answer
#   R5: pinned Spark pod reads the same rows; exact Spark catalog properties
#   R6: cold SELECT / SHOW TABLES wall time; upstream column addition visibility
#   R7: catalog down: exact errors and bounded return; restored
#   R8: server name/version/digest/licence, auth model, database need, cleanup=yes
#
# Exit 0 when every measurement ran (a refusal or unsupported feature is a finding);
# non-zero on an unreachable cluster or a setup error.
#
# Environment:
#   NS               platform namespace read for rules/policies/wiring, default stardelt
#   SCRATCH_NS       scratch namespace, default spike-external-catalog
#   ROLLOUT_TIMEOUT  rollout/readiness seconds, default 300
#   POD_TIMEOUT      Spark pod seconds, default 600
#   QUERY_TIMEOUT    Trino HTTP client seconds, default 120
#   CLEANUP_TIMEOUT  namespace deletion seconds, default 180
#   SPIKE_TRACE      any value traces each Trino query on stderr (stdout unchanged)
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
umask 077

NAME=spike-external-catalog
NS="${NS:-${NAMESPACE:-stardelt}}"
SCRATCH_NS="${SCRATCH_NS:-spike-external-catalog}"
ROLLOUT_TIMEOUT="${ROLLOUT_TIMEOUT:-300}"
POD_TIMEOUT="${POD_TIMEOUT:-600}"
QUERY_TIMEOUT="${QUERY_TIMEOUT:-120}"
CLEANUP_TIMEOUT="${CLEANUP_TIMEOUT:-180}"

MEMBER="${MEMBER:-11111111-1111-4111-8111-111111111111}"
NONMEMBER="${NONMEMBER:-99999999-9999-4999-8999-999999999999}"
ADMIN="${ADMIN:-33333333-3333-4333-8333-333333333333}"
GROUP_MEMBER="stardelt-users"
GROUP_ADMIN="stardelt-admins"

command -v kubectl >/dev/null 2>&1 || { echo "$NAME: ERROR kubectl not found" >&2; exit 1; }
command -v python3 >/dev/null 2>&1 || { echo "$NAME: ERROR python3 not found" >&2; exit 1; }
command -v git >/dev/null 2>&1 || { echo "$NAME: ERROR git not found" >&2; exit 1; }

# Read image pins from origin/main's tracked files, never from a stale branch.
git rev-parse --git-dir >/dev/null 2>&1 || { echo "$NAME: ERROR not inside a git checkout" >&2; exit 1; }
git fetch -q origin || { echo "$NAME: ERROR cannot reach origin" >&2; exit 1; }
behind="$(git rev-list --count HEAD..origin/main)"
[ "$behind" = 0 ] || { echo "$NAME: ERROR checkout is $behind commit(s) behind origin/main — pull first" >&2; exit 1; }
drift="$(git diff --name-only origin/main -- helm-values/trino.yaml helm-values/lakekeeper.yaml chart/files/spark-runtimes.json)"
[ -z "$drift" ] || { echo "$NAME: ERROR pin files differ from origin/main (${drift//$'\n'/, }) — run from main" >&2; exit 1; }

case "$SCRATCH_NS" in
  ""|default|kube-system|kube-public|kube-node-lease|"$NS")
    echo "$NAME: ERROR refusing SCRATCH_NS=$SCRATCH_NS (must be a separate scratch namespace)" >&2
    exit 1
    ;;
esac

scratch_root="${TMPDIR:-$HOME/.cache/opencode-scratch}"
mkdir -p "$scratch_root"
tmp="$(mktemp -d "$scratch_root/spike-external-catalog.XXXXXX")"

SCRATCH_CREATED=no
TRINO_PORT=""
OPA_PORT=""

# shellcheck disable=SC2329  # called by the trap below
pf_stop() {
  if [ -n "${tmp:-}" ] && [ -f "$tmp/pf.pids" ]; then
    while read -r pid; do
      [ -n "$pid" ] || continue
      case "$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)" in
        *kubectl*"$SCRATCH_NS"*port-forward*) kill "$pid" 2>/dev/null || true ;;
      esac
    done < "$tmp/pf.pids"
    wait 2>/dev/null || true
    rm -f "$tmp/pf.pids"
  fi
}

# shellcheck disable=SC2329  # called by the trap below
cleanup_namespace() {
  pf_stop
  if kubectl get namespace "$SCRATCH_NS" >/dev/null 2>&1; then
    kubectl delete namespace "$SCRATCH_NS" --wait=false >/dev/null 2>&1 || true
    local waited=0
    while [ "$waited" -lt "$CLEANUP_TIMEOUT" ]; do
      if ! kubectl get namespace "$SCRATCH_NS" >/dev/null 2>&1; then
        break
      fi
      sleep 1
      waited=$((waited + 1))
    done
  fi
}

# No scratch Keycloak client is created (Polaris uses its internal OAuth2 issuer and
# Unity Catalog runs with authorization disabled for the spike), so only the namespace
# and any port-forward need removing.
# shellcheck disable=SC2329  # called by the trap below
cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  if [ "$SCRATCH_CREATED" = yes ]; then
    cleanup_namespace >/dev/null 2>&1 || true
  else
    pf_stop >/dev/null 2>&1 || true
  fi
  rm -rf "$tmp"
  exit "$rc"
}
trap cleanup EXIT INT TERM

# ---------------------------------------------------------------------------
# 0. Reach the cluster and read the pins before creating anything. An unreachable
#    cluster exits non-zero with kubectl's exact error and leaves nothing behind.
# ---------------------------------------------------------------------------
if ! cluster_err="$(kubectl --request-timeout=15s get namespace "$NS" 2>&1 >/dev/null)"; then
  echo "$NAME: ERROR cannot reach cluster or read namespace $NS: $cluster_err" >&2
  exit 1
fi

if kubectl --request-timeout=15s get namespace "$SCRATCH_NS" >/dev/null 2>&1; then
  owner="$(kubectl --request-timeout=15s get namespace "$SCRATCH_NS" \
    -o jsonpath='{.metadata.labels.stardelt\.io/spike}' 2>/dev/null || true)"
  if [ "$owner" != "external-catalog" ]; then
    echo "$NAME: ERROR namespace $SCRATCH_NS already exists and is not this spike's (label stardelt.io/spike=external-catalog); refusing to delete it" >&2
    exit 1
  fi
  kubectl delete namespace "$SCRATCH_NS" --wait=false >/dev/null
  for _ in $(seq 1 "$CLEANUP_TIMEOUT"); do
    kubectl get namespace "$SCRATCH_NS" >/dev/null 2>&1 || break
    sleep 1
  done
  if kubectl get namespace "$SCRATCH_NS" >/dev/null 2>&1; then
    echo "$NAME: ERROR leftover scratch namespace $SCRATCH_NS did not go away" >&2
    exit 1
  fi
fi

trino_pin="$(python3 - <<'PY'
import re, sys
t = open("helm-values/trino.yaml").read()
m = re.search(r'(?m)^image:\s*\n(?:^[ \t]+.*\n)*?^[ \t]+tag:\s*"?([^"\n]+)"?', t)
if not m:
    sys.exit("cannot read image.tag from helm-values/trino.yaml")
pin = m.group(1).strip()
if "@sha256:" not in pin:
    sys.exit("Trino image pin in helm-values/trino.yaml is not a digest: " + pin)
print(pin)
PY
)"
trino_image="trinodb/trino:${trino_pin}"

spark_image="$(python3 - <<'PY'
import json, sys
d = json.load(open("chart/files/spark-runtimes.json"))
for k in ("spark-4.1-py3.13",):
    if k in d:
        print(d[k]["image"]); sys.exit(0)
for v in d.values():
    if "image" in v:
        print(v["image"]); sys.exit(0)
sys.exit("cannot read Spark image from chart/files/spark-runtimes.json")
PY
)"
case "$spark_image" in
  *@sha256:*) : ;;
  *) echo "$NAME: ERROR Spark image is not pinned by digest ($spark_image)" >&2; exit 1 ;;
esac

opa_pin="$(python3 - <<'PY'
import re, sys
lines = open("helm-values/lakekeeper.yaml").read().splitlines()
inside = False
for line in lines:
    if re.match(r'^OPABridge:\s*$', line):
        inside = True
        continue
    if inside:
        if line and not line.startswith((" ", "\t")):
            break
        if line.strip().startswith("tag:"):
            print(line.split(":", 1)[1].strip().strip('"').strip("'")); sys.exit(0)
sys.exit("cannot read OPABridge.image.tag from helm-values/lakekeeper.yaml")
PY
)"
case "$opa_pin" in
  *@sha256:*) opa_image="openpolicyagent/opa:${opa_pin}" ;;
  *) echo "$NAME: ERROR OPA image pin in helm-values/lakekeeper.yaml is not a digest: $opa_pin" >&2; exit 1 ;;
esac

seaweedfs_image="chrislusf/seaweedfs:4.55@sha256:7ca46aeae2f223b37e5d91593c17ab37738eec6df6ab69b48a0487f7643342b9"
uc_image="unitycatalog/unitycatalog:v0.8.0@sha256:204992385962d650fc452e109a545cb16a83968dde5085b4b717661040957831"
polaris_image="apache/polaris:1.9.1@sha256:f2a9a03f4e6ef40045c629bbd0d83d404f638e5900759438f5f4b6711a93d61c"

# ---------------------------------------------------------------------------
# 1. Scratch namespace, random secrets (never printed), and copies of the platform
#    wiring by name. The source resources are only read from $NS.
# ---------------------------------------------------------------------------
kubectl create namespace "$SCRATCH_NS" >/dev/null
SCRATCH_CREATED=yes
kubectl label namespace "$SCRATCH_NS" stardelt.io/spike=external-catalog --overwrite >/dev/null

python3 - "$tmp/secrets.json" <<'PY'
import base64, json, os, secrets, sys
values = {
    "s3_access_key": secrets.token_hex(10),
    "s3_secret_key": secrets.token_hex(20),
    "uc_encryption_key": base64.b64encode(os.urandom(32)).decode(),
    "polaris_root_password": secrets.token_hex(16),
    "uc_token": secrets.token_urlsafe(24),
}
with open(sys.argv[1], "w") as f:
    json.dump(values, f)
PY
chmod 600 "$tmp/secrets.json"

python3 - "$tmp/secrets.json" "$SCRATCH_NS" "$tmp" <<'PY'
import json, os, sys
s = json.load(open(sys.argv[1]))
ns = sys.argv[2]
out = sys.argv[3]

def dump(name, obj):
    with open(os.path.join(out, name), "w") as f:
        json.dump(obj, f)

def secret(name, string_data, typ="Opaque"):
    return {"apiVersion": "v1", "kind": "Secret",
            "metadata": {"name": name, "namespace": ns},
            "type": typ, "stringData": string_data}

s3_config = {
    "identities": [{
        "name": "spike",
        "credentials": [{
            "accessKey": s["s3_access_key"],
            "secretKey": s["s3_secret_key"],
        }],
        "actions": ["Admin", "Read", "Write", "List", "Tagging"],
    }]
}
dump("secret-seaweedfs-s3-config.json",
     secret("seaweedfs-s3-config", {"s3.json": json.dumps(s3_config)}))
dump("secret-spike-s3-creds.json",
     secret("spike-s3-creds", {
         "access-key": s["s3_access_key"],
         "secret-key": s["s3_secret_key"],
     }))
dump("secret-uc-secrets.json",
     secret("uc-secrets", {"encryption-key": s["uc_encryption_key"]}))
dump("secret-polaris-bootstrap.json",
     secret("polaris-bootstrap", {
         "bootstrap-credentials": "POLARIS,root," + s["polaris_root_password"],
     }))
dump("config-uc-hibernate.json", {
    "apiVersion": "v1", "kind": "ConfigMap",
    "metadata": {"name": "uc-hibernate", "namespace": ns},
    "data": {"hibernate.properties": """hibernate.connection.driver_class=org.h2.Driver
hibernate.connection.url=jdbc:h2:file:/data/h2db;DB_CLOSE_ON_EXIT=FALSE;DB_CLOSE_DELAY=0
hibernate.hikari.maximumPoolSize=20
hibernate.hikari.minimumIdle=2
hibernate.show_sql=false
hibernate.archive.autodetection=class
hibernate.use_sql_comments=true
org.hibernate.SQL=INFO
org.hibernate.type.descriptor.sql.BasicBinder=TRACE
"""},
})
PY

for f in secret-seaweedfs-s3-config.json secret-spike-s3-creds.json secret-uc-secrets.json \
         secret-polaris-bootstrap.json config-uc-hibernate.json; do
  kubectl -n "$SCRATCH_NS" apply -f "$tmp/$f" >/dev/null
done

copy_k8s_resource() { # kind source_name dest_name
  local kind="$1" src="$2" dst="$3"
  if ! kubectl -n "$NS" get "$kind" "$src" -o json > "$tmp/copy-src.json" 2>"$tmp/copy.err"; then
    echo "$NAME: ERROR cannot read $kind/$src in namespace $NS: $(cat "$tmp/copy.err")" >&2
    return 1
  fi
  python3 - "$tmp/copy-src.json" "$SCRATCH_NS" "$dst" "$tmp/copy-dst.json" <<'PY'
import json, sys
src, ns, dst, out = sys.argv[1:5]
o = json.load(open(src))
new = {"apiVersion": o.get("apiVersion", "v1"), "kind": o.get("kind"),
       "metadata": {"name": dst, "namespace": ns}}
if new["kind"] == "Secret":
    new["type"] = o.get("type", "Opaque")
    if "data" in o:
        new["data"] = o["data"]
    if "stringData" in o:
        new["stringData"] = o["stringData"]
else:
    if "data" in o:
        new["data"] = o["data"]
    if "binaryData" in o:
        new["binaryData"] = o["binaryData"]
with open(out, "w") as f:
    json.dump(new, f)
PY
  kubectl -n "$SCRATCH_NS" apply -f "$tmp/copy-dst.json" >/dev/null
}

copy_k8s_resource secret ghcr-creds ghcr-creds
copy_k8s_resource configmap lakekeeper-opa-policies opa-policies
copy_k8s_resource secret lakekeeper-opa-config opa-config

if ! kubectl -n "$NS" get configmap trino-access-control-volume-coordinator -o json > "$tmp/rules-src.json" 2>"$tmp/rules.err"; then
  echo "$NAME: ERROR cannot read configmap/trino-access-control-volume-coordinator in namespace $NS: $(cat "$tmp/rules.err")" >&2
  exit 1
fi
python3 - "$tmp/rules-src.json" "$tmp/rules-baseline.json" <<'PY'
import json, sys
o = json.load(open(sys.argv[1]))
rules = o.get("data", {}).get("rules.json")
if not rules:
    sys.exit("live trino-access-control-volume-coordinator has no rules.json")
json.loads(rules)
open(sys.argv[2], "w").write(rules)
PY

cat > "$tmp/trino_client.py" <<'PY'
#!/usr/bin/env python3
"""Run Trino statements over one persistent HTTP connection. Prints JSON only."""
import http.client, json, os, sys, time, urllib.parse

PORT = int(os.environ["TRINO_PORT"])
TIMEOUT = float(os.environ.get("QUERY_TIMEOUT", "120"))
MEMBER = os.environ.get("MEMBER", "11111111-1111-4111-8111-111111111111")

def format_error(e):
    msg = e.get("message")
    seen = {msg}
    causes = []
    fi = e.get("failureInfo") or {}
    while isinstance(fi, dict) and fi:
        m = fi.get("message")
        t = fi.get("type") or ""
        if m and m not in seen:
            short = t.rsplit(".", 1)[-1]
            causes.append((short + ": " + m) if short else m)
            seen.add(m)
        cause = fi.get("cause")
        fi = cause if isinstance(cause, dict) else {}
    return {"errorName": e.get("errorName"), "errorType": e.get("errorType"),
            "errorCode": e.get("errorCode"), "message": msg, "causes": causes}

class Client:
    def query(self, item):
        sql = item["sql"]
        user = item.get("user") or MEMBER
        t0 = time.time()
        cols, rows, err = [], [], None
        conn = http.client.HTTPConnection("127.0.0.1", PORT, timeout=TIMEOUT)
        try:
            conn.request("POST", "/v1/statement", body=sql.encode(),
                         headers={"X-Trino-User": user,
                                  "X-Trino-Source": "spike-external-catalog",
                                  "Content-Type": "text/plain"})
            r = conn.getresponse()
            data = json.loads(r.read())
            while True:
                if data.get("error"):
                    err = format_error(data["error"])
                    break
                if data.get("columns") and not cols:
                    cols = [c["name"] for c in data["columns"]]
                rows.extend(data.get("data") or [])
                if data.get("nextUri"):
                    if time.time() - t0 > TIMEOUT:
                        err = {"errorName": "CLIENT_TIMEOUT", "errorType": "CLIENT",
                               "errorCode": None,
                               "message": "client timeout %ss" % TIMEOUT, "causes": []}
                        break
                    u = urllib.parse.urlsplit(data["nextUri"])
                    path = u.path + ("?" + u.query if u.query else "")
                    conn.request("GET", path, headers={"X-Trino-User": user})
                    r = conn.getresponse()
                    data = json.loads(r.read())
                else:
                    break
            stats = data.get("stats") or {}
            return {"label": item.get("label"), "sql": sql, "user": user,
                    "columns": cols, "rows": rows, "error": err,
                    "wall_s": round(time.time() - t0, 3),
                    "server_elapsed_ms": stats.get("elapsedTimeMillis"),
                    "state": stats.get("state")}
        except Exception as exc:
            return {"label": item.get("label"), "sql": sql, "user": user,
                    "columns": cols, "rows": rows,
                    "error": {"errorName": "CLIENT_ERROR", "errorType": "CLIENT",
                              "errorCode": None,
                              "message": type(exc).__name__ + ": " + str(exc),
                              "causes": []},
                    "wall_s": round(time.time() - t0, 3),
                    "server_elapsed_ms": None, "state": None}
        finally:
            conn.close()

def main():
    requests = json.load(sys.stdin)
    c = Client()
    out = []
    for r in requests:
        if os.environ.get("SPIKE_TRACE"):
            print("TRACE start", r.get("label"), flush=True, file=sys.stderr)
        res = c.query(r)
        if os.environ.get("SPIKE_TRACE"):
            print("TRACE end", r.get("label"), res.get("wall_s"),
                  (res.get("error") or {}).get("errorName"), flush=True, file=sys.stderr)
        out.append(res)
    print(json.dumps(out, ensure_ascii=False))

if __name__ == "__main__":
    main()
PY

free_port() {
  python3 - <<'PY'
import socket
s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()
PY
}

start_pf() { # service service_port [tag] -> prints local port
  local svc="$1" svc_port="$2" tag="${3:-$1}" port pid
  port="$(free_port)"
  kubectl -n "$SCRATCH_NS" port-forward "svc/$svc" "${port}:${svc_port}" \
    >"$tmp/pf-${tag}-${port}.log" 2>&1 &
  pid=$!
  printf '%s\n' "$pid" >> "$tmp/pf.pids"
  printf '%s\n' "$pid" > "$tmp/pf-${tag}.pid"
  printf '%s\n' "$port" > "$tmp/pf-${tag}.port"
  if ! python3 - "$port" <<'PY'
import socket, sys, time
port = int(sys.argv[1])
for _ in range(240):
    try:
        s = socket.create_connection(("127.0.0.1", port), timeout=0.5)
        s.close()
        sys.exit(0)
    except OSError:
        time.sleep(0.25)
sys.exit(1)
PY
  then
    echo "$NAME: ERROR port-forward to svc/$svc did not open on $port" >&2
    return 1
  fi
  printf '%s\n' "$port"
}

stop_pf() { # tag
  local tag="$1" pid
  if [ -f "$tmp/pf-${tag}.pid" ]; then
    pid="$(cat "$tmp/pf-${tag}.pid" 2>/dev/null || true)"
    if [ -n "$pid" ]; then
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
      if [ -f "$tmp/pf.pids" ]; then
        grep -v -x -- "$pid" "$tmp/pf.pids" > "$tmp/pf.pids.new" || true
        mv "$tmp/pf.pids.new" "$tmp/pf.pids"
      fi
    fi
    rm -f "$tmp/pf-${tag}.pid" "$tmp/pf-${tag}.port"
  fi
}

wait_opa_ready() { # port
  local port="$1"
  python3 - "$port" "$ROLLOUT_TIMEOUT" <<'PY'
import sys, time, urllib.request
port = int(sys.argv[1]); timeout = float(sys.argv[2])
deadline = time.time() + timeout
while time.time() < deadline:
    try:
        urllib.request.urlopen("http://127.0.0.1:%d/health" % port, timeout=2).read()
        sys.exit(0)
    except Exception:
        pass
    time.sleep(0.25)
sys.exit("OPA did not become healthy within %ss" % timeout)
PY
}

wait_trino_ready() { # port
  local port="$1"
  python3 - "$port" "$ROLLOUT_TIMEOUT" <<'PY'
import json, sys, time, urllib.request
port = int(sys.argv[1]); timeout = float(sys.argv[2])
deadline = time.time() + timeout
while time.time() < deadline:
    try:
        data = json.loads(urllib.request.urlopen(
            "http://127.0.0.1:%d/v1/info" % port, timeout=2).read())
        if data.get("starting") is False:
            sys.exit(0)
    except Exception:
        pass
    time.sleep(0.25)
sys.exit("Trino did not leave starting state within %ss" % timeout)
PY
}

wait_deploy() {
  kubectl -n "$SCRATCH_NS" rollout status "deployment/$1" \
    --timeout="${ROLLOUT_TIMEOUT}s" >/dev/null
}

rollout_restart() {
  kubectl -n "$SCRATCH_NS" rollout restart "deployment/$1" >/dev/null
  wait_deploy "$1"
}

set_env_restart() { # deployment NAME=value
  kubectl -n "$SCRATCH_NS" set env "deployment/$1" "$2" >/dev/null
  wait_deploy "$1"
}

wait_pod_succeeded() { # pod
  local pod="$1" deadline phase
  deadline=$(( $(date +%s) + POD_TIMEOUT ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    phase="$(kubectl -n "$SCRATCH_NS" get pod "$pod" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
    case "$phase" in
      Succeeded) return 0 ;;
      Failed)
        echo "$NAME: ERROR pod $pod failed" >&2
        kubectl -n "$SCRATCH_NS" logs "$pod" >&2 2>&1 || true
        return 1
        ;;
    esac
    sleep 2
  done
  echo "$NAME: ERROR pod $pod did not finish within ${POD_TIMEOUT}s (phase=${phase:-unknown})" >&2
  kubectl -n "$SCRATCH_NS" describe pod "$pod" >&2 2>&1 || true
  return 1
}

apply_configmap_files() { # name key=path ...
  local name="$1"; shift
  local args=() item
  for item in "$@"; do args+=("--from-file=$item"); done
  kubectl -n "$SCRATCH_NS" create configmap "$name" "${args[@]}" \
    --dry-run=client -o yaml 2>"$tmp/cm.err" | kubectl -n "$SCRATCH_NS" apply -f - >/dev/null \
    || { echo "$NAME: ERROR creating configmap $name: $(cat "$tmp/cm.err")" >&2; return 1; }
}

trino_query_file() { # request_json out_json -> uses TRINO_PORT
  TRINO_PORT="$TRINO_PORT" QUERY_TIMEOUT="$QUERY_TIMEOUT" MEMBER="$MEMBER" \
    SPIKE_TRACE="${SPIKE_TRACE:-}" \
    python3 "$tmp/trino_client.py" < "$1" > "$2"
}

# ---------------------------------------------------------------------------
# 2. Trino 484 config (platform's two access-control layers), catalog properties that
#    reference only Secret-backed environment variables, and the synthetic group file.
# ---------------------------------------------------------------------------
SCRATCH_NS="$SCRATCH_NS" python3 - "$tmp" <<'PY'
import json, os, sys
ns = os.environ["SCRATCH_NS"]
out = sys.argv[1]

def write_props(name, items):
    with open(os.path.join(out, name + ".properties"), "w") as f:
        for k, v in items:
            f.write("%s=%s\n" % (k, v))

base_s3 = [
    ("fs.s3.enabled", "true"),
    ("s3.endpoint", "http://seaweedfs.%s.svc.cluster.local:8333" % ns),
    ("s3.region", "us-east-1"),
    ("s3.path-style-access", "true"),
    ("s3.aws-access-key", "${ENV:S3_ACCESS_KEY}"),
    ("s3.aws-secret-key", "${ENV:S3_SECRET_KEY}"),
]
rest_timeouts = [
    ("iceberg.rest-catalog.vended-credentials-enabled", "false"),
    ("iceberg.rest-catalog.connection-timeout", "5s"),
    ("iceberg.rest-catalog.socket-timeout", "10s"),
    ("iceberg.rest-catalog.max-retries", "1"),
]
polaris_uri = "http://polaris.%s.svc.cluster.local:8181/api/catalog" % ns
polaris_token = "http://polaris.%s.svc.cluster.local:8181/api/catalog/v1/oauth/tokens" % ns
unity_uri = "http://unitycatalog.%s.svc.cluster.local:8080/api/2.1/unity-catalog/iceberg" % ns

catalogs = {
    "polaris_a": [
        ("connector.name", "iceberg"),
        ("iceberg.rest-catalog.view-endpoints-enabled", "false"),
        ("iceberg.catalog.type", "rest"),
        ("iceberg.rest-catalog.uri", polaris_uri),
        ("iceberg.rest-catalog.warehouse", "splic"),
        ("iceberg.rest-catalog.security", "OAUTH2"),
        ("iceberg.rest-catalog.oauth2.server-uri", polaris_token),
        ("iceberg.rest-catalog.oauth2.credential",
         "${ENV:POLARIS_CLIENT_ID}:${ENV:POLARIS_CLIENT_SECRET}"),
        ("iceberg.rest-catalog.oauth2.scope", "PRINCIPAL_ROLE:ALL"),
    ] + rest_timeouts + base_s3,
    "polaris_b": [
        ("connector.name", "iceberg"),
        ("iceberg.rest-catalog.view-endpoints-enabled", "false"),
        ("iceberg.catalog.type", "rest"),
        ("iceberg.rest-catalog.uri", polaris_uri),
        ("iceberg.rest-catalog.warehouse", "splic"),
        ("iceberg.rest-catalog.security", "OAUTH2"),
        ("iceberg.rest-catalog.oauth2.token", "${ENV:POLARIS_TOKEN}"),
    ] + rest_timeouts + base_s3,
    "unity": [
        ("connector.name", "iceberg"),
        ("iceberg.catalog.type", "rest"),
        ("iceberg.rest-catalog.uri", unity_uri),
        ("iceberg.rest-catalog.warehouse", "splic"),
        ("iceberg.rest-catalog.security", "OAUTH2"),
        ("iceberg.rest-catalog.oauth2.token", "${ENV:UC_TOKEN}"),
    ] + rest_timeouts + [
        ("iceberg.security", "read_only"),
    ] + base_s3,
}
for name, items in catalogs.items():
    write_props(name, items)
json.dump({k: [list(x) for x in v] for k, v in catalogs.items()},
          open(os.path.join(out, "catalog-props.json"), "w"))

config_props = """coordinator=true
node-scheduler.include-coordinator=true
http-server.http.port=8080
discovery.uri=http://localhost:8080
query.max-memory=512MB
query.max-memory-per-node=384MB
memory.heap-headroom-per-node=192MB
query.max-execution-time=1m
query.max-run-time=2m
access-control.config-files=/etc/trino/access-control.properties,/etc/trino/access-control-opa.properties
"""
open(os.path.join(out, "config.properties"), "w").write(config_props)
open(os.path.join(out, "node.properties"), "w").write(
    "node.environment=spike\nnode.data-dir=/data/trino\nplugin.dir=/usr/lib/trino/plugin\n")
open(os.path.join(out, "jvm.config"), "w").write("""-server
-Xmx768M
-XX:+UseG1GC
-XX:G1HeapRegionSize=32M
-XX:+ExplicitGCInvokesConcurrent
-XX:+HeapDumpOnOutOfMemoryError
-XX:+ExitOnOutOfMemoryError
-XX:ReservedCodeCacheSize=256M
""")
open(os.path.join(out, "log.properties"), "w").write("io.trino=INFO\n")
open(os.path.join(out, "access-control.properties"), "w").write(
    "access-control.name=file\nsecurity.config-file=/etc/trino/access-control/rules.json\n")
open(os.path.join(out, "access-control-opa.properties"), "w").write(
    "access-control.name=opa\n"
    "opa.policy.uri=http://opa.%s.svc.cluster.local:8282/v1/data/stardelt/allow\n"
    "opa.policy.batched-uri=http://opa.%s.svc.cluster.local:8282/v1/data/stardelt/batch\n"
    % (ns, ns))
open(os.path.join(out, "group-provider.properties"), "w").write(
    "group-provider.name=file\nfile.group-file=/etc/trino/groups/groups.txt\nfile.refresh-period=30s\n")
PY

printf '%s\n' "$GROUP_ADMIN:$ADMIN" "$GROUP_MEMBER:$MEMBER" > "$tmp/groups.txt"

apply_configmap_files trino-config \
  "config.properties=$tmp/config.properties" \
  "node.properties=$tmp/node.properties" \
  "jvm.config=$tmp/jvm.config" \
  "log.properties=$tmp/log.properties" \
  "access-control.properties=$tmp/access-control.properties" \
  "access-control-opa.properties=$tmp/access-control-opa.properties" \
  "group-provider.properties=$tmp/group-provider.properties"
apply_configmap_files trino-catalogs \
  "polaris_a.properties=$tmp/polaris_a.properties" \
  "polaris_b.properties=$tmp/polaris_b.properties" \
  "unity.properties=$tmp/unity.properties"
apply_configmap_files trino-rules "rules.json=$tmp/rules-baseline.json"
apply_configmap_files trino-groups "groups.txt=$tmp/groups.txt"

# ---------------------------------------------------------------------------
# 3. Spark helper scripts and pod templates, plus the catalog/Trino deployments.
# ---------------------------------------------------------------------------
cat > "$tmp/seed_uc.py" <<'PY'
import os
from pyspark.sql import SparkSession
s = SparkSession.builder.appName("spike-uc-seed").getOrCreate()
p = "spark.sql.catalog.uc"
for k, v in {
    "": "org.apache.iceberg.spark.SparkCatalog",
    ".type": "rest",
    ".uri": "http://unitycatalog.spike-external-catalog.svc.cluster.local:8080/api/2.1/unity-catalog/iceberg",
    ".warehouse": "splic",
    ".io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
    ".s3.endpoint": "http://seaweedfs.spike-external-catalog.svc.cluster.local:8333",
    ".s3.region": "us-east-1",
    ".s3.path-style-access": "true",
    ".s3.access-key-id": os.environ["S3_ACCESS_KEY"],
    ".s3.secret-access-key": os.environ["S3_SECRET_KEY"],
    ".header.X-Iceberg-Access-Delegation": "vended-credentials",
}.items():
    s.conf.set(p + k, v)
s.sql("CREATE TABLE uc.default.events (id bigint, note string) USING iceberg")
s.sql("INSERT INTO uc.default.events VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')")
print("UC_ROWS", [tuple(r) for r in s.sql("SELECT id, note FROM uc.default.events ORDER BY id").collect()], flush=True)
s.stop()
PY

cat > "$tmp/seed_polaris.py" <<'PY'
import os
from pyspark.sql import SparkSession
s = SparkSession.builder.appName("spike-polaris-seed").getOrCreate()
p = "spark.sql.catalog.pol"
for k, v in {
    "": "org.apache.iceberg.spark.SparkCatalog",
    ".type": "rest",
    ".uri": "http://polaris.spike-external-catalog.svc.cluster.local:8181/api/catalog",
    ".warehouse": "splic",
    ".credential": os.environ["POLARIS_CLIENT_ID"] + ":" + os.environ["POLARIS_CLIENT_SECRET"],
    ".scope": "PRINCIPAL_ROLE:ALL",
    ".io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
    ".s3.endpoint": "http://seaweedfs.spike-external-catalog.svc.cluster.local:8333",
    ".s3.region": "us-east-1",
    ".s3.path-style-access": "true",
    ".s3.access-key-id": os.environ["S3_ACCESS_KEY"],
    ".s3.secret-access-key": os.environ["S3_SECRET_KEY"],
}.items():
    s.conf.set(p + k, v)
s.sql("CREATE NAMESPACE IF NOT EXISTS pol.default")
s.sql("DROP TABLE IF EXISTS pol.default.events")
s.sql("CREATE TABLE pol.default.events (id bigint, note string) USING iceberg")
s.sql("INSERT INTO pol.default.events VALUES (1, 'polaris-alpha'), (2, 'polaris-beta'), (3, 'polaris-gamma')")
rows = [tuple(r) for r in s.sql("SELECT id, note FROM pol.default.events ORDER BY id").collect()]
print("POLARIS_ROWS", rows, flush=True)
s.stop()
PY

cat > "$tmp/spark_read.py" <<'PY'
import os
from pyspark.sql import SparkSession
s = SparkSession.builder.appName("spike-external-catalog-spark-read").getOrCreate()
p = "spark.sql.catalog.external"
props = {
    "": "org.apache.iceberg.spark.SparkCatalog",
    ".type": "rest",
    ".uri": "http://polaris.spike-external-catalog.svc.cluster.local:8181/api/catalog",
    ".warehouse": "splic",
    ".token": os.environ["POLARIS_TOKEN"],
    ".io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
    ".s3.endpoint": "http://seaweedfs.spike-external-catalog.svc.cluster.local:8333",
    ".s3.region": "us-east-1",
    ".s3.path-style-access": "true",
    ".s3.access-key-id": os.environ["S3_ACCESS_KEY"],
    ".s3.secret-access-key": os.environ["S3_SECRET_KEY"],
}
for k, v in props.items():
    s.conf.set(p + k, v)
rows = [tuple(r) for r in s.sql("SELECT id, note FROM external.default.events ORDER BY id").collect()]
print("SPARK_ROWS", rows, flush=True)
s.stop()
PY

cat > "$tmp/spark_alter.py" <<'PY'
import os
from pyspark.sql import SparkSession
s = SparkSession.builder.appName("spike-external-catalog-spark-alter").getOrCreate()
p = "spark.sql.catalog.pol"
for k, v in {
    "": "org.apache.iceberg.spark.SparkCatalog",
    ".type": "rest",
    ".uri": "http://polaris.spike-external-catalog.svc.cluster.local:8181/api/catalog",
    ".warehouse": "splic",
    ".credential": os.environ["POLARIS_CLIENT_ID"] + ":" + os.environ["POLARIS_CLIENT_SECRET"],
    ".scope": "PRINCIPAL_ROLE:ALL",
    ".io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
    ".s3.endpoint": "http://seaweedfs.spike-external-catalog.svc.cluster.local:8333",
    ".s3.region": "us-east-1",
    ".s3.path-style-access": "true",
    ".s3.access-key-id": os.environ["S3_ACCESS_KEY"],
    ".s3.secret-access-key": os.environ["S3_SECRET_KEY"],
}.items():
    s.conf.set(p + k, v)
cols = [f.name for f in s.table("pol.default.events").schema.fields]
print("SPARK_COLUMNS_BEFORE", cols, flush=True)
if "region" not in cols:
    s.sql("ALTER TABLE pol.default.events ADD COLUMN region string")
print("SPARK_COLUMNS_AFTER", [f.name for f in s.table("pol.default.events").schema.fields], flush=True)
s.stop()
PY

apply_configmap_files seed-uc-script "seed_uc.py=$tmp/seed_uc.py"
apply_configmap_files seed-polaris-script "seed_polaris.py=$tmp/seed_polaris.py"
apply_configmap_files spark-read-script "spark_read.py=$tmp/spark_read.py"
apply_configmap_files spark-alter-script "spark_alter.py=$tmp/spark_alter.py"

# Substitute the scratch namespace only in in-cluster URIs (the scripts above are kept
# readable with the default namespace; SCRATCH_NS may be overridden).
for f in seed_uc.py seed_polaris.py spark_read.py spark_alter.py; do
  python3 - "$tmp/$f" "$SCRATCH_NS" <<'PY'
import sys
p, ns = sys.argv[1], sys.argv[2]
t = open(p).read()
t = t.replace("spike-external-catalog.svc.cluster.local", ns + ".svc.cluster.local")
open(p, "w").write(t)
PY
done
# Re-apply the script ConfigMaps after URI substitution.
apply_configmap_files seed-uc-script "seed_uc.py=$tmp/seed_uc.py"
apply_configmap_files seed-polaris-script "seed_polaris.py=$tmp/seed_polaris.py"
apply_configmap_files spark-read-script "spark_read.py=$tmp/spark_read.py"
apply_configmap_files spark-alter-script "spark_alter.py=$tmp/spark_alter.py"

cat > "$tmp/seaweedfs.yaml" <<YAMLEOF
apiVersion: apps/v1
kind: Deployment
metadata:
  name: seaweedfs
  namespace: $SCRATCH_NS
spec:
  replicas: 1
  selector:
    matchLabels: {app: seaweedfs}
  template:
    metadata:
      labels: {app: seaweedfs}
    spec:
      containers:
        - name: seaweedfs
          image: $seaweedfs_image
          command: ["/usr/bin/weed"]
          args: ["server", "-dir=/data", "-filer", "-s3", "-s3.port=8333", "-s3.config=/etc/sw/s3.json", "-ip.bind=0.0.0.0"]
          ports:
            - {name: s3, containerPort: 8333}
            - {name: master, containerPort: 9333}
            - {name: filer, containerPort: 8888}
            - {name: volume, containerPort: 8080}
          resources:
            requests: {cpu: 100m, memory: 128Mi}
            limits: {cpu: "1", memory: 512Mi}
          volumeMounts:
            - {name: data, mountPath: /data}
            - {name: s3config, mountPath: /etc/sw, readOnly: true}
      volumes:
        - name: data
          emptyDir: {}
        - name: s3config
          secret: {secretName: seaweedfs-s3-config}
---
apiVersion: v1
kind: Service
metadata:
  name: seaweedfs
  namespace: $SCRATCH_NS
spec:
  selector: {app: seaweedfs}
  ports:
    - {name: s3, port: 8333, targetPort: 8333}
YAMLEOF

cat > "$tmp/uc.yaml" <<YAMLEOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: uc-data
  namespace: $SCRATCH_NS
spec:
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 100Mi
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: unitycatalog
  namespace: $SCRATCH_NS
spec:
  replicas: 1
  strategy:
    type: Recreate
  selector:
    matchLabels: {app: unitycatalog}
  template:
    metadata:
      labels: {app: unitycatalog}
    spec:
      securityContext:
        runAsUser: 100
        runAsGroup: 101
        fsGroup: 101
      initContainers:
        - name: copy-db
          image: $uc_image
          command: ["/bin/sh", "-c", "if [ ! -s /data/h2db.mv.db ]; then cp etc/db/h2db.mv.db /data/h2db.mv.db; fi"]
          volumeMounts:
            - {name: data, mountPath: /data}
      containers:
        - name: unitycatalog
          image: $uc_image
          env:
            - {name: UC_SERVER_ICEBERG_TABLE_ENABLED, value: "true"}
            - {name: UC_SERVER_AUTHORIZATION, value: disable}
            - {name: UC_AWS_REGION, value: us-east-1}
            - name: UC_SERVER_CREDENTIAL_ENCRYPTION_KEY
              valueFrom:
                secretKeyRef: {name: uc-secrets, key: encryption-key}
            - {name: UC_SERVER_S3_COMPATIBLE_STORAGE_STATIC_KEY_VENDING, value: static-key}
          ports:
            - {name: http, containerPort: 8080}
          readinessProbe:
            httpGet: {path: /api/2.1/unity-catalog/catalogs, port: 8080}
            initialDelaySeconds: 5
            periodSeconds: 3
            failureThreshold: 40
          resources:
            requests: {cpu: 200m, memory: 512Mi}
            limits: {cpu: "1", memory: 1Gi}
          volumeMounts:
            - {name: data, mountPath: /data}
            - {name: hibernate, mountPath: /home/unitycatalog/etc/conf/hibernate.properties, subPath: hibernate.properties, readOnly: true}
      volumes:
        - name: data
          persistentVolumeClaim: {claimName: uc-data}
        - name: hibernate
          configMap: {name: uc-hibernate}
---
apiVersion: v1
kind: Service
metadata:
  name: unitycatalog
  namespace: $SCRATCH_NS
spec:
  selector: {app: unitycatalog}
  ports:
    - {name: http, port: 8080, targetPort: 8080}
YAMLEOF

cat > "$tmp/polaris.yaml" <<YAMLEOF
apiVersion: apps/v1
kind: Deployment
metadata:
  name: polaris
  namespace: $SCRATCH_NS
spec:
  replicas: 1
  selector:
    matchLabels: {app: polaris}
  template:
    metadata:
      labels: {app: polaris}
    spec:
      containers:
        - name: polaris
          image: $polaris_image
          env:
            - {name: polaris.realm-context.realms, value: POLARIS}
            - {name: polaris.authentication.type, value: internal}
            - {name: quarkus.otel.sdk.disabled, value: "true"}
            - {name: AWS_REGION, value: us-east-1}
            - name: POLARIS_BOOTSTRAP_CREDENTIALS
              valueFrom:
                secretKeyRef: {name: polaris-bootstrap, key: bootstrap-credentials}
            - name: AWS_ACCESS_KEY_ID
              valueFrom:
                secretKeyRef: {name: spike-s3-creds, key: access-key}
            - name: AWS_SECRET_ACCESS_KEY
              valueFrom:
                secretKeyRef: {name: spike-s3-creds, key: secret-key}
          ports:
            - {name: http, containerPort: 8181}
            - {name: management, containerPort: 8182}
          readinessProbe:
            httpGet: {path: /q/health, port: 8182}
            initialDelaySeconds: 10
            periodSeconds: 3
            failureThreshold: 50
          resources:
            requests: {cpu: 300m, memory: 768Mi}
            limits: {cpu: "1", memory: 1536Mi}
---
apiVersion: v1
kind: Service
metadata:
  name: polaris
  namespace: $SCRATCH_NS
spec:
  selector: {app: polaris}
  ports:
    - {name: http, port: 8181, targetPort: 8181}
    - {name: management, port: 8182, targetPort: 8182}
YAMLEOF

cat > "$tmp/opa.yaml" <<YAMLEOF
apiVersion: apps/v1
kind: Deployment
metadata:
  name: opa
  namespace: $SCRATCH_NS
spec:
  replicas: 1
  selector:
    matchLabels: {app: opa}
  template:
    metadata:
      labels: {app: opa}
    spec:
      containers:
        - name: opa
          image: $opa_image
          args: ["run", "--server", "--ignore=.*", "--addr=:8282", "--config-file=/etc/opa/opa-config.yaml", "/policies"]
          env:
            - {name: TRINO_ALLOW_UNMANAGED_CATALOGS, value: "true"}
            - {name: LAKEKEEPER_URL, value: "http://localhost:8181"}
            - {name: LAKEKEEPER_MAX_BATCH_CHECK_SIZE, value: "1000"}
            - {name: TRINO_ADMIN_USERS, value: "$ADMIN"}
            # Placeholder scratch values: the copied policy only asks about unmapped
            # external catalogs, so no platform bridge credential is copied here.
            - {name: LAKEKEEPER_TOKEN_ENDPOINT, value: "http://127.0.0.1:9/spike-no-token"}
            - {name: LAKEKEEPER_CLIENT_ID, value: "spike-dummy"}
            - {name: LAKEKEEPER_CLIENT_SECRET, value: "spike-dummy"}
            - {name: LAKEKEEPER_SCOPE, value: "spike-dummy"}
          ports:
            - {name: opa, containerPort: 8282}
          readinessProbe:
            httpGet: {path: /health, port: 8282}
            initialDelaySeconds: 2
            periodSeconds: 2
            failureThreshold: 30
          resources:
            requests: {cpu: 50m, memory: 64Mi}
            limits: {cpu: 500m, memory: 512Mi}
          volumeMounts:
            - {name: opa-config, mountPath: /etc/opa, readOnly: true}
            - {name: opa-policies, mountPath: /policies, readOnly: true}
      volumes:
        - name: opa-config
          secret: {secretName: opa-config}
        - name: opa-policies
          configMap: {name: opa-policies}
---
apiVersion: v1
kind: Service
metadata:
  name: opa
  namespace: $SCRATCH_NS
spec:
  selector: {app: opa}
  ports:
    - {name: opa, port: 8282, targetPort: 8282}
YAMLEOF

cat > "$tmp/trino.yaml" <<YAMLEOF
apiVersion: apps/v1
kind: Deployment
metadata:
  name: trino
  namespace: $SCRATCH_NS
spec:
  replicas: 1
  strategy:
    type: Recreate
  selector:
    matchLabels: {app: trino}
  template:
    metadata:
      labels: {app: trino}
    spec:
      securityContext:
        runAsUser: 1000
        runAsGroup: 1000
        fsGroup: 1000
        runAsNonRoot: true
        seccompProfile: {type: RuntimeDefault}
      containers:
        - name: trino
          image: $trino_image
          envFrom:
            - secretRef: {name: trino-env}
          ports:
            - {name: http, containerPort: 8080}
          readinessProbe:
            httpGet: {path: /v1/info, port: 8080, scheme: HTTP}
            initialDelaySeconds: 10
            periodSeconds: 3
            failureThreshold: 60
          resources:
            requests: {cpu: 200m, memory: 512Mi}
            limits: {cpu: "1", memory: 1536Mi}
          securityContext:
            allowPrivilegeEscalation: false
            capabilities: {drop: ["ALL"]}
          volumeMounts:
            - {name: config, mountPath: /etc/trino/config.properties, subPath: config.properties, readOnly: true}
            - {name: config, mountPath: /etc/trino/node.properties, subPath: node.properties, readOnly: true}
            - {name: config, mountPath: /etc/trino/jvm.config, subPath: jvm.config, readOnly: true}
            - {name: config, mountPath: /etc/trino/log.properties, subPath: log.properties, readOnly: true}
            - {name: config, mountPath: /etc/trino/access-control.properties, subPath: access-control.properties, readOnly: true}
            - {name: config, mountPath: /etc/trino/access-control-opa.properties, subPath: access-control-opa.properties, readOnly: true}
            - {name: config, mountPath: /etc/trino/group-provider.properties, subPath: group-provider.properties, readOnly: true}
            - {name: catalogs, mountPath: /etc/trino/catalog, readOnly: true}
            - {name: rules, mountPath: /etc/trino/access-control, readOnly: true}
            - {name: groups, mountPath: /etc/trino/groups, readOnly: true}
            - {name: data, mountPath: /data}
      volumes:
        - name: config
          configMap: {name: trino-config}
        - name: catalogs
          configMap: {name: trino-catalogs}
        - name: rules
          configMap: {name: trino-rules}
        - name: groups
          configMap: {name: trino-groups}
        - name: data
          emptyDir: {}
---
apiVersion: v1
kind: Service
metadata:
  name: trino
  namespace: $SCRATCH_NS
spec:
  selector: {app: trino}
  ports:
    - {name: http, port: 8080, targetPort: 8080}
YAMLEOF

# ---------------------------------------------------------------------------
# 4. Start the throwaway catalogs and setup their metadata/credentials.
# ---------------------------------------------------------------------------
kubectl -n "$SCRATCH_NS" apply -f "$tmp/seaweedfs.yaml" >/dev/null
wait_deploy seaweedfs

if ! kubectl -n "$SCRATCH_NS" exec deploy/seaweedfs -- sh -c \
  'echo "s3.bucket.create -name iceberg" | /usr/bin/weed shell -master=localhost:9333 -filer=localhost:8888' \
  >"$tmp/bucket.log" 2>&1; then
  echo "$NAME: ERROR could not create SeaweedFS bucket iceberg: $(cat "$tmp/bucket.log")" >&2
  exit 1
fi

kubectl -n "$SCRATCH_NS" apply -f "$tmp/uc.yaml" >/dev/null
kubectl -n "$SCRATCH_NS" apply -f "$tmp/polaris.yaml" >/dev/null
kubectl -n "$SCRATCH_NS" apply -f "$tmp/opa.yaml" >/dev/null
wait_deploy unitycatalog
wait_deploy polaris
wait_deploy opa

UC_PORT="$(start_pf unitycatalog 8080 unitycatalog)"
POL_PORT="$(start_pf polaris 8181 polaris)"

python3 - "$tmp/secrets.json" "$tmp" "$POL_PORT" "$UC_PORT" "$SCRATCH_NS" <<'PY'
import base64, json, os, sys, urllib.error, urllib.parse, urllib.request

secrets_path, out, pol_port, uc_port, ns = sys.argv[1:6]
s = json.load(open(secrets_path))
pol_port = int(pol_port)
uc_port = int(uc_port)

def call(method, url, body=None, headers=None):
    hdrs = dict(headers or {})
    data = None
    if body is not None:
        if isinstance(body, (dict, list)):
            data = json.dumps(body).encode()
            hdrs.setdefault("Content-Type", "application/json")
        elif isinstance(body, str):
            data = body.encode()
            hdrs.setdefault("Content-Type", "application/x-www-form-urlencoded")
        else:
            data = body
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()

def check(what, method, url, body=None, headers=None, ok=(200, 201, 204)):
    st, raw = call(method, url, body, headers)
    if st not in ok:
        raise SystemExit("%s failed HTTP %s: %s" % (what, st, raw[:500].decode("utf-8", "replace")))
    return raw

# Unity Catalog OSS objects for the Unity catalog test.
uc = "http://127.0.0.1:%d/api/2.1/unity-catalog" % uc_port
check("unity credential", "POST", uc + "/credentials", {
    "name": "spike-s3", "purpose": "STORAGE",
    "s3_compatible_access_key": {
        "access_key_id": s["s3_access_key"],
        "secret_access_key": s["s3_secret_key"],
    },
})
check("unity external location", "POST", uc + "/external-locations", {
    "name": "spike-loc", "url": "s3://iceberg/uc",
    "credential_name": "spike-s3",
    "endpoint": "http://seaweedfs:8333",
    "path_style_access": True, "comment": "spike",
})
check("unity catalog", "POST", uc + "/catalogs", {
    "name": "splic", "comment": "spike",
    "storage_root": "s3://iceberg/uc/main",
})
check("unity schema", "POST", uc + "/schemas", {
    "name": "default", "catalog_name": "splic", "comment": "spike",
})

# Apache Polaris: internal OAuth2 issuer, catalog, roles and principals.
pb = "http://127.0.0.1:%d" % pol_port

def polaris_token(client_id, client_secret):
    basic = base64.b64encode((client_id + ":" + client_secret).encode()).decode()
    body = urllib.parse.urlencode({
        "grant_type": "client_credentials",
        "scope": "PRINCIPAL_ROLE:ALL",
    })
    raw = check("polaris token for " + client_id, "POST",
                pb + "/api/catalog/v1/oauth/tokens", body,
                {"Authorization": "Basic " + basic, "Polaris-Realm": "POLARIS"})
    return json.loads(raw)

root = polaris_token("root", s["polaris_root_password"])
mh = {"Authorization": "Bearer " + root["access_token"], "Polaris-Realm": "POLARIS"}
mg = pb + "/api/management/v1"

def mgmt(what, method, path, body=None):
    raw = check("polaris " + what, method, mg + path, body, mh)
    return json.loads(raw) if raw else {}

mgmt("catalog", "POST", "/catalogs", {
    "catalog": {
        "type": "INTERNAL",
        "name": "splic",
        "properties": {"default-base-location": "s3://iceberg/polaris"},
        "storageConfigInfo": {
            "storageType": "S3",
            "allowedLocations": ["s3://iceberg/polaris"],
            "region": "us-east-1",
            "endpoint": "http://seaweedfs:8333",
            "endpointInternal": "http://seaweedfs:8333",
            "stsUnavailable": True,
            "pathStyleAccess": True,
        },
    },
})
for role in ("spike_writer_role", "spike_reader_role"):
    mgmt("principal role " + role, "POST", "/principal-roles",
         {"principalRole": {"name": role}})
for role in ("spike_writer_catalog_role", "spike_reader_catalog_role"):
    mgmt("catalog role " + role, "POST", "/catalogs/splic/catalog-roles",
         {"catalogRole": {"name": role}})
creds = {}
for principal, role in (("spike_writer", "spike_writer_role"),
                        ("spike_reader", "spike_reader_role")):
    created = mgmt("principal " + principal, "POST", "/principals",
                   {"principal": {"name": principal}})
    creds[principal] = created["credentials"]
    mgmt("assign role " + role, "PUT",
         "/principals/%s/principal-roles" % principal,
         {"principalRole": {"name": role}})

mgmt("assign writer catalog role", "PUT",
     "/principal-roles/spike_writer_role/catalog-roles/splic",
     {"catalogRole": {"name": "spike_writer_catalog_role"}})
mgmt("assign reader catalog role", "PUT",
     "/principal-roles/spike_reader_role/catalog-roles/splic",
     {"catalogRole": {"name": "spike_reader_catalog_role"}})

def grant(role, privilege):
    mgmt("grant %s %s" % (role, privilege), "PUT",
         "/catalogs/splic/catalog-roles/%s/grants" % role,
         {"grant": {"type": "catalog", "privilege": privilege}})

grant("spike_writer_catalog_role", "CATALOG_MANAGE_CONTENT")
for priv in ("NAMESPACE_LIST", "TABLE_LIST", "NAMESPACE_READ_PROPERTIES",
             "TABLE_READ_PROPERTIES", "TABLE_READ_DATA", "CATALOG_READ_PROPERTIES"):
    grant("spike_reader_catalog_role", priv)

reader_tok = polaris_token(creds["spike_reader"]["clientId"],
                           creds["spike_reader"]["clientSecret"])
meta = {k: reader_tok.get(k) for k in ("token_type", "issued_token_type", "expires_in")}
meta["has_refresh_token"] = "refresh_token" in reader_tok
meta["response_keys"] = sorted(reader_tok.keys())
with open(os.path.join(out, "polaris-token-meta.json"), "w") as f:
    json.dump(meta, f)
with open(os.path.join(out, "polaris-creds.json"), "w") as f:
    json.dump(creds, f)

def secret(name, data):
    return {"apiVersion": "v1", "kind": "Secret",
            "metadata": {"name": name, "namespace": ns},
            "type": "Opaque", "stringData": data}

with open(os.path.join(out, "trino-env.json"), "w") as f:
    json.dump(secret("trino-env", {
        "POLARIS_CLIENT_ID": creds["spike_reader"]["clientId"],
        "POLARIS_CLIENT_SECRET": creds["spike_reader"]["clientSecret"],
        "POLARIS_TOKEN": reader_tok["access_token"],
        "UC_TOKEN": s["uc_token"],
        "S3_ACCESS_KEY": s["s3_access_key"],
        "S3_SECRET_KEY": s["s3_secret_key"],
    }), f)
with open(os.path.join(out, "polaris-writer-creds.json"), "w") as f:
    json.dump(secret("polaris-writer-creds", {
        "client-id": creds["spike_writer"]["clientId"],
        "client-secret": creds["spike_writer"]["clientSecret"],
    }), f)
PY

kubectl -n "$SCRATCH_NS" apply -f "$tmp/trino-env.json" >/dev/null
kubectl -n "$SCRATCH_NS" apply -f "$tmp/polaris-writer-creds.json" >/dev/null

# Spark workload pod manifests: all four use the pinned platform Spark image.
python3 - "$tmp" "$spark_image" "$SCRATCH_NS" <<'PY'
import json, os, sys
out, image, ns = sys.argv[1:4]

def secret_env(name, secret, key):
    return {"name": name,
            "valueFrom": {"secretKeyRef": {"name": secret, "key": key}}}

s3_env = [
    secret_env("S3_ACCESS_KEY", "spike-s3-creds", "access-key"),
    secret_env("S3_SECRET_KEY", "spike-s3-creds", "secret-key"),
]
writer_env = [
    secret_env("POLARIS_CLIENT_ID", "polaris-writer-creds", "client-id"),
    secret_env("POLARIS_CLIENT_SECRET", "polaris-writer-creds", "client-secret"),
]

specs = [
    ("seed-uc", "seed-uc-script", "seed_uc.py",
     [{"name": "HOME", "value": "/tmp"}] + s3_env, "500m", "1Gi"),
    ("seed-polaris", "seed-polaris-script", "seed_polaris.py",
     [{"name": "HOME", "value": "/tmp"}] + writer_env + s3_env, "500m", "1Gi"),
    ("spark-read", "spark-read-script", "spark_read.py",
     [{"name": "HOME", "value": "/tmp"},
      secret_env("POLARIS_TOKEN", "trino-env", "POLARIS_TOKEN")] + s3_env,
     "300m", "768Mi"),
    ("spark-alter", "spark-alter-script", "spark_alter.py",
     [{"name": "HOME", "value": "/tmp"}] + writer_env + s3_env, "300m", "768Mi"),
]

for name, cm, script, env, req_cpu, req_mem in specs:
    pod = {
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "namespace": ns},
        "spec": {
            "restartPolicy": "Never",
            "imagePullSecrets": [{"name": "ghcr-creds"}],
            "securityContext": {"runAsNonRoot": True, "runAsUser": 185,
                                "runAsGroup": 185, "fsGroup": 185},
            "containers": [{
                "name": "workload", "image": image,
                "command": ["/opt/spark/bin/spark-submit"],
                "args": ["--master", "local[1]",
                         "--conf", "spark.ui.enabled=false",
                         "--conf", "spark.sql.shuffle.partitions=2",
                         "--conf",
                         "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
                         "/opt/spike/" + script],
                "env": env,
                "resources": {
                    "requests": {"cpu": req_cpu, "memory": req_mem},
                    "limits": {"cpu": "2", "memory": "3Gi"},
                },
                "volumeMounts": [{"name": "script", "mountPath": "/opt/spike",
                                  "readOnly": True}],
            }],
            "volumes": [{"name": "script", "configMap": {"name": cm}}],
        },
    }
    with open(os.path.join(out, name + "-pod.json"), "w") as f:
        json.dump(pod, f)
PY

for pod in seed-uc seed-polaris; do
  kubectl -n "$SCRATCH_NS" apply -f "$tmp/${pod}-pod.json" >/dev/null
  wait_pod_succeeded "$pod"
  kubectl -n "$SCRATCH_NS" logs "$pod" > "$tmp/${pod}.log" 2>&1
done

# Writes are refused by the Unity server too (not just Trino's read_only setting).
set_env_restart unitycatalog UC_SERVER_ICEBERG_TABLE_ENABLED=false
stop_pf unitycatalog
UC_PORT="$(start_pf unitycatalog 8080 unitycatalog)"

kubectl -n "$SCRATCH_NS" apply -f "$tmp/trino.yaml" >/dev/null
wait_deploy trino
TRINO_PORT="$(start_pf trino 8080 trino)"
wait_trino_ready "$TRINO_PORT"

# ---------------------------------------------------------------------------
# 5. Measurements. Only the R lines are printed to stdout.
# ---------------------------------------------------------------------------
python3 - "$tmp" "$MEMBER" <<'PY'
import json, sys
out, member = sys.argv[1:3]
req = [
    {"label": "polaris_a_show", "user": member, "sql": "SHOW TABLES FROM polaris_a.default"},
    {"label": "polaris_a_select", "user": member, "sql": "SELECT id, note FROM polaris_a.default.events ORDER BY id"},
    {"label": "polaris_b_show", "user": member, "sql": "SHOW TABLES FROM polaris_b.default"},
    {"label": "polaris_b_select", "user": member, "sql": "SELECT id, note FROM polaris_b.default.events ORDER BY id"},
    {"label": "unity_show", "user": member, "sql": "SHOW TABLES FROM unity.default"},
    {"label": "unity_select", "user": member, "sql": "SELECT id, note FROM unity.default.events ORDER BY id"},
]
json.dump(req, open(out + "/r1-req.json", "w"))
PY
trino_query_file "$tmp/r1-req.json" "$tmp/r1.json"

python3 - "$tmp/r1.json" "$tmp/catalog-props.json" "$tmp/R1.txt" <<'PY'
import json, sys
res = json.load(open(sys.argv[1]))
props = json.load(open(sys.argv[2]))
out = sys.argv[3]
by = {r["label"]: r for r in res}
for label, r in by.items():
    if r["error"]:
        raise SystemExit("R1 query %s failed: %s" % (label, json.dumps(r["error"])))
expected = {
    "polaris_a_show": [["events"]],
    "polaris_a_select": [[1, "polaris-alpha"], [2, "polaris-beta"], [3, "polaris-gamma"]],
    "polaris_b_show": [["events"]],
    "polaris_b_select": [[1, "polaris-alpha"], [2, "polaris-beta"], [3, "polaris-gamma"]],
    "unity_show": [["events"]],
    "unity_select": [[1, "alpha"], [2, "beta"], [3, "gamma"]],
}
for label, want in expected.items():
    if by[label]["rows"] != want:
        raise SystemExit("R1 %s rows %r != %r" % (label, by[label]["rows"], want))
def j(x):
    return json.dumps(x, ensure_ascii=False, separators=(",", ":"))
def pstr(name):
    return name + "{" + ",".join("%s=%s" % (k, v) for k, v in props[name]) + "}"
line = (
    "R1: list/read: "
    "polaris_a(client_credentials) SHOW TABLES=" + j(by["polaris_a_show"]["rows"]) +
    " SELECT=" + j(by["polaris_a_select"]["rows"]) + "; "
    "polaris_b(static_token) SHOW TABLES=" + j(by["polaris_b_show"]["rows"]) +
    " SELECT=" + j(by["polaris_b_select"]["rows"]) + "; "
    "unity(static_token,read_only) SHOW TABLES=" + j(by["unity_show"]["rows"]) +
    " SELECT=" + j(by["unity_select"]["rows"]) + "; "
    "properties: " + pstr("polaris_a") + " " + pstr("polaris_b") + " " + pstr("unity") + "; "
    "credential_forms: Polaris internal OAuth2 supports client_credentials (scope PRINCIPAL_ROLE:ALL) "
    "and a static bearer token from its token endpoint; Unity Catalog accepts a static bearer "
    "(authorization disabled for this spike, any value accepted); oidc_client_credentials=not tested: "
    "Polaris internal OAuth2 issuer used instead and no scratch Keycloak client created."
)
open(out, "w").write(line + "\n")
PY
cat "$tmp/R1.txt"

python3 - "$tmp" "$MEMBER" <<'PY'
import json, sys
out, member = sys.argv[1:3]
req = [
    {"label": "unity_create", "user": member, "sql": "CREATE TABLE unity.default.spike_write (id bigint)"},
    {"label": "unity_insert", "user": member, "sql": "INSERT INTO unity.default.events VALUES (4, 'delta')"},
    {"label": "unity_delete", "user": member, "sql": "DELETE FROM unity.default.events WHERE id = 1"},
    {"label": "unity_drop", "user": member, "sql": "DROP TABLE unity.default.events"},
    {"label": "unity_count", "user": member, "sql": "SELECT count(*) FROM unity.default.events"},
    {"label": "polaris_create", "user": member, "sql": "CREATE TABLE polaris_a.default.spike_write (id bigint)"},
    {"label": "polaris_insert", "user": member, "sql": "INSERT INTO polaris_a.default.events VALUES (4, 'polaris-delta')"},
    {"label": "polaris_delete", "user": member, "sql": "DELETE FROM polaris_a.default.events WHERE id = 1"},
    {"label": "polaris_drop", "user": member, "sql": "DROP TABLE polaris_a.default.events"},
    {"label": "polaris_count", "user": member, "sql": "SELECT count(*) FROM polaris_a.default.events"},
]
json.dump(req, open(out + "/r2-req.json", "w"))
PY
trino_query_file "$tmp/r2-req.json" "$tmp/r2.json"

R2_DIRECT="$(UC_PORT="$UC_PORT" POL_PORT="$POL_PORT" python3 - "$tmp/trino-env.json" <<'PY'
import json, os, sys, urllib.error, urllib.request
env = json.load(open(sys.argv[1]))["stringData"]
uc_port = int(os.environ["UC_PORT"])
pol_port = int(os.environ["POL_PORT"])

def call(method, url, body=None, headers=None):
    data = None
    if body is not None:
        data = json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")

uc_base = "http://127.0.0.1:%d/api/2.1/unity-catalog/iceberg" % uc_port
st_cfg, raw_cfg = call("GET", uc_base + "/v1/config?warehouse=splic",
                       headers={"Authorization": "Bearer not_used"})
st_uc, raw_uc = call(
    "POST", uc_base + "/v1/catalogs/splic/namespaces/default/tables",
    {"name": "spike_direct",
     "schema": {"type": "struct", "schema-id": 0,
                "fields": [{"id": 1, "name": "id", "required": False, "type": "long"}]}},
    {"Authorization": "Bearer not_used", "Content-Type": "application/json"})
try:
    uc_err = json.loads(raw_uc).get("error", {})
except Exception:
    uc_err = {"message": raw_uc[:200]}
pol_base = "http://127.0.0.1:%d/api/catalog" % pol_port
st_pol, raw_pol = call(
    "POST", pol_base + "/v1/splic/namespaces/default/tables",
    {"name": "spike_direct",
     "schema": {"type": "struct", "schema-id": 0,
                "fields": [{"id": 1, "name": "id", "required": False, "type": "long"}]}},
    {"Authorization": "Bearer " + env["POLARIS_TOKEN"], "Content-Type": "application/json"})
try:
    pol_err = json.loads(raw_pol).get("error", {})
except Exception:
    pol_err = {"message": raw_pol[:200]}
out = {
    "unity_config_http": st_cfg,
    "unity_http": st_uc,
    "unity_message": uc_err.get("message"),
    "unity_type": uc_err.get("type"),
    "unity_code": uc_err.get("code"),
    "polaris_http": st_pol,
    "polaris_message": pol_err.get("message") or pol_err.get("type") or raw_pol[:160],
}
print(json.dumps(out, ensure_ascii=False, separators=(",", ":")))
PY
)"

python3 - "$tmp/r2.json" "$tmp/R2.txt" "$R2_DIRECT" <<'PY'
import json, sys
res = json.load(open(sys.argv[1]))
out, direct = sys.argv[2], json.loads(sys.argv[3])
by = {r["label"]: r for r in res}
for name in ("unity_create", "unity_insert", "unity_delete", "unity_drop",
             "polaris_create", "polaris_insert", "polaris_delete", "polaris_drop"):
    if not by[name]["error"]:
        raise SystemExit("R2 write %s unexpectedly succeeded: %s" % (name, by[name]["rows"]))
for name in ("unity_count", "polaris_count"):
    if by[name]["error"] or by[name]["rows"] != [[3]]:
        raise SystemExit("R2 %s rows=%r error=%r (expected 3 rows intact)" %
                         (name, by[name]["rows"], by[name]["error"]))
def fmt(label):
    e = by[label]["error"]
    return "%s=%s/%s:%s" % (label.split("_", 1)[1].upper(),
                            e.get("errorName"), e.get("errorType"), e.get("message"))
def j(x):
    return json.dumps(x, ensure_ascii=False, separators=(",", ":"))
uc_direct = "unity direct POST create table HTTP %s %s (code %s; config HTTP %s)" % (
    direct["unity_http"], direct["unity_message"], direct["unity_code"],
    direct["unity_config_http"])
if direct.get("polaris_message"):
    pol_direct = "polaris direct POST create table with reader token HTTP %s %s" % (
        direct["polaris_http"], direct["polaris_message"])
else:
    pol_direct = "polaris direct POST create table with reader token HTTP %s" % direct["polaris_http"]
line = (
    "R2: write refused: unity(" + " ".join(fmt(x) for x in
        ("unity_create", "unity_insert", "unity_delete", "unity_drop")) +
    ") rows_after=" + j(by["unity_count"]["rows"]) + "; polaris(" +
    " ".join(fmt(x) for x in
        ("polaris_create", "polaris_insert", "polaris_delete", "polaris_drop")) +
    ") rows_after=" + j(by["polaris_count"]["rows"]) + "; direct-server: " +
    uc_direct + "; " + pol_direct + "."
)
open(out, "w").write(line + "\n")
PY
cat "$tmp/R2.txt"

# R3: credential storage, expiry metadata and rotation. Secrets are read from the API
# into Python memory only and never written to a scratch file; only the aggregate scan
# result is kept.
python3 - "$SCRATCH_NS" "$tmp/r3-scan.json" <<'PY'
import base64, json, re, subprocess, sys
ns, out = sys.argv[1:3]
def get(kind):
    return json.loads(subprocess.check_output(
        ["kubectl", "-n", ns, "get", kind, "-o", "json"], text=True))
secrets = get("secrets")
configmaps = get("configmaps")
deployments = get("deployments")
pods = get("pods")
secret_values = []
for item in secrets.get("items", []):
    name = item["metadata"]["name"]
    for key, val in (item.get("data") or {}).items():
        try:
            raw = base64.b64decode(val).decode("utf-8")
        except Exception:
            continue
        if len(raw) >= 16:
            secret_values.append((name, key, raw))
hits = []
def scan_text(label, text):
    for sname, skey, raw in secret_values:
        if raw in text:
            hits.append("%s<-%s/%s" % (label, sname, skey))
for item in configmaps.get("items", []):
    cmname = item["metadata"]["name"]
    for key, val in (item.get("data") or {}).items():
        if isinstance(val, str):
            scan_text("configmap/%s/%s" % (cmname, key), val)
for kind, items in (("deployment", deployments.get("items", [])),
                    ("pod", pods.get("items", []))):
    for item in items:
        name = item["metadata"]["name"]
        scan_text("%s/%s" % (kind, name), json.dumps(item, ensure_ascii=False))
placeholders = set()
for item in configmaps.get("items", []):
    if item["metadata"]["name"] == "trino-catalogs":
        for val in (item.get("data") or {}).values():
            placeholders.update(re.findall(r"\$\{ENV:[A-Z0-9_]+\}", val))
res = {
    "configmaps_scanned": len(configmaps.get("items", [])),
    "pod_specs_scanned": len(deployments.get("items", [])) + len(pods.get("items", [])),
    "secret_values_checked": len(secret_values),
    "hits": sorted(set(hits)),
    "placeholders": sorted(placeholders),
}
json.dump(res, open(out, "w"))
PY

python3 - "$tmp/trino-env.json" "$tmp/trino-env-bad.json" <<'PY'
import json, sys
src, dst = sys.argv[1:3]
o = json.load(open(src))
o["metadata"]["name"] = "trino-env"
sd = o["stringData"]
sd["POLARIS_CLIENT_SECRET"] = "invalid-rotated-secret"
sd["POLARIS_TOKEN"] = "invalid-rotated-token"
json.dump(o, open(dst, "w"))
PY
kubectl -n "$SCRATCH_NS" apply -f "$tmp/trino-env-bad.json" >/dev/null

python3 - "$tmp" "$MEMBER" <<'PY'
import json, sys
out, member = sys.argv[1:3]
json.dump([
    {"label": "a", "user": member, "sql": "SELECT id, note FROM polaris_a.default.events ORDER BY id"},
    {"label": "b", "user": member, "sql": "SELECT id, note FROM polaris_b.default.events ORDER BY id"},
], open(out + "/r3-running-req.json", "w"))
PY
trino_query_file "$tmp/r3-running-req.json" "$tmp/r3-running.json"

rollout_restart trino
stop_pf trino
TRINO_PORT="$(start_pf trino 8080 trino)"
wait_trino_ready "$TRINO_PORT"
trino_query_file "$tmp/r3-running-req.json" "$tmp/r3-bad.json"

kubectl -n "$SCRATCH_NS" apply -f "$tmp/trino-env.json" >/dev/null
rollout_restart trino
stop_pf trino
TRINO_PORT="$(start_pf trino 8080 trino)"
wait_trino_ready "$TRINO_PORT"
trino_query_file "$tmp/r3-running-req.json" "$tmp/r3-restored.json"

python3 - "$tmp/r3-scan.json" "$tmp/polaris-token-meta.json" \
  "$tmp/r3-running.json" "$tmp/r3-bad.json" "$tmp/r3-restored.json" "$tmp/R3.txt" <<'PY'
import json, sys
scan = json.load(open(sys.argv[1]))
meta = json.load(open(sys.argv[2]))
running = {r["label"]: r for r in json.load(open(sys.argv[3]))}
bad = {r["label"]: r for r in json.load(open(sys.argv[4]))}
restored = {r["label"]: r for r in json.load(open(sys.argv[5]))}
out = sys.argv[6]
rows = [[1, "polaris-alpha"], [2, "polaris-beta"], [3, "polaris-gamma"]]
def j(x):
    return json.dumps(x, ensure_ascii=False, separators=(",", ":"))
def err(r):
    e = r.get("error")
    if not e:
        return "rows=" + j(r.get("rows"))
    causes = " -> ".join(e.get("causes") or [])
    s = "%s/%s %s" % (e.get("errorName"), e.get("errorType"), j(e.get("message")))
    if causes:
        s += " cause=" + causes
    return s
def ok(r):
    return r.get("error") is None and r.get("rows") == rows
running_ok = all(ok(running[l]) for l in ("a", "b"))
bad_failed = all(bad[l].get("error") is not None for l in ("a", "b"))
restored_ok = all(ok(restored[l]) for l in ("a", "b"))
requires_restart = "yes" if running_ok and bad_failed else ("no" if not running_ok else "unclear")
line = (
    "R3: credentials: configmap_secret_value_hits=" + j(scan["hits"]) +
    " (scanned %d ConfigMaps + %d pod specs against %d Secret values); " % (
        scan["configmaps_scanned"], scan["pod_specs_scanned"], scan["secret_values_checked"]) +
    "indirection=Secret trino-env mounted envFrom + catalog properties placeholders " +
    j(scan["placeholders"]) + "; " +
    "expiry=polaris token_type=%s issued_token_type=%s expires_in=%s has_refresh_token=%s "
    "response_keys=%s (no refresh token; Unity static bearer has no server expiry; "
    "Trino Iceberg connector does not expose expiry); " % (
        meta.get("token_type"), meta.get("issued_token_type"), meta.get("expires_in"),
        str(meta.get("has_refresh_token")).lower(), j(meta.get("response_keys"))) +
    "rotation=Secret patched invalid: running pod polaris_a " + err(running["a"]) +
    " polaris_b " + err(running["b"]) + "; after rollout restart polaris_a " + err(bad["a"]) +
    " polaris_b " + err(bad["b"]) + "; restored Secret + rollout restart polaris_a " +
    err(restored["a"]) + " polaris_b " + err(restored["b"]) + "; requires_restart=" +
    requires_restart + " restored_ok=" + ("yes" if restored_ok else "no") +
    " (Secret change is not picked up by a running Trino without restart)."
)
open(out, "w").write(line + "\n")
PY
cat "$tmp/R3.txt"

# R4: platform file rules + OPA bridge layer (policies/config copied from $NS).
cat > "$tmp/opa_probe.py" <<'PY'
#!/usr/bin/env python3
import json, os, sys, urllib.request
port = int(os.environ["OPA_PORT"])
MEMBER = os.environ["MEMBER"]
NONMEMBER = os.environ["NONMEMBER"]

def ctx(user, groups):
    return {"identity": {"user": user, "groups": list(groups)}, "properties": {},
            "softwareStack": {"trinoVersion": "484"}}

def table_action(op, columns=None):
    t = {"catalogName": "polaris_a", "schemaName": "default", "tableName": "events"}
    if columns is not None:
        t["columns"] = columns
    a = {"operation": op, "resource": {"table": t}}
    if op == "SelectFromColumns":
        a["resource"]["table"] = t
    return a

def batch_action(op):
    return {"operation": op,
            "filterResources": [{"table": {"catalogName": "polaris_a",
                                           "schemaName": "default",
                                           "tableName": "events"}}]}

cases = {
    "single_select_member": ("/v1/data/stardelt/allow",
        {"action": {"operation": "SelectFromColumns",
                    "resource": {"table": {"catalogName": "polaris_a",
                                           "schemaName": "default",
                                           "tableName": "events",
                                           "columns": ["id", "note"]}}},
         "context": ctx(MEMBER, ["stardelt-users"])}),
    "single_select_nonmember": ("/v1/data/stardelt/allow",
        {"action": {"operation": "SelectFromColumns",
                    "resource": {"table": {"catalogName": "polaris_a",
                                           "schemaName": "default",
                                           "tableName": "events",
                                           "columns": ["id", "note"]}}},
         "context": ctx(NONMEMBER, [])}),
    "single_access_catalog_member": ("/v1/data/stardelt/allow",
        {"action": {"operation": "AccessCatalog",
                    "resource": {"catalog": {"name": "polaris_a"}}},
         "context": ctx(MEMBER, ["stardelt-users"])}),
    "single_access_catalog_nonmember": ("/v1/data/stardelt/allow",
        {"action": {"operation": "AccessCatalog",
                    "resource": {"catalog": {"name": "polaris_a"}}},
         "context": ctx(NONMEMBER, [])}),
    "batch_select_member": ("/v1/data/stardelt/batch",
        {"action": batch_action("SelectFromColumns"),
         "context": ctx(MEMBER, ["stardelt-users"])}),
    "batch_select_nonmember": ("/v1/data/stardelt/batch",
        {"action": batch_action("SelectFromColumns"),
         "context": ctx(NONMEMBER, [])}),
}
out = {}
for name, (path, inp) in cases.items():
    data = json.dumps({"input": inp}).encode()
    req = urllib.request.Request("http://127.0.0.1:%d%s" % (port, path),
                                 data=data, headers={"Content-Type": "application/json"})
    try:
        out[name] = {"path": path, "response": json.loads(urllib.request.urlopen(req, timeout=30).read())}
    except Exception as exc:
        out[name] = {"path": path, "error": str(exc)}
print(json.dumps(out, ensure_ascii=False))
PY

python3 - "$tmp" "$MEMBER" "$NONMEMBER" "$ADMIN" <<'PY'
import json, sys
out, member, nonmember, admin = sys.argv[1:5]
json.dump([
    {"label": "member", "user": member, "sql": "SELECT id, note FROM polaris_a.default.events ORDER BY id"},
    {"label": "nonmember", "user": nonmember, "sql": "SELECT id, note FROM polaris_a.default.events ORDER BY id"},
    {"label": "admin", "user": admin, "sql": "SELECT id, note FROM polaris_a.default.events ORDER BY id"},
], open(out + "/r4-baseline-req.json", "w"))
PY
trino_query_file "$tmp/r4-baseline-req.json" "$tmp/r4-baseline.json"

OPA_PORT="$(start_pf opa 8282 opa)"
wait_opa_ready "$OPA_PORT"
OPA_PORT="$OPA_PORT" MEMBER="$MEMBER" NONMEMBER="$NONMEMBER" \
  python3 "$tmp/opa_probe.py" > "$tmp/opa-true.json"

set_env_restart opa TRINO_ALLOW_UNMANAGED_CATALOGS=false
stop_pf opa
OPA_PORT="$(start_pf opa 8282 opa)"
wait_opa_ready "$OPA_PORT"
OPA_PORT="$OPA_PORT" MEMBER="$MEMBER" NONMEMBER="$NONMEMBER" \
  python3 "$tmp/opa_probe.py" > "$tmp/opa-false.json"

# Warm-up queries discard Trino's OPA client keep-alive connection to the old pod
# after the OPA rollout, so the recorded queries below see the new policy answer, not
# a stale-connection "Failed to query OPA backend" internal error.
python3 - "$tmp" "$MEMBER" <<'PY'
import json, sys
out, member = sys.argv[1:3]
json.dump([
    {"label": "warmup1", "user": member, "sql": "SELECT id, note FROM polaris_a.default.events ORDER BY id"},
    {"label": "warmup2", "user": member, "sql": "SELECT id, note FROM polaris_a.default.events ORDER BY id"},
], open(out + "/r4-warmup-req.json", "w"))
PY
trino_query_file "$tmp/r4-warmup-req.json" "$tmp/r4-warmup.json"

python3 - "$tmp" "$MEMBER" "$NONMEMBER" <<'PY'
import json, sys
out, member, nonmember = sys.argv[1:4]
json.dump([
    {"label": "member", "user": member, "sql": "SELECT id, note FROM polaris_a.default.events ORDER BY id"},
    {"label": "nonmember", "user": nonmember, "sql": "SELECT id, note FROM polaris_a.default.events ORDER BY id"},
], open(out + "/r4-opa-false-req.json", "w"))
PY
trino_query_file "$tmp/r4-opa-false-req.json" "$tmp/r4-opa-false.json"

set_env_restart opa TRINO_ALLOW_UNMANAGED_CATALOGS=true
stop_pf opa
OPA_PORT="$(start_pf opa 8282 opa)"
wait_opa_ready "$OPA_PORT"

python3 - "$tmp/rules-baseline.json" "$tmp/rules-restricted.json" <<'PY'
import json, sys
rules = json.load(open(sys.argv[1]))
cat = rules.setdefault("catalogs", [])
idx = None
for i in range(len(cat) - 1, -1, -1):
    r = cat[i]
    if set(r.keys()) == {"allow"} and r.get("allow") == "all":
        idx = i
        break
if idx is None:
    idx = len(cat)
extra = [
    {"group": "stardelt-users", "catalog": "polaris_a", "allow": "all"},
    {"catalog": "polaris_a", "allow": "none"},
]
cat[idx:idx] = extra
json.dump(rules, open(sys.argv[2], "w"), indent=2)
PY
apply_configmap_files trino-rules "rules.json=$tmp/rules-restricted.json"
rollout_restart trino
stop_pf trino
TRINO_PORT="$(start_pf trino 8080 trino)"
wait_trino_ready "$TRINO_PORT"

python3 - "$tmp" "$MEMBER" "$NONMEMBER" "$ADMIN" <<'PY'
import json, sys
out, member, nonmember, admin = sys.argv[1:5]
json.dump([
    {"label": "member_polaris_a", "user": member, "sql": "SELECT id, note FROM polaris_a.default.events ORDER BY id"},
    {"label": "member_polaris_b", "user": member, "sql": "SELECT id, note FROM polaris_b.default.events ORDER BY id"},
    {"label": "admin_polaris_a", "user": admin, "sql": "SELECT id, note FROM polaris_a.default.events ORDER BY id"},
    {"label": "nonmember_polaris_a_select", "user": nonmember, "sql": "SELECT id, note FROM polaris_a.default.events ORDER BY id"},
    {"label": "nonmember_polaris_a_show", "user": nonmember, "sql": "SHOW TABLES FROM polaris_a.default"},
    {"label": "nonmember_polaris_b", "user": nonmember, "sql": "SELECT id, note FROM polaris_b.default.events ORDER BY id"},
], open(out + "/r4-restricted-req.json", "w"))
PY
trino_query_file "$tmp/r4-restricted-req.json" "$tmp/r4-restricted.json"

python3 - "$tmp/r4-baseline.json" "$tmp/opa-true.json" "$tmp/r4-opa-false.json" \
  "$tmp/opa-false.json" "$tmp/r4-restricted.json" "$tmp/R4.txt" "$NS" <<'PY'
import json, sys
baseline = {r["label"]: r for r in json.load(open(sys.argv[1]))}
opa_true = json.load(open(sys.argv[2]))
opa_false_trino = {r["label"]: r for r in json.load(open(sys.argv[3]))}
opa_false = json.load(open(sys.argv[4]))
restricted = {r["label"]: r for r in json.load(open(sys.argv[5]))}
out = sys.argv[6]
platform_ns = sys.argv[7]
rows = [[1, "polaris-alpha"], [2, "polaris-beta"], [3, "polaris-gamma"]]
for label in ("member", "nonmember", "admin"):
    if baseline[label]["error"] or baseline[label]["rows"] != rows:
        raise SystemExit("R4 baseline query %s failed: %r / %r" %
                         (label, baseline[label]["error"], baseline[label]["rows"]))
def result(resp):
    if "error" in resp:
        return "error:" + resp["error"]
    r = resp.get("response", {})
    if "result" in r:
        return json.dumps(r["result"], ensure_ascii=False, separators=(",", ":"))
    return json.dumps(r, ensure_ascii=False, separators=(",", ":"))
def j(x):
    return json.dumps(x, ensure_ascii=False, separators=(",", ":"))
def err(r):
    e = r["error"]
    if not e:
        return "none rows=" + j(r["rows"])
    return "%s/%s %s" % (e.get("errorName"), e.get("errorType"), j(e.get("message")))
line = (
    "R4: OPA: layers=file (security.config-file=/etc/trino/access-control/rules.json) + "
    "opa (opa.policy.uri=/v1/data/stardelt/allow, batched=/v1/data/stardelt/batch, "
    "policies/config copied from platform " + platform_ns + "; scratch OPA is required because platform "
    "NetworkPolicy lakekeeper-ingress blocks scratch->platform OPA); "
    "platform_rules+allowUnmanagedCatalogs=true: member/nonmember/admin all read polaris_a "
    "rows=" + j(rows) + "; opa true: single_select_member=" +
    result(opa_true["single_select_member"]) + " single_select_nonmember=" +
    result(opa_true["single_select_nonmember"]) + " access_catalog_member=" +
    result(opa_true["single_access_catalog_member"]) + " access_catalog_nonmember=" +
    result(opa_true["single_access_catalog_nonmember"]) + " batch_member=" +
    result(opa_true["batch_select_member"]) + " batch_nonmember=" +
    result(opa_true["batch_select_nonmember"]) + "; "
    "opa_input_operations=SelectFromColumns uses action.resource.table.{catalogName,schemaName,tableName,columns}, "
    "AccessCatalog uses action.resource.catalog.name, context.identity.{user,groups}; "
    "allowUnmanagedCatalogs=false: opa single_select_member=" +
    result(opa_false["single_select_member"]) + " single_select_nonmember=" +
    result(opa_false["single_select_nonmember"]) + " batch_member=" +
    result(opa_false["batch_select_member"]) + " batch_nonmember=" +
    result(opa_false["batch_select_nonmember"]) + " and Trino member=" +
    err(opa_false_trino["member"]) + " nonmember=" + err(opa_false_trino["nonmember"]) + "; "
    "added_rules={\"group\":\"stardelt-users\",\"catalog\":\"polaris_a\",\"allow\":\"all\"} + "
    "{\"catalog\":\"polaris_a\",\"allow\":\"none\"} before catch-all: "
    "member_polaris_a=" + err(restricted["member_polaris_a"]) +
    " member_polaris_b=" + err(restricted["member_polaris_b"]) +
    " admin_polaris_a=" + err(restricted["admin_polaris_a"]) +
    " nonmember_polaris_a_select=" + err(restricted["nonmember_polaris_a_select"]) +
    " nonmember_polaris_a_show=" + err(restricted["nonmember_polaris_a_show"]) +
    " nonmember_polaris_b=" + err(restricted["nonmember_polaris_b"]) + "; "
    "needed: file rule (default catch-all admits every user) and an OPA rule/mapping — "
    "an unmapped catalog is admitted to every authenticated user under allowUnmanagedCatalogs=true "
    "and denied to everyone (even members) under false; an external catalog needs an explicit "
    "file rule per user/group and either a bridge catalog mapping (trinoCatalog->warehouse in "
    "lakekeeper.yaml/OPA catalogs.rego) or an OPA policy rule for external catalogs."
)
open(out, "w").write(line + "\n")
PY
cat "$tmp/R4.txt"

# R5: pinned Spark reads the same table.
kubectl -n "$SCRATCH_NS" apply -f "$tmp/spark-read-pod.json" >/dev/null
wait_pod_succeeded spark-read
kubectl -n "$SCRATCH_NS" logs spark-read > "$tmp/spark-read.log" 2>&1

python3 - "$tmp/spark-read.log" "$tmp/R5.txt" "$SCRATCH_NS" "$spark_image" <<'PY'
import ast, json, sys
log = open(sys.argv[1], errors="replace").read()
out, ns, image = sys.argv[2:5]
rows = None
for line in log.splitlines():
    if "SPARK_ROWS" in line:
        payload = line.split("SPARK_ROWS", 1)[1].strip()
        try:
            parsed = ast.literal_eval(payload)
            rows = [list(x) for x in parsed]
        except Exception as exc:
            raise SystemExit("cannot parse SPARK_ROWS line: %r (%s)" % (payload, exc))
if rows is None:
    raise SystemExit("spark-read log has no SPARK_ROWS line (tail): " + log[-500:])
want = [[1, "polaris-alpha"], [2, "polaris-beta"], [3, "polaris-gamma"]]
if rows != want:
    raise SystemExit("R5 Spark rows %r != %r" % (rows, want))
p = "spark.sql.catalog.external"
props = [
    ("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"),
    (p, "org.apache.iceberg.spark.SparkCatalog"),
    (p + ".type", "rest"),
    (p + ".uri", "http://polaris.%s.svc.cluster.local:8181/api/catalog" % ns),
    (p + ".warehouse", "splic"),
    (p + ".token", "<Secret trino-env key POLARIS_TOKEN>"),
    (p + ".io-impl", "org.apache.iceberg.aws.s3.S3FileIO"),
    (p + ".s3.endpoint", "http://seaweedfs.%s.svc.cluster.local:8333" % ns),
    (p + ".s3.region", "us-east-1"),
    (p + ".s3.path-style-access", "true"),
    (p + ".s3.access-key-id", "<Secret spike-s3-creds key access-key>"),
    (p + ".s3.secret-access-key", "<Secret spike-s3-creds key secret-key>"),
]
line = ("R5: Spark: pod=spark-read image=" + image + " rows=" +
        json.dumps(rows, ensure_ascii=False, separators=(",", ":")) +
        "; properties=" + ",".join("%s=%s" % kv for kv in props) + ".")
open(out, "w").write(line + "\n")
PY
cat "$tmp/R5.txt"

# R6: cold query wall time and upstream schema change visibility.
cold_run() { # label_first sql_first label_second sql_second out_json
  local l1="$1" s1="$2" l2="$3" s2="$4" out="$5"
  rollout_restart trino
  stop_pf trino
  TRINO_PORT="$(start_pf trino 8080 trino)"
  wait_trino_ready "$TRINO_PORT"
  python3 - "$l1" "$s1" "$l2" "$s2" "$MEMBER" "$tmp/cold-req.json" <<'PY'
import json, sys
l1, s1, l2, s2, member, out = sys.argv[1:7]
json.dump([
    {"label": l1, "user": member, "sql": s1},
    {"label": l2, "user": member, "sql": s2},
], open(out, "w"))
PY
  trino_query_file "$tmp/cold-req.json" "$out"
}

cold_run "polaris_show_cold" "SHOW TABLES FROM polaris_a.default" \
         "polaris_select_warm" "SELECT id, note FROM polaris_a.default.events ORDER BY id" \
         "$tmp/r6-a.json"
cold_run "polaris_select_cold" "SELECT id, note FROM polaris_a.default.events ORDER BY id" \
         "polaris_show_warm" "SHOW TABLES FROM polaris_a.default" \
         "$tmp/r6-b.json"

kubectl -n "$SCRATCH_NS" apply -f "$tmp/spark-alter-pod.json" >/dev/null
wait_pod_succeeded spark-alter
kubectl -n "$SCRATCH_NS" logs spark-alter > "$tmp/spark-alter.log" 2>&1

python3 - "$tmp" "$MEMBER" <<'PY'
import json, sys
out, member = sys.argv[1:3]
json.dump([
    {"label": "show_columns", "user": member, "sql": "SHOW COLUMNS FROM polaris_a.default.events"},
    {"label": "select_region", "user": member, "sql": "SELECT id, region FROM polaris_a.default.events ORDER BY id"},
], open(out + "/r6-alter-req.json", "w"))
PY
trino_query_file "$tmp/r6-alter-req.json" "$tmp/r6-after-alter.json"

cold_run "unity_show_cold" "SHOW TABLES FROM unity.default" \
         "unity_select_warm" "SELECT id, note FROM unity.default.events ORDER BY id" \
         "$tmp/r6-c.json"

python3 - "$tmp/r6-a.json" "$tmp/r6-b.json" "$tmp/r6-c.json" \
  "$tmp/spark-alter.log" "$tmp/r6-after-alter.json" "$tmp/R6.txt" <<'PY'
import ast, json, sys
a = {r["label"]: r for r in json.load(open(sys.argv[1]))}
b = {r["label"]: r for r in json.load(open(sys.argv[2]))}
c = {r["label"]: r for r in json.load(open(sys.argv[3]))}
alter_log = open(sys.argv[4], errors="replace").read()
after = {r["label"]: r for r in json.load(open(sys.argv[5]))}
out = sys.argv[6]

def check_ok(label, r, want_rows):
    if r["error"]:
        raise SystemExit("R6 %s failed: %s" % (label, json.dumps(r["error"])))
    if want_rows is not None and r["rows"] != want_rows:
        raise SystemExit("R6 %s rows %r != %r" % (label, r["rows"], want_rows))

check_ok("polaris_show_cold", a["polaris_show_cold"], [["events"]])
check_ok("polaris_select_warm", a["polaris_select_warm"],
         [[1, "polaris-alpha"], [2, "polaris-beta"], [3, "polaris-gamma"]])
check_ok("polaris_select_cold", b["polaris_select_cold"],
         [[1, "polaris-alpha"], [2, "polaris-beta"], [3, "polaris-gamma"]])
check_ok("polaris_show_warm", b["polaris_show_warm"], [["events"]])
check_ok("unity_show_cold", c["unity_show_cold"], [["events"]])
check_ok("unity_select_warm", c["unity_select_warm"],
         [[1, "alpha"], [2, "beta"], [3, "gamma"]])

def timing(r):
    return "wall=%.3fs(server=%sms)" % (r["wall_s"], r["server_elapsed_ms"])

before = after_cols = None
for line in alter_log.splitlines():
    if "SPARK_COLUMNS_BEFORE" in line:
        before = ast.literal_eval(line.split("SPARK_COLUMNS_BEFORE", 1)[1].strip())
    if "SPARK_COLUMNS_AFTER" in line:
        after_cols = ast.literal_eval(line.split("SPARK_COLUMNS_AFTER", 1)[1].strip())
if before is None or after_cols is None:
    raise SystemExit("spark-alter log missing SPARK_COLUMNS_BEFORE/AFTER: " + alter_log[-500:])
sc = after["show_columns"]
if sc["error"]:
    raise SystemExit("R6 SHOW COLUMNS after Spark ALTER failed: %r" % sc["error"])
col_names = [row[0] for row in sc["rows"] if row]
visible = "region" in col_names
sr = after["select_region"]
if not sr["error"]:
    if not (len(sr["rows"]) == 3 and all(len(row) >= 2 and row[1] is None for row in sr["rows"])):
        raise SystemExit("R6 select id,region unexpected rows %r" % sr["rows"])
select_info = ("SELECT id,region rows=[[1,null],[2,null],[3,null]] " + timing(sr)
               if not sr["error"] else
               "SELECT id,region error=%s/%s %s" % (
                   sr["error"].get("errorName"), sr["error"].get("errorType"),
                   json.dumps(sr["error"].get("message"))))
action = "re-query" if visible else "none (no reload or cache wait performed)"
line = (
    "R6: latency+schema: polaris_a cold SHOW TABLES " + timing(a["polaris_show_cold"]) +
    " then SELECT " + timing(a["polaris_select_warm"]) + "; "
    "polaris_a cold SELECT " + timing(b["polaris_select_cold"]) +
    " then SHOW TABLES " + timing(b["polaris_show_warm"]) + "; "
    "unity cold SHOW TABLES " + timing(c["unity_show_cold"]) +
    " then SELECT " + timing(c["unity_select_warm"]) + "; "
    "upstream_schema_change: Spark added column region to polaris splic.default.events "
    "(before=" + json.dumps(before) + " after=" + json.dumps(after_cols) + "); "
    "immediate Trino SHOW COLUMNS " + timing(sc) + " columns=" +
    json.dumps(col_names, separators=(",", ":")) + " " + select_info + "; "
    "visible=" + ("yes" if visible else "no") + " action=" + action + "."
)
open(out, "w").write(line + "\n")
PY
cat "$tmp/R6.txt"

# R7: scale Unity Catalog down, record exact errors and bounded return, then restore.
kubectl -n "$SCRATCH_NS" scale deployment/unitycatalog --replicas=0 >/dev/null
for _ in $(seq 1 "$ROLLOUT_TIMEOUT"); do
  if [ -z "$(kubectl -n "$SCRATCH_NS" get pods -l app=unitycatalog \
      -o jsonpath='{.items[*].metadata.name}' 2>/dev/null || true)" ]; then
    break
  fi
  sleep 1
done
if [ -n "$(kubectl -n "$SCRATCH_NS" get pods -l app=unitycatalog \
    -o jsonpath='{.items[*].metadata.name}' 2>/dev/null || true)" ]; then
  echo "$NAME: ERROR unitycatalog pod did not terminate after scaling to 0" >&2
  exit 1
fi

python3 - "$tmp" "$MEMBER" <<'PY'
import json, sys
out, member = sys.argv[1:3]
json.dump([
    {"label": "show_down", "user": member, "sql": "SHOW TABLES FROM unity.default"},
    {"label": "select_down", "user": member,
     "sql": "SELECT id, note FROM unity.default.events ORDER BY id"},
], open(out + "/r7-down-req.json", "w"))
PY
trino_query_file "$tmp/r7-down-req.json" "$tmp/r7-down.json"

kubectl -n "$SCRATCH_NS" scale deployment/unitycatalog --replicas=1 >/dev/null
wait_deploy unitycatalog

python3 - "$tmp" "$MEMBER" <<'PY'
import json, sys
out, member = sys.argv[1:3]
json.dump([
    {"label": "show_restored", "user": member, "sql": "SHOW TABLES FROM unity.default"},
    {"label": "select_restored", "user": member,
     "sql": "SELECT id, note FROM unity.default.events ORDER BY id"},
], open(out + "/r7-restored-req.json", "w"))
PY
trino_query_file "$tmp/r7-restored-req.json" "$tmp/r7-restored.json"

python3 - "$tmp/r7-down.json" "$tmp/r7-restored.json" "$tmp/R7.txt" "$QUERY_TIMEOUT" <<'PY'
import json, sys
down = {r["label"]: r for r in json.load(open(sys.argv[1]))}
restored = {r["label"]: r for r in json.load(open(sys.argv[2]))}
out = sys.argv[3]
timeout = float(sys.argv[4])
def j(x):
    return json.dumps(x, ensure_ascii=False, separators=(",", ":"))

def outcome(r):
    e = r.get("error")
    if not e:
        return "unexpected success rows=" + j(r.get("rows"))
    causes = " -> ".join(e.get("causes") or [])
    s = "%s/%s %s" % (e.get("errorName"), e.get("errorType"), j(e.get("message")))
    if causes:
        s += " cause=" + causes
    return s

def timing(r):
    return "wall=%.3fs server=%sms" % (r["wall_s"], r.get("server_elapsed_ms"))

bounded = all(
    down[label]["wall_s"] < timeout and
    (down[label].get("error") or {}).get("errorName") != "CLIENT_TIMEOUT"
    for label in ("show_down", "select_down")
)
restored_ok = (
    restored["show_restored"].get("error") is None and
    restored["show_restored"].get("rows") == [["events"]] and
    restored["select_restored"].get("error") is None and
    restored["select_restored"].get("rows") == [[1, "alpha"], [2, "beta"], [3, "gamma"]]
)
line = (
    "R7: down: unitycatalog scaled to 0; SHOW TABLES " + outcome(down["show_down"]) +
    " " + timing(down["show_down"]) + "; SELECT " + outcome(down["select_down"]) +
    " " + timing(down["select_down"]) + "; bounded=" + ("yes" if bounded else "no") +
    " (query timeout " + str(int(timeout)) +
    "s with connection-timeout=5s socket-timeout=10s max-retries=1); restored_ok=" +
    ("yes" if restored_ok else "no") + ": SHOW TABLES=" +
    j(restored["show_restored"].get("rows")) + " SELECT=" +
    j(restored["select_restored"].get("rows")) + " errors=" +
    j([restored["show_restored"].get("error"), restored["select_restored"].get("error")]) +
    "."
)
open(out, "w").write(line + "\n")
PY
cat "$tmp/R7.txt"

# R8: server facts and explicit cleanup; cleanup=yes only after the namespace is gone.
cleanup_namespace
if kubectl get namespace "$SCRATCH_NS" >/dev/null 2>&1; then
  echo "$NAME: ERROR scratch namespace $SCRATCH_NS still exists after cleanup" >&2
  exit 1
fi

python3 - "$tmp/R8.txt" "$uc_image" "$polaris_image" "$seaweedfs_image" \
  "$trino_image" "$spark_image" "$opa_image" "$tmp/polaris-token-meta.json" <<'PY'
import json, sys
out, uc, pol, seaweed, trino, spark, opa = sys.argv[1:8]
pmeta = json.load(open(sys.argv[8]))

def spec(image):
    if "@" in image:
        name, digest = image.split("@", 1)
    else:
        name, digest = image, "none"
    repo, _, tag = name.rpartition(":")
    return {"repo": repo, "tag": tag, "digest": digest}

u, p, s = spec(uc), spec(pol), spec(seaweed)
line = (
    "R8: servers: Unity Catalog OSS name=Unity Catalog OSS version=" + u["tag"] +
    " image=" + uc + " licence=Apache-2.0 credential_model=static bearer token in Secret "
    "(UC_SERVER_AUTHORIZATION=disable for this spike; bearer value not validated) "
    "authorization_model=authorization disabled, server-side Iceberg writes disabled "
    "(UC_SERVER_ICEBERG_TABLE_ENABLED=false) plus Trino iceberg.security=read_only "
    "database=embedded H2 file on PVC uc-data (needs its own metastore; no external DB for this spike); "
    "Apache Polaris name=Apache Polaris version=" + p["tag"] + " image=" + pol +
    " licence=Apache-2.0 credential_model=internal OAuth2 issuer "
    "(/api/catalog/v1/oauth/tokens, client_credentials, scope PRINCIPAL_ROLE:ALL, "
    "tokens expire in " + str(pmeta.get("expires_in")) + "s with " +
    ("a refresh token" if pmeta.get("has_refresh_token") else "no refresh token") +
    ") or static bearer from that issuer; "
    "authorization_model=principal + principal-role + catalog-role grants enforced server-side "
    "(principal spike_reader has read/list grants only; stsUnavailable=true so static S3 keys, "
    "no credential vending) database=in-memory persistence for this spike (production needs a "
    "persistent metastore database); object_store=SeaweedFS version=" + s["tag"] +
    " image=" + seaweed + " licence=Apache-2.0; throwaway clients: trino=" + trino +
    " spark=" + spark + " opa=" + opa + "; oidc_client_credentials=not tested: Polaris internal "
    "OAuth2 issuer (client_credentials, scope PRINCIPAL_ROLE:ALL) used instead and no scratch "
    "Keycloak client created; keycloak_client=not-created; cleanup=yes"
)
open(out, "w").write(line + "\n")
PY
cat "$tmp/R8.txt"
