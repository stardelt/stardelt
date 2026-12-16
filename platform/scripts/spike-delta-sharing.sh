#!/usr/bin/env bash
# Spike (#3688 for #49): can a standard Delta Sharing recipient client read one
# Iceberg table served by a hand-written Delta Sharing protocol server?
#
#   bash scripts/spike-delta-sharing.sh
#   (or: make spike-delta-sharing)
#
# #49's first slice asks for a throwaway measurement before any product code: the
# Delta Sharing REST endpoints the standard client calls, the exact metadata/query
# answer shape it accepts, whether SigV4-presigned SeaweedFS URLs are enough, and
# which limits (Iceberg v2 delete files, expired presigned URLs) matter.
#
# Everything lives in one scratch namespace (default `spike-delta-sharing`) and is
# created and removed by the EXIT, INT and TERM trap. The platform `stardelt`
# namespace and its values are never modified: only the pull Secret `ghcr-creds` is
# read and copied by name. One throwaway SeaweedFS (S3, port 8333, bucket `sharing`)
# and one runner pod (the pinned notebook image, packages installed into a scratch
# venv) run in the scratch namespace. The access key, secret key and bearer token
# are generated here, stored in Kubernetes Secrets, and never printed; all output
# and error text passes through the redactor. No presigned URL query string is
# printed.
#
# Prints one line per measurement (followed by cleanup=yes only after the scratch
# namespace is verified gone):
#   R1: client/version/licence/profile key count and exact endpoint call order
#   R2: rows read through the protocol, file format, payload JSON keys
#   R3: what the client did with the presigned SeaweedFS URL and leak check
#   R4: Iceberg v2 delete-file table: the server refuses the share with a reason
#       (the stock client then sees that refusal) or lists it
#   R5: expired presigned URL answer
#   R6: versions and cleanup=yes
#
# Exit 0 when every measurement ran (a refusal is a finding); non-zero on an
# unreachable cluster or setup error, leaving nothing behind.
#
# Environment:
#   NS               platform namespace read for ghcr-creds, default stardelt
#   SCRATCH_NS       scratch namespace, default spike-delta-sharing
#   ROLLOUT_TIMEOUT  rollout/readiness seconds, default 300
#   POD_TIMEOUT      runner pod seconds, default 900
#   CLEANUP_TIMEOUT  namespace deletion seconds, default 180
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
umask 077

NAME=spike-delta-sharing
NS="${NS:-${NAMESPACE:-stardelt}}"
SCRATCH_NS="${SCRATCH_NS:-spike-delta-sharing}"
ROLLOUT_TIMEOUT="${ROLLOUT_TIMEOUT:-300}"
POD_TIMEOUT="${POD_TIMEOUT:-900}"
CLEANUP_TIMEOUT="${CLEANUP_TIMEOUT:-180}"

SEAWEEDFS_IMAGE="chrislusf/seaweedfs:4.55@sha256:7ca46aeae2f223b37e5d91593c17ab37738eec6df6ab69b48a0487f7643342b9"

for tool in kubectl python3 git; do
  command -v "$tool" >/dev/null 2>&1 || { echo "$NAME: ERROR missing tool: $tool" >&2; exit 1; }
done

# Read image pins from origin/main's tracked files, never from a stale branch.
git rev-parse --git-dir >/dev/null 2>&1 || { echo "$NAME: ERROR not inside a git checkout" >&2; exit 1; }
git fetch -q origin || { echo "$NAME: ERROR cannot reach origin" >&2; exit 1; }
behind="$(git rev-list --count HEAD..origin/main)"
[ "$behind" = 0 ] || { echo "$NAME: ERROR checkout is $behind commit(s) behind origin/main — pull first" >&2; exit 1; }
drift="$(git diff --name-only origin/main -- helm-values/trino.yaml chart/files/spark-runtimes.json helm-values/jupyterhub.yaml)"
[ -z "$drift" ] || { echo "$NAME: ERROR pin files differ from origin/main (${drift//$'\n'/, }) — run from main" >&2; exit 1; }

case "$SCRATCH_NS" in
  ""|default|kube-system|kube-public|kube-node-lease|"$NS")
    echo "$NAME: ERROR refusing SCRATCH_NS=$SCRATCH_NS (must be a separate scratch namespace)" >&2
    exit 1
    ;;
esac

trino_image="$(python3 - <<'PY'
import re, sys
t = open("helm-values/trino.yaml").read()
m = re.search(r'(?m)^image:\s*\n(?:^[ \t]+.*\n)*?^[ \t]+tag:\s*"?([^"\n]+)"?', t)
if not m:
    sys.exit("cannot read image.tag from helm-values/trino.yaml")
pin = m.group(1).strip()
if "@sha256:" not in pin:
    sys.exit("Trino image pin in helm-values/trino.yaml is not a digest: " + pin)
print("trinodb/trino:" + pin)
PY
)"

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

jupyter_image="$(python3 - <<'PY'
import re, sys
t = open("helm-values/jupyterhub.yaml").read()
m = re.search(
    r'(?m)^\s*name:\s*ghcr\.io/stardelt/jupyter-singleuser\s*\n'
    r'(?:^[ \t]+.*\n)*?^[ \t]+tag:\s*"?([^"\n]+)"?', t)
if not m:
    sys.exit("cannot read the jupyter-singleuser image.tag from helm-values/jupyterhub.yaml")
pin = m.group(1).strip()
if "@sha256:" not in pin:
    sys.exit("notebook image pin in helm-values/jupyterhub.yaml is not a digest: " + pin)
print("ghcr.io/stardelt/jupyter-singleuser:" + pin)
PY
)"

scratch_root="${TMPDIR:-$HOME/.cache/opencode-scratch}"
mkdir -p "$scratch_root"
tmp="$(mktemp -d "$scratch_root/spike-delta-sharing.XXXXXX")"

cat > "$tmp/redact.py" <<'PY'
import base64, json, os, re, sys

SECRET_FILES = ("s3-access-key", "s3-secret-key", "bearer-token", "ghcr-token")
# secret files hold one value per line; ghcr-token can collect every registry credential.
KEY_RE = re.compile(r"(?i)(password|secret|token|access[_-]?key|bearer)\s*[=:]\s*\S+")
JSON_TOKEN_RE = re.compile(
    r'(?i)(["\']?(?:[a-z0-9_-]+[._-])?token["\']?\s*[:=]\s*["\']?)[^\s"\',}]+')
PRESIGNED_RE = re.compile(
    r'(?i)(X-Amz-(?:Credential|Signature|Security-Token)=)[^&\s]+')

def secret_words(tmp):
    words = []
    for name in SECRET_FILES:
        p = os.path.join(tmp, name)
        try:
            for line in open(p).read().splitlines():
                value = line.strip()
                if len(value) >= 4:
                    words.append(value)
                    encoded = base64.b64encode(value.encode()).decode()
                    if len(encoded) >= 4:
                        words.append(encoded)
        except OSError:
            pass
    return sorted(set(words), key=len, reverse=True)

def redact_text(text, words):
    text = str(text)
    for w in words:
        text = text.replace(w, "[redacted]")
    text = KEY_RE.sub(r"\1=[redacted]", text)
    text = JSON_TOKEN_RE.sub(r"\1[redacted]", text)
    return PRESIGNED_RE.sub(r"\1[redacted]", text)

def main():
    if len(sys.argv) < 3:
        raise SystemExit("usage: redact.py stream <tmp> | file <path> <max-lines> <tmp>")
    mode = sys.argv[1]
    if mode == "stream":
        tmp = sys.argv[2]
        sys.stdout.write(redact_text(sys.stdin.read(), secret_words(tmp)))
        return
    path, max_lines, tmp = sys.argv[2], int(sys.argv[3]), sys.argv[4]
    try:
        text = open(path, errors="replace").read()
    except OSError as e:
        print("cannot read log: %s" % e)
        return
    text = redact_text(text, secret_words(tmp))
    lines = text.splitlines()
    if len(lines) > max_lines:
        lines = ["... (%d earlier lines omitted)" % (len(lines) - max_lines)] + lines[-max_lines:]
    print("\n".join(lines))

if __name__ == "__main__":
    main()
PY

redact_stream() {
  if [ -n "${tmp:-}" ] && [ -f "$tmp/redact.py" ]; then
    python3 "$tmp/redact.py" stream "$tmp"
  else
    cat
  fi
}
redact_file() { # <path> [max-lines]
  python3 "$tmp/redact.py" file "$1" "${2:-120}" "$tmp" >&2
}
log() { printf '%s: %s\n' "$NAME" "$*" | redact_stream >&2; }
die() { printf '%s: ERROR %s\n' "$NAME" "$*" | redact_stream >&2; exit 1; }

SCRATCH_CREATED=no
SCRATCH_UID=""
CLEANUP_DONE=no
CLEANUP_REPORTED=no

# shellcheck disable=SC2329  # called by the trap below
run_cleanup() {
  local rc=0 labels="" can_delete=no current_uid=""
  if [ "$SCRATCH_CREATED" != yes ]; then
    return 0
  fi
  set +e
  if ! kubectl get namespace "$SCRATCH_NS" >/dev/null 2>&1; then
    log "cleanup namespace=$SCRATCH_NS ok"
  else
    if ! labels="$(kubectl get namespace -l "stardelt.io/spike=delta-sharing" \
      -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>"$tmp/kubectl.err")"; then
      log "cleanup cannot read labelled namespaces: $(cat "$tmp/kubectl.err")"
      rc=1
    else
      if printf '%s\n' "$labels" | grep -Fxq "$SCRATCH_NS"; then
        can_delete=yes
      else
        current_uid="$(kubectl get namespace "$SCRATCH_NS" \
          -o jsonpath='{.metadata.uid}' 2>/dev/null || true)"
        if [ -n "$SCRATCH_UID" ] && [ "$current_uid" = "$SCRATCH_UID" ]; then
          can_delete=yes
        else
          log "cleanup refusing to delete namespace $SCRATCH_NS: missing label stardelt.io/spike=delta-sharing and UID mismatch"
          rc=1
        fi
      fi
      if [ "$can_delete" = yes ]; then
        kubectl delete namespace "$SCRATCH_NS" --wait=false >/dev/null 2>&1
        local waited=0
        while [ "$waited" -lt "$CLEANUP_TIMEOUT" ]; do
          if ! kubectl get namespace "$SCRATCH_NS" >/dev/null 2>&1; then
            break
          fi
          sleep 1
          waited=$((waited + 1))
        done
        if kubectl get namespace "$SCRATCH_NS" >/dev/null 2>&1; then
          log "cleanup namespace $SCRATCH_NS still exists after ${CLEANUP_TIMEOUT}s"
          rc=1
        else
          log "cleanup namespace=$SCRATCH_NS ok"
        fi
      fi
    fi
  fi
  set -e
  return "$rc"
}

# shellcheck disable=SC2329  # called by the trap below
on_exit() {
  local rc=$? crc=0
  trap - EXIT
  trap '' INT TERM
  if [ "$CLEANUP_DONE" != yes ]; then
    if run_cleanup; then
      crc=0
    else
      crc=$?
      log "retrying cleanup after a partial failure"
      sleep 2
      if run_cleanup; then
        crc=0
      else
        crc=$?
      fi
    fi
  fi
  if [ "$SCRATCH_CREATED" = yes ] && [ "$CLEANUP_DONE" = yes ] \
     && [ "$CLEANUP_REPORTED" != yes ] && ! kubectl get namespace "$SCRATCH_NS" >/dev/null 2>&1; then
    echo "cleanup=yes"
    CLEANUP_REPORTED=yes
  elif [ "$SCRATCH_CREATED" = yes ] && [ "$crc" = 0 ] \
     && [ "$CLEANUP_DONE" != yes ] && ! kubectl get namespace "$SCRATCH_NS" >/dev/null 2>&1; then
    echo "cleanup=yes"
    CLEANUP_REPORTED=yes
    CLEANUP_DONE=yes
  fi
  rm -rf "$tmp"
  if [ "$rc" = 0 ] && [ "$crc" != 0 ]; then rc=1; fi
  exit "$rc"
}
trap on_exit EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# ---------------------------------------------------------------------------
# 0. Reach the cluster and check the existing scratch namespace before creating
#    anything. An unreachable cluster exits non-zero with kubectl's exact error.
# ---------------------------------------------------------------------------
if ! cluster_err="$(kubectl --request-timeout=15s get namespace "$NS" 2>&1 >/dev/null)"; then
  die "cannot reach cluster or read namespace $NS: $cluster_err"
fi

if kubectl --request-timeout=15s get namespace "$SCRATCH_NS" >/dev/null 2>&1; then
  owner="$(kubectl --request-timeout=15s get namespace "$SCRATCH_NS" \
    -o jsonpath='{.metadata.labels.stardelt\.io/spike}' 2>/dev/null || true)"
  if [ "$owner" != "delta-sharing" ]; then
    die "namespace $SCRATCH_NS already exists and is not this spike's (label stardelt.io/spike=delta-sharing); refusing to delete it"
  fi
  log "removing leftover spike namespace $SCRATCH_NS"
  kubectl delete namespace "$SCRATCH_NS" --wait=false >/dev/null 2>"$tmp/kubectl.err" \
    || die "removing leftover namespace $SCRATCH_NS: $(cat "$tmp/kubectl.err")"
  for _ in $(seq 1 "$CLEANUP_TIMEOUT"); do
    kubectl get namespace "$SCRATCH_NS" >/dev/null 2>&1 || break
    sleep 1
  done
  if kubectl get namespace "$SCRATCH_NS" >/dev/null 2>&1; then
    die "leftover scratch namespace $SCRATCH_NS did not go away"
  fi
fi

log "pins trino=$trino_image spark=$spark_image jupyter=$jupyter_image seaweedfs=$SEAWEEDFS_IMAGE"

# ---------------------------------------------------------------------------
# 1. Scratch namespace, generated secrets (never printed), and the pull Secret.
# ---------------------------------------------------------------------------
kubectl create namespace "$SCRATCH_NS" >/dev/null 2>"$tmp/kubectl.err" \
  || die "creating namespace $SCRATCH_NS: $(cat "$tmp/kubectl.err")"
SCRATCH_CREATED=yes
SCRATCH_UID="$(kubectl get namespace "$SCRATCH_NS" \
  -o jsonpath='{.metadata.uid}' 2>"$tmp/kubectl.err" || true)"
kubectl label namespace "$SCRATCH_NS" stardelt.io/spike=delta-sharing --overwrite \
  >/dev/null 2>"$tmp/kubectl.err" \
  || die "labelling namespace $SCRATCH_NS: $(cat "$tmp/kubectl.err")"

python3 - "$tmp" "$SCRATCH_NS" <<'PY'
import json, os, secrets, sys
out, ns = sys.argv[1], sys.argv[2]
values = {
    "access_key": secrets.token_hex(10),
    "secret_key": secrets.token_hex(20),
    "bearer_token": secrets.token_urlsafe(32),
}
for name, key in (("s3-access-key", "access_key"),
                  ("s3-secret-key", "secret_key"),
                  ("bearer-token", "bearer_token")):
    with open(os.path.join(out, name), "w") as f:
        f.write(values[key])

s3_config = {
    "identities": [{
        "name": "spike",
        "credentials": [{
            "accessKey": values["access_key"],
            "secretKey": values["secret_key"],
        }],
        "actions": ["Admin", "Read", "Write", "List", "Tagging"],
    }]
}
with open(os.path.join(out, "secret-seaweedfs-s3-config.json"), "w") as f:
    json.dump({"apiVersion": "v1", "kind": "Secret",
               "metadata": {"name": "seaweedfs-s3-config", "namespace": ns},
               "type": "Opaque",
               "stringData": {"s3.json": json.dumps(s3_config)}}, f)
with open(os.path.join(out, "secret-spike-delta-sharing.json"), "w") as f:
    json.dump({"apiVersion": "v1", "kind": "Secret",
               "metadata": {"name": "spike-delta-sharing-secrets", "namespace": ns},
               "type": "Opaque",
               "stringData": {"S3_ACCESS_KEY": values["access_key"],
                              "S3_SECRET_KEY": values["secret_key"],
                              "BEARER_TOKEN": values["bearer_token"]}}, f)
PY

for secret_file in secret-seaweedfs-s3-config.json secret-spike-delta-sharing.json; do
  kubectl -n "$SCRATCH_NS" apply -f "$tmp/$secret_file" >/dev/null 2>"$tmp/kubectl.err" \
    || die "applying $secret_file: $(cat "$tmp/kubectl.err")"
done

if ! kubectl -n "$NS" get secret ghcr-creds -o json > "$tmp/ghcr-src.json" 2>"$tmp/ghcr.err"; then
  die "cannot read secret/ghcr-creds in namespace $NS: $(cat "$tmp/ghcr.err")"
fi
python3 - "$tmp/ghcr-src.json" "$SCRATCH_NS" "$tmp/ghcr-dst.json" "$tmp/ghcr-token" <<'PY'
import base64, json, sys
src, ns, out, token_path = sys.argv[1:5]
o = json.load(open(src))
new = {"apiVersion": "v1", "kind": "Secret",
       "metadata": {"name": "ghcr-creds", "namespace": ns},
       "type": o.get("type", "Opaque")}
if "data" in o:
    new["data"] = o["data"]
if "stringData" in o:
    new["stringData"] = o["stringData"]
raw = None
if "data" in o and ".dockerconfigjson" in (o["data"] or {}):
    raw = base64.b64decode(o["data"][".dockerconfigjson"]).decode("utf-8", "replace")
elif "stringData" in o and ".dockerconfigjson" in (o["stringData"] or {}):
    raw = o["stringData"][".dockerconfigjson"]
tokens = []
if raw:
    try:
        cfg = json.loads(raw)
        for entry in (cfg.get("auths") or {}).values():
            if isinstance(entry, dict) and entry.get("password"):
                tokens.append(str(entry["password"]))
            elif isinstance(entry, dict) and entry.get("auth"):
                tokens.append(base64.b64decode(entry["auth"]).decode(
                    "utf-8", "replace").split(":", 1)[-1])
    except Exception:
        pass
with open(token_path, "w") as handle:
    handle.write("\n".join(t for t in tokens if t) + "\n")
json.dump(new, open(out, "w"))
PY
kubectl -n "$SCRATCH_NS" apply -f "$tmp/ghcr-dst.json" >/dev/null 2>"$tmp/kubectl.err" \
  || die "applying ghcr-creds: $(cat "$tmp/kubectl.err")"

# ---------------------------------------------------------------------------
# 2. Throwaway SeaweedFS S3 (path-style, port 8333, bucket `sharing`).
# ---------------------------------------------------------------------------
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
          image: $SEAWEEDFS_IMAGE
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
kubectl -n "$SCRATCH_NS" apply -f "$tmp/seaweedfs.yaml" >/dev/null 2>"$tmp/kubectl.err" \
  || die "applying SeaweedFS: $(cat "$tmp/kubectl.err")"
kubectl -n "$SCRATCH_NS" rollout status deployment/seaweedfs \
  --timeout="${ROLLOUT_TIMEOUT}s" >/dev/null 2>"$tmp/kubectl.err" \
  || die "SeaweedFS rollout failed: $(cat "$tmp/kubectl.err")"
if ! kubectl -n "$SCRATCH_NS" exec deploy/seaweedfs -- sh -c \
  'echo "s3.bucket.create -name sharing" | /usr/bin/weed shell -master=localhost:9333 -filer=localhost:8888' \
  >"$tmp/bucket.log" 2>&1; then
  die "could not create SeaweedFS bucket sharing: $(cat "$tmp/bucket.log")"
fi

# ---------------------------------------------------------------------------
# 3. The runner pod: pinned notebook image, scratch venv, and the protocol probe.
# ---------------------------------------------------------------------------
cat > "$tmp/run.py" <<'PY'
import base64
import hmac
import http.client
import importlib.metadata as md
import io
import json
import os
import re
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

WORKDIR = os.environ.get("SPIKE_TMPDIR", "/tmp")
S3_ENDPOINT = os.environ["S3_ENDPOINT"].rstrip("/")
S3_BUCKET = os.environ.get("S3_BUCKET", "sharing")
S3_ACCESS = os.environ["S3_ACCESS_KEY"]
S3_SECRET = os.environ["S3_SECRET_KEY"]
BEARER = os.environ["BEARER_TOKEN"]

_SECRET_VALUES = sorted(
    [v for v in (BEARER, S3_ACCESS, S3_SECRET) if v], key=len, reverse=True)
_PRESIGNED_RE = re.compile(
    r'(?i)(X-Amz-(?:Credential|Signature|Security-Token)=)[^&\s]+')
_BEARER_RE = re.compile(r'(?i)(Bearer\s+)\S+')


def redact(text):
    text = str(text)
    for value in _SECRET_VALUES:
        text = text.replace(value, "[redacted]")
    text = _PRESIGNED_RE.sub(r"\1[redacted]", text)
    return _BEARER_RE.sub(r"\1[redacted]", text)


def out(line):
    print(redact(line), flush=True)


EMITTED_LINES = []


def err(line):
    EMITTED_LINES.append(str(line))
    print(redact(line), file=sys.stderr, flush=True)


def one_line(text, limit=160):
    text = " ".join(str(text).split())
    return redact(text)[:limit]


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


import boto3
from botocore.config import Config as BotoConfig
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog
from pyiceberg.manifest import (
    DataFile, DataFileContent, FileFormat, ManifestContent, ManifestEntry,
    ManifestEntryStatus, ManifestWriterV2)
from pyiceberg.schema import Schema
from pyiceberg.table import Operation
from pyiceberg.table.update.snapshot import _FastAppendFiles
from pyiceberg.typedef import Record
from pyiceberg.types import LongType, NestedField, StringType

PROXY_REQUESTS = []
DELTA_REQUESTS = []
PROXY_HEADERS = []
DELTA_HEADERS = []
PAYLOAD_KEYS = set()
TARGET = urllib.parse.urlsplit(S3_ENDPOINT)


def make_s3_client(endpoint):
    return boto3.client(
        "s3", endpoint_url=endpoint,
        aws_access_key_id=S3_ACCESS, aws_secret_access_key=S3_SECRET,
        region_name="us-east-1",
        config=BotoConfig(signature_version="s3v4",
                          s3={"addressing_style": "path"}))


class ProxyHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def _handle(self):
        parsed = urllib.parse.urlsplit(self.path)
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else None
        hdrs = {}
        for k, v in self.headers.items():
            if k.lower() in ("host", "connection", "content-length",
                             "transfer-encoding"):
                continue
            hdrs[k] = v
        hdrs["Host"] = self.headers.get("Host", "127.0.0.1:%d" % proxy_port)
        PROXY_HEADERS.append(
            "; ".join("%s: %s" % (k, v) for k, v in self.headers.items()))
        status = 502
        try:
            conn = http.client.HTTPConnection(
                TARGET.hostname, TARGET.port or 8333, timeout=30)
            conn.request(self.command, self.path, body=body, headers=hdrs)
            resp = conn.getresponse()
            data = resp.read()
            status = resp.status
            self.send_response(resp.status)
            for k, v in resp.getheaders():
                if k.lower() in ("transfer-encoding", "connection",
                                 "content-length"):
                    continue
                self.send_header(k, v)
            upstream_length = resp.getheader("Content-Length")
            if self.command == "HEAD" and upstream_length is not None:
                self.send_header("Content-Length", upstream_length)
            else:
                self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(data)
            conn.close()
        except Exception as exc:
            err("PROXY_ERROR %s" % type(exc).__name__)
            try:
                self.send_response(502)
                self.send_header("Content-Length", "0")
                self.end_headers()
            except Exception:
                pass
        finally:
            has_range = self.headers.get("Range") or ""
            PROXY_REQUESTS.append({
                "method": self.command, "path": parsed.path,
                "status": status, "range": has_range})
            err("PROXY_REQ %s %s status=%s range=%s" % (
                self.command, parsed.path, status,
                "yes" if has_range else "no"))

    do_GET = _handle
    do_HEAD = _handle
    do_POST = _handle
    do_PUT = _handle
    do_DELETE = _handle


class DeleteManifestWriter(ManifestWriterV2):
    def content(self):
        return ManifestContent.DELETES

    @property
    def _meta(self):
        meta = super()._meta
        meta["content"] = "deletes"
        return meta


class DeleteAppendProducer(_FastAppendFiles):
    def set_delete_file(self, data_file):
        self._delete_file = data_file
        return self

    def _manifests(self):
        existing = self._existing_manifests()
        spec = self._transaction.table_metadata.spec()
        output = self.new_manifest_output()
        with DeleteManifestWriter(
                spec=spec, schema=self.schema(), output_file=output,
                snapshot_id=self.snapshot_id,
                avro_compression=self._compression) as writer:
            writer.add(ManifestEntry.from_args(
                status=ManifestEntryStatus.ADDED,
                snapshot_id=self.snapshot_id, sequence_number=None,
                file_sequence_number=None, data_file=self._delete_file))
        return [writer.to_manifest_file()] + existing


proxy_port = free_port()
proxy_server = ThreadingHTTPServer(("127.0.0.1", proxy_port), ProxyHandler)
threading.Thread(target=proxy_server.serve_forever, daemon=True).start()

proxy_s3 = make_s3_client("http://127.0.0.1:%d" % proxy_port)
direct_s3 = make_s3_client(S3_ENDPOINT)

catalog = load_catalog("spike", **{
    "type": "sql",
    "uri": "sqlite:///" + os.path.join(WORKDIR, "spike-delta-sharing.db"),
    "warehouse": "s3://%s/warehouse" % S3_BUCKET,
    "s3.endpoint": S3_ENDPOINT,
    "s3.region": "us-east-1",
    "s3.force-virtual-addressing": "false",
    "s3.access-key-id": S3_ACCESS,
    "s3.secret-access-key": S3_SECRET,
    "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
})

if ("spike",) not in catalog.list_namespaces():
    catalog.create_namespace("spike")

iceberg_schema = Schema(
    NestedField(1, "id", LongType(), required=False),
    NestedField(2, "note", StringType(), required=False),
)
arrow_schema = pa.schema([
    pa.field("id", pa.int64(), nullable=True),
    pa.field("note", pa.string(), nullable=True),
])
rows_table = pa.Table.from_pylist(
    [{"id": 1, "note": "alpha"}, {"id": 2, "note": "beta"}],
    schema=arrow_schema)

events = catalog.create_table(
    "spike.events", schema=iceberg_schema,
    properties={"format-version": "2"})
events.append(rows_table)
events = catalog.load_table("spike.events")

mor = catalog.create_table(
    "spike.events_mor", schema=iceberg_schema,
    properties={"format-version": "2"})
mor.append(rows_table)
mor = catalog.load_table("spike.events_mor")
data_task = next(iter(mor.scan().plan_files()))
data_file = data_task.file
delete_buffer = io.BytesIO()
pq.write_table(pa.Table.from_pylist(
    [{"file_path": data_file.file_path, "pos": 0}],
    schema=pa.schema([("file_path", pa.string()), ("pos", pa.int64())])),
    delete_buffer)
delete_key = "warehouse/spike/events_mor/data/%s-delete.parquet" % uuid.uuid4()
direct_s3.put_object(Bucket=S3_BUCKET, Key=delete_key,
                     Body=delete_buffer.getvalue())
delete_path = "s3://%s/%s" % (S3_BUCKET, delete_key)
delete_data_file = DataFile.from_args(
    _table_format_version=2,
    content=DataFileContent.POSITION_DELETES,
    file_path=delete_path,
    file_format=FileFormat.PARQUET,
    partition=Record(),
    record_count=1,
    file_size_in_bytes=len(delete_buffer.getvalue()),
    column_sizes={}, value_counts={}, null_value_counts={},
    nan_value_counts={}, lower_bounds={}, upper_bounds={},
    key_metadata=None, split_offsets=None, equality_ids=None,
    sort_order_id=None)
delete_data_file.spec_id = 0
with mor.transaction() as tx:
    producer = DeleteAppendProducer(
        operation=Operation.APPEND, transaction=tx, io=mor.io, branch="main")
    producer.set_delete_file(delete_data_file)
    producer.commit()
mor = catalog.load_table("spike.events_mor")
if int(mor.inspect.delete_files().num_rows) < 1:
    raise RuntimeError("Iceberg v2 delete file was not committed")

DELTA_SCHEMA_STRING = json.dumps({
    "type": "struct",
    "fields": [
        {"name": "id", "type": "long", "nullable": True, "metadata": {}},
        {"name": "note", "type": "string", "nullable": True, "metadata": {}},
    ],
}, separators=(",", ":"))


def note_keys(obj):
    if isinstance(obj, dict):
        for key, value in obj.items():
            PAYLOAD_KEYS.add(key)
            if key == "stats" and isinstance(value, str):
                try:
                    note_keys(json.loads(value))
                except ValueError:
                    pass
            else:
                note_keys(value)
    elif isinstance(obj, list):
        for item in obj:
            note_keys(item)


def table_version(table):
    snapshot = table.current_snapshot()
    if snapshot is None:
        return 0
    return len(table.metadata.snapshots)


def delete_file_count(table):
    try:
        return int(table.inspect.delete_files().num_rows)
    except Exception:
        try:
            return sum(len(task.delete_files) for task in table.scan().plan_files())
        except Exception:
            return 0


def credentials_of_file(path):
    parsed = urllib.parse.urlsplit(path)
    if parsed.scheme == "s3":
        return parsed.netloc, parsed.path.lstrip("/")
    raise ValueError("unexpected data file scheme: %s" % parsed.scheme)


def data_actions(table):
    actions = []
    for task in table.scan().plan_files():
        datafile = task.file
        if datafile.content != DataFileContent.DATA:
            continue
        bucket, key = credentials_of_file(datafile.file_path)
        url = proxy_s3.generate_presigned_url(
            "get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=900)
        partition_values = {}
        try:
            if datafile.partition:
                for k, v in dict(datafile.partition).items():
                    partition_values[str(k)] = None if v is None else str(v)
        except Exception:
            pass
        stats = json.dumps({
            "numRecords": int(datafile.record_count),
            "minValues": {}, "maxValues": {}, "nullCount": {},
        }, separators=(",", ":"))
        actions.append({
            "url": url,
            "id": datafile.file_path,
            "partitionValues": partition_values,
            "size": int(datafile.file_size_in_bytes),
            "stats": stats,
        })
    return actions


def metadata_object(table, actions, version):
    identifier = table.name()
    if isinstance(identifier, str):
        table_name = identifier.split(".")[-1]
    else:
        table_name = str(identifier[-1])
    return {
        "id": str(table.metadata.table_uuid),
        "name": table_name,
        "description": "",
        "format": {"provider": "parquet", "options": {}},
        "schemaString": DELTA_SCHEMA_STRING,
        "partitionColumns": [],
        "configuration": {},
        "version": version,
        "size": sum(a["size"] for a in actions),
        "numFiles": len(actions),
    }


def ndjson_payload(protocol_obj, meta_obj, actions):
    lines = [
        json.dumps({"protocol": protocol_obj}, separators=(",", ":")),
        json.dumps({"metaData": meta_obj}, separators=(",", ":")),
    ]
    for action in actions:
        lines.append(json.dumps({"file": action}, separators=(",", ":")))
    return ("\n".join(lines) + "\n").encode()


class DeltaHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def _send(self, status, body, content_type="application/json", headers=None):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _json_error(self, status, code, message):
        self._send(status, json.dumps({"errorCode": code, "message": message}).encode())

    def do_GET(self):
        self._handle("GET")

    def do_POST(self):
        self._handle("POST")

    def _handle(self, method):
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path
        DELTA_REQUESTS.append((method, path))
        DELTA_HEADERS.append(
            "; ".join("%s: %s" % (k, v) for k, v in self.headers.items()))
        err("SERVER_REQ %s %s" % (method, path))
        auth = self.headers.get("Authorization", "")
        expected = "Bearer " + BEARER
        if not hmac.compare_digest(auth, expected):
            self._json_error(401, "UNAUTHORIZED", "missing or invalid bearer token")
            return
        prefix = "/delta-sharing"
        if not path.startswith(prefix):
            self._json_error(404, "NOT_FOUND", "unknown endpoint")
            return
        rest = path[len(prefix):]
        if method == "GET" and rest == "/shares":
            self._send(200, json.dumps({"items": [{"name": "spike"}]}).encode())
            return
        match = re.fullmatch(r"/shares/([^/]+)/schemas", rest)
        if method == "GET" and match and match.group(1) == "spike":
            self._send(200, json.dumps(
                {"items": [{"name": "spike", "share": "spike"}]}).encode())
            return
        match = re.fullmatch(r"/shares/([^/]+)/schemas/([^/]+)/tables", rest)
        if method == "GET" and match and match.group(1) == "spike" \
                and match.group(2) == "spike":
            self._send(200, json.dumps({"items": [
                {"name": "events", "share": "spike", "schema": "spike"},
                {"name": "events_mor", "share": "spike", "schema": "spike"},
            ]}).encode())
            return
        match = re.fullmatch(
            r"/shares/spike/schemas/spike/tables/([^/]+)/(metadata|version|query)",
            rest)
        if not match:
            self._json_error(404, "NOT_FOUND", "unknown endpoint")
            return
        table_name, op = match.group(1), match.group(2)
        if table_name not in ("events", "events_mor"):
            self._json_error(404, "TABLE_NOT_FOUND", "no such table")
            return
        try:
            table = catalog.load_table("spike.%s" % table_name)
        except Exception:
            self._json_error(404, "TABLE_NOT_FOUND", "cannot load table")
            return
        deletes = delete_file_count(table)
        # Policy decision measured by R4: a table carrying Iceberg v2 delete files
        # is not shared; the recipient client sees this refusal, not a silent
        # misread of the live rows.
        if op in ("metadata", "query") and deletes > 0:
            self._json_error(
                409, "DELETE_FILES_UNSUPPORTED",
                "table %s has Iceberg v2 delete files (%d); refusing to share"
                % (table_name, deletes))
            return
        version = table_version(table)
        headers = {"delta-table-version": str(version)}
        protocol_obj = {"minReaderVersion": 1}
        actions = data_actions(table)
        meta = metadata_object(table, actions, version)
        if method == "GET" and op == "version":
            self._send(200, b"", headers=headers)
            return
        if method == "GET" and op == "metadata":
            note_keys({"protocol": protocol_obj})
            note_keys({"metaData": meta})
            self._send(200, ndjson_payload(protocol_obj, meta, []),
                       "application/x-ndjson", headers)
            return
        if method == "POST" and op == "query":
            length = int(self.headers.get("Content-Length") or 0)
            if length:
                self.rfile.read(length)
            note_keys({"protocol": protocol_obj})
            note_keys({"metaData": meta})
            for action in actions:
                note_keys({"file": action})
            self._send(200, ndjson_payload(protocol_obj, meta, actions),
                       "application/x-ndjson", headers)
            return
        self._json_error(405, "METHOD_NOT_ALLOWED", "unsupported method")


server_port = free_port()
delta_server = ThreadingHTTPServer(("127.0.0.1", server_port), DeltaHandler)
threading.Thread(target=delta_server.serve_forever, daemon=True).start()

profile = {
    "shareCredentialsVersion": 1,
    "endpoint": "http://127.0.0.1:%d/delta-sharing" % server_port,
    "bearerToken": BEARER,
    "expirationTime": (
        datetime.now(timezone.utc) + timedelta(hours=1)
    ).strftime("%Y-%m-%dT%H:%M:%SZ"),
}
profile_path = os.path.join(WORKDIR, "spike-profile.share")
fd = os.open(profile_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
with os.fdopen(fd, "w") as handle:
    json.dump(profile, handle)

import delta_sharing

mark = len(DELTA_REQUESTS)
PROXY_REQUESTS.clear()
df = delta_sharing.load_as_pandas(profile_path + "#spike.spike.events")
calls = list(DELTA_REQUESTS[mark:])
time.sleep(0.2)
proxy_records = list(PROXY_REQUESTS)

read_rows = sorted(
    (int(row["id"]), str(row["note"]))
    for _, row in df.iterrows())
rows_text = "[" + ",".join(
    "(%d,'%s')" % (i, note.replace("'", "\\'")) for i, note in read_rows) + "]"

def version_of(package):
    try:
        return md.version(package)
    except Exception:
        return "unknown"


try:
    licence_metadata = md.metadata("delta-sharing")
except Exception:
    licence_metadata = {}
licence = (licence_metadata.get("License")
           or licence_metadata.get("License-Expression") or "").strip()
if not licence:
    classifiers = (licence_metadata.get_all("Classifier")
                   if hasattr(licence_metadata, "get_all") else []) or []
    for classifier in classifiers:
        if "Apache" in classifier:
            licence = "Apache-2.0"
            break
        if "MIT" in classifier:
            licence = "MIT"
            break
licence = licence or "unknown"

r1 = ("R1: client=delta-sharing version=%s licence=%s profile_keys=%d calls=[%s]"
      % (version_of("delta-sharing"), licence, len(profile),
         ", ".join("%s %s" % (m, p) for m, p in calls)))

events_actions = data_actions(events)
presigned_yes = "yes" if events_actions and all(
    "X-Amz-Signature=" in action["url"] for action in events_actions) else "no"
r2 = ("R2: read_rows=%d rows=%s format=parquet presigned=%s payload_keys=%s"
      % (len(read_rows), rows_text, presigned_yes,
         ",".join(sorted(PAYLOAD_KEYS))))

try:
    delta_sharing.load_as_pandas(profile_path + "#spike.spike.events_mor")
    r4 = "R4: delete_files=listed reason=client read the merge-on-read table"
except Exception as exc:
    response = getattr(exc, "response", None)
    status = getattr(response, "status_code", None) or getattr(exc, "code", None)
    body = getattr(response, "text", None)
    if body is None and isinstance(exc, urllib.error.HTTPError):
        try:
            body = exc.read().decode("utf-8", "replace")
        except Exception:
            body = None
    reason = ""
    if body:
        try:
            error_obj = json.loads(body)
            reason = "%s: %s" % (
                error_obj.get("errorCode", "ERROR"),
                error_obj.get("message", ""))
        except (ValueError, TypeError):
            reason = one_line(body, 120)
    if not reason:
        reason = one_line(str(exc), 120)
    if status is not None and 400 <= int(status) < 500:
        r4 = "R4: delete_files=refused reason=HTTP %d %s" % (
            int(status), one_line(reason, 120))
    else:
        raise RuntimeError(
            "unexpected R4 failure (%s): %s" % (status, reason))

first_data = next(iter(events.scan().plan_files())).file
bucket, key = credentials_of_file(first_data.file_path)
expired_url = direct_s3.generate_presigned_url(
    "get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=1)
time.sleep(2.2)
try:
    with urllib.request.urlopen(expired_url, timeout=15) as resp:
        expired_answer = str(resp.status)
except urllib.error.HTTPError as exc:
    expired_answer = str(exc.code)
except Exception as exc:
    expired_answer = type(exc).__name__
r5 = "R5: expiry=1 expired_answer=%s" % expired_answer

r6prep = ("R6PREP: iceberg=%s pyarrow=%s pandas=%s delta_sharing=%s"
          % (version_of("pyiceberg"), version_of("pyarrow"),
             version_of("pandas"), version_of("delta-sharing")))

successful_gets = [
    rec for rec in proxy_records
    if rec["method"] == "GET" and rec["status"] in (200, 206)]
primary = (successful_gets[-1] if successful_gets else
           (proxy_records[-1] if proxy_records else None))
presigned_action = (
    "%s,%s" % (primary["method"], primary["status"])
    if primary else "none,0")
range_used = "yes" if any(rec["range"] for rec in proxy_records) else "no"
lines_preview = [r1, r2, r4, r5, r6prep]
haystacks = PROXY_HEADERS + EMITTED_LINES + lines_preview
leak = any(
    secret and secret in text
    for text in haystacks
    for secret in (BEARER, S3_ACCESS, S3_SECRET))
leak = leak or any(
    marker in text
    for text in haystacks
    for marker in ("X-Amz-Credential=", "X-Amz-Signature=",
                   "X-Amz-Security-Token="))
leak = leak or any(
    secret and secret in header
    for header in DELTA_HEADERS
    for secret in (S3_ACCESS, S3_SECRET))
credential_leak = "yes" if leak else "no"
r3 = ("R3: presigned=%s range_used=%s credential_leak=%s"
      % (presigned_action, range_used, credential_leak))

for line in (r1, r2, r3, r4, r5, r6prep):
    out(line)
PY

kubectl -n "$SCRATCH_NS" create configmap spike-runner-script \
  --from-file=run.py="$tmp/run.py" \
  --dry-run=client -o yaml 2>"$tmp/cm.err" \
  | kubectl -n "$SCRATCH_NS" apply -f - >/dev/null 2>>"$tmp/cm.err" \
  || die "creating configmap spike-runner-script: $(cat "$tmp/cm.err")"

cat > "$tmp/runner.yaml" <<YAMLEOF
apiVersion: v1
kind: Pod
metadata:
  name: spike-runner
  namespace: $SCRATCH_NS
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  securityContext:
    runAsNonRoot: true
    runAsUser: 1000
    runAsGroup: 1000
    fsGroup: 1000
    seccompProfile: {type: RuntimeDefault}
  imagePullSecrets:
    - {name: ghcr-creds}
  containers:
    - name: runner
      image: $jupyter_image
      securityContext:
        allowPrivilegeEscalation: false
        capabilities: {drop: ["ALL"]}
      command: ["bash", "-c"]
      args:
        - |
          set -euo pipefail
          mkdir -p /tmp/home
          export HOME=/tmp/home
          export TMPDIR=/tmp
          python3 -m venv /tmp/venv
          /tmp/venv/bin/python -m pip install --quiet --no-cache-dir --retries 5 --timeout 60 \\
            "pyiceberg==0.12.0" sqlalchemy pyarrow boto3 pandas delta-sharing
          /tmp/venv/bin/python /spike/run.py
      env:
        - name: S3_ENDPOINT
          value: "http://seaweedfs.$SCRATCH_NS.svc.cluster.local:8333"
        - name: S3_BUCKET
          value: "sharing"
        - name: S3_ACCESS_KEY
          valueFrom:
            secretKeyRef: {name: spike-delta-sharing-secrets, key: S3_ACCESS_KEY}
        - name: S3_SECRET_KEY
          valueFrom:
            secretKeyRef: {name: spike-delta-sharing-secrets, key: S3_SECRET_KEY}
        - name: BEARER_TOKEN
          valueFrom:
            secretKeyRef: {name: spike-delta-sharing-secrets, key: BEARER_TOKEN}
      volumeMounts:
        - {name: spike-script, mountPath: /spike, readOnly: true}
        - {name: scratch, mountPath: /tmp}
      resources:
        requests: {cpu: 200m, memory: 512Mi}
        limits: {cpu: "2", memory: 3Gi}
  volumes:
    - name: spike-script
      configMap: {name: spike-runner-script}
    - name: scratch
      emptyDir: {}
YAMLEOF
kubectl -n "$SCRATCH_NS" apply -f "$tmp/runner.yaml" >/dev/null 2>"$tmp/kubectl.err" \
  || die "applying runner pod: $(cat "$tmp/kubectl.err")"

deadline=$(( $(date +%s) + POD_TIMEOUT ))
phase=""
pull_wait=0
while [ "$(date +%s)" -lt "$deadline" ]; do
  phase="$(kubectl -n "$SCRATCH_NS" get pod spike-runner \
    -o jsonpath='{.status.phase}' 2>/dev/null || true)"
  reason="$(kubectl -n "$SCRATCH_NS" get pod spike-runner \
    -o jsonpath='{.status.containerStatuses[0].state.waiting.reason}' 2>/dev/null || true)"
  case "$phase" in
    Succeeded) break ;;
    Failed)
      kubectl -n "$SCRATCH_NS" logs spike-runner > "$tmp/run.log" 2>&1 || true
      redact_file "$tmp/run.log" 80
      die "runner pod failed"
      ;;
  esac
  case "$reason" in
    ImagePullBackOff|ErrImagePull|InvalidImageName|CreateContainerConfigError)
      pull_wait=$((pull_wait + 1))
      if [ "$pull_wait" -ge 15 ]; then
        kubectl -n "$SCRATCH_NS" describe pod spike-runner 2>&1 \
          | redact_stream >&2 || true
        die "runner pod cannot start ($reason)"
      fi
      ;;
    *) pull_wait=0 ;;
  esac
  sleep 2
done
if [ "$phase" != Succeeded ]; then
  kubectl -n "$SCRATCH_NS" describe pod spike-runner 2>&1 \
    | redact_stream >&2 || true
  kubectl -n "$SCRATCH_NS" logs spike-runner > "$tmp/run.log" 2>&1 || true
  redact_file "$tmp/run.log" 80
  die "runner pod did not finish within ${POD_TIMEOUT}s (phase=${phase:-unknown})"
fi

kubectl -n "$SCRATCH_NS" logs spike-runner > "$tmp/run.log" 2>&1 \
  || die "cannot read runner pod logs"
for n in R1 R2 R3 R4 R5 R6PREP; do
  grep -E "^${n}: " "$tmp/run.log" | tail -n 1 > "$tmp/$n.txt" || true
  if [ ! -s "$tmp/$n.txt" ]; then
    redact_file "$tmp/run.log" 80
    die "missing $n in runner output"
  fi
done

cat "$tmp/R1.txt" "$tmp/R2.txt" "$tmp/R3.txt" "$tmp/R4.txt" "$tmp/R5.txt" \
  | redact_stream

if ! run_cleanup; then
  die "cleanup of scratch namespace $SCRATCH_NS failed"
fi
if kubectl get namespace "$SCRATCH_NS" >/dev/null 2>&1; then
  die "scratch namespace $SCRATCH_NS still exists after cleanup"
fi
CLEANUP_DONE=yes

r6_tail="$(sed 's/^R6PREP: //' "$tmp/R6PREP.txt")"
printf 'R6: %s cleanup=yes\n' "$r6_tail" | redact_stream
CLEANUP_REPORTED=yes
