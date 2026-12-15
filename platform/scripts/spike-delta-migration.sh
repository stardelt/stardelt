#!/usr/bin/env bash
# Spike (#3647 for #81): can Trino 484 read a Delta Lake table in place, and can
# `iceberg-delta-lake` 1.12.0 snapshot it zero-copy into the platform's Iceberg catalog?
#
#   bash scripts/spike-delta-migration.sh
#   (or: make spike-delta-migration)
#
# #81 needs three answers before it can design the `delta` Connection, the zero-copy
# snapshot task and the copy fallback: Trino's Delta Lake connector needs a Hive
# metastore or Glue and is configured read-only; `iceberg-delta-lake` declares Delta
# Standalone 0.6.0 and Delta protocol (1,2) while a current Delta Spark writer emits
# newer protocols and table features. This script measures those facts on the dev lab
# with a throwaway Trino coordinator, a throwaway Hive 3.1.3 metastore, a Spark 4.1.4
# writer/register pair and an `iceberg-delta-lake` snapshot pod, all in one scratch
# namespace. It changes no product file, no operator value and no pinned image.
#
# Prints one line per question on stdout (progress and diagnostics go to stderr):
#   D1: list/read + time travel through Trino's delta_lake catalog
#   D2: INSERT, CREATE TABLE, DELETE and register_table refused with exact errors
#   D3: column mapping, deletion vectors and liquid clustering read or refused in Trino
#   D4: iceberg-delta-lake snapshot result, properties and feature-table refusals
#   D5: Trino reads the Iceberg snapshot back through `warehouse`, history/time travel,
#       expire_snapshots and the platform catalog's vended-credentials limitation
#   D6: Iceberg INSERT succeeds, source Delta rows/version unchanged, tables diverge
#   D7: versions, measured POM licences and measured jar SHA-256 counts
# Final line: cleanup=yes, printed only after all scratch state is verified gone.
#
# Everything lives in one scratch namespace (default `spike-delta-migration`) and is
# created and removed by the EXIT, INT and TERM trap. The `stardelt` namespace releases
# and values are never modified: the S3 Secret and `ghcr-creds` are read and copied by
# name only, and `svc-catalog-bootstrap` is read on the host to mint a short-lived catalog
# token; only that token goes into the scratch Secret, never the client id/secret. No
# Secret value is printed: D lines, progress/error messages and diagnostic dumps all go
# through the same redaction helper. The only object created in `$NS` is one
# additive NetworkPolicy (default `spike-delta-migration-lakekeeper`) admitting the
# scratch namespace to Lakekeeper:8181; the cleanup removes it and verifies it is gone.
# Delta and Iceberg data live under one scratch prefix of the `lakehouse` bucket and a
# scratch Iceberg namespace in Lakekeeper; the cleanup drop deletes the tables, namespace,
# S3 prefix, additive NetworkPolicy and scratch namespace, including after a failed check.
# The Hive metastore is throwaway (Derby + emptyDir) and its version is recorded in D7.
# Delta Spark is pinned to 4.3.1 rather than the ticket's 4.5.0 because Delta Spark 4.5.0
# requires Spark 4.3.0 while the platform Spark image carries Spark 4.1.4; no jar is
# added to a product image (jars are fetched into the scratch pods, SHA-256 verified).
#
# Exit 0 when every measurement ran (a refusal or unsupported feature is a finding);
# non-zero on an unreachable cluster or a setup error, leaving nothing behind.
#
# Environment:
#   NS               platform namespace read for Secrets, services and values, default stardelt
#   SCRATCH_NS       scratch namespace, default spike-delta-migration
#   SCRATCH_PREFIX   object prefix under the warehouse bucket, default
#                    warehouse/spike-delta-migration-<UTC timestamp>-<pid>
#   ICEBERG_NS       scratch Iceberg namespace, default spike_delta_migration
#   ROLLOUT_TIMEOUT  rollout/readiness seconds, default 300
#   POD_TIMEOUT      Spark pod seconds, default 240 (must fit the 300 s token)
#   QUERY_TIMEOUT    Trino HTTP client seconds, default 180
#   CLEANUP_TIMEOUT  namespace deletion seconds, default 180
#   TOKEN_REFRESH_MARGIN  minimum token seconds for phases without an explicit
#                    timeout budget, default 90
#   TOKEN_SAFETY_MARGIN  seconds kept in reserve past a phase timeout budget,
#                    default 30 (the bootstrap token lives 300 s)
#   TOKEN_RESTART_RESERVE  token seconds to keep for a Trino rollout restart
#                    when deciding whether to mint again, default 60
set -euo pipefail
SCRIPT_PATH="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
cd "$(dirname "${BASH_SOURCE[0]}")/.."
umask 077

NAME=spike-delta-migration
NS="${NS:-${NAMESPACE:-stardelt}}"
SCRATCH_NS="${SCRATCH_NS:-spike-delta-migration}"
SCRATCH_PREFIX="${SCRATCH_PREFIX:-warehouse/spike-delta-migration-$(date -u +%Y%m%dT%H%M%SZ)-$$}"
ICEBERG_NS="${ICEBERG_NS:-spike_delta_migration}"
ROLLOUT_TIMEOUT="${ROLLOUT_TIMEOUT:-300}"
POD_TIMEOUT="${POD_TIMEOUT:-240}"
QUERY_TIMEOUT="${QUERY_TIMEOUT:-180}"
CLEANUP_TIMEOUT="${CLEANUP_TIMEOUT:-180}"
TOKEN_REFRESH_MARGIN="${TOKEN_REFRESH_MARGIN:-90}"
TOKEN_SAFETY_MARGIN="${TOKEN_SAFETY_MARGIN:-30}"
TOKEN_RESTART_RESERVE="${TOKEN_RESTART_RESERVE:-60}"

SPIKE_LABEL=stardelt.io/spike
SPIKE_VALUE=delta-migration
NETPOL=spike-delta-migration-lakekeeper
WAREHOUSE=warehouse
HIVE_IMAGE="apache/hive:3.1.3@sha256:d102ba29ad07e93c303894896203a80b903c0001d80221f1cb9fea92dcac06e4"

redact_stream() {
  if [ -n "${tmp:-}" ] && [ -f "$tmp/redact.py" ]; then
    python3 "$tmp/redact.py" stream "$tmp"
  else
    cat
  fi
}
log() { printf '%s: %s\n' "$NAME" "$*" | redact_stream >&2; }
die() { printf '%s: ERROR %s\n' "$NAME" "$*" | redact_stream >&2; exit 1; }

for tool in kubectl curl jq python3 base64 git; do
  command -v "$tool" >/dev/null 2>&1 || die "missing tool: $tool"
done

# Read image pins from origin/main's tracked files, never from a stale branch.
git rev-parse --git-dir >/dev/null 2>&1 || die "not inside a git checkout"
git fetch -q origin || die "cannot reach origin"
behind="$(git rev-list --count HEAD..origin/main)"
[ "$behind" = 0 ] || die "checkout is $behind commit(s) behind origin/main — pull first"
drift="$(git diff --name-only origin/main -- helm-values/trino.yaml chart/files/spark-runtimes.json)"
[ -z "$drift" ] || die "pin files differ from origin/main (${drift//$'\n'/, }) — run from main"

case "$SCRATCH_NS" in
  ""|default|kube-system|kube-public|kube-node-lease|"$NS")
    die "refusing SCRATCH_NS=$SCRATCH_NS (must be a separate scratch namespace)" ;;
esac
case "$SCRATCH_PREFIX" in
  ""|/*|*/|*..*|*//*|*[!A-Za-z0-9._/-]*)
    die "refusing SCRATCH_PREFIX=$SCRATCH_PREFIX (must be a relative object prefix)" ;;
esac
case "$ICEBERG_NS" in
  ""|*[!A-Za-z0-9_-]*) die "refusing ICEBERG_NS=$ICEBERG_NS" ;;
esac
SCRATCH_PREFIX="${SCRATCH_PREFIX%/}"

scratch_root="${TMPDIR:-$HOME/.cache/opencode-scratch}"
mkdir -p "$scratch_root"
tmp="$(mktemp -d "$scratch_root/spike-delta-migration.XXXXXX")"

cat > "$tmp/redact.py" <<'PY'
import json, os, re, sys

SECRET_FILES = ("s3-access-key", "s3-secret-key", "client-id",
                "client-secret", "catalog-token")
KEY_RE = re.compile(r"(?i)(password|secret|token|access[_-]?key)\s*[=:]\s*\S+")
JSON_TOKEN_RE = re.compile(
    r'(?i)(["\']?(?:[a-z0-9_-]+[._-])?token["\']?\s*[:=]\s*["\']?)[^\s"\',}]+')

def secret_words(tmp):
    words = []
    for name in SECRET_FILES:
        p = os.path.join(tmp, name)
        try:
            v = open(p).read().strip()
            if len(v) >= 4:
                words.append(v)
        except OSError:
            pass
    try:
        token_doc = json.load(open(os.path.join(tmp, "token.json")))
        for key in ("access_token", "refresh_token", "id_token"):
            token = token_doc.get(key)
            if token and len(str(token)) >= 4:
                words.append(str(token))
    except Exception:
        pass
    try:
        auth = open(os.path.join(tmp, "lk-auth")).read().strip()
        if auth.lower().startswith("authorization: bearer "):
            v = auth.split(" ", 2)[2].strip()
            if len(v) >= 4:
                words.append(v)
    except OSError:
        pass
    try:
        for line in open(os.path.join(tmp, "minted-tokens")):
            v = line.strip()
            if len(v) >= 4:
                words.append(v)
    except OSError:
        pass
    return sorted(set(words), key=len, reverse=True)

def redact_text(text, words):
    for w in words:
        text = text.replace(w, "[redacted]")
    text = KEY_RE.sub(r"\1=[redacted]", text)
    return JSON_TOKEN_RE.sub(r"\1[redacted]", text)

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

# Cleanup flags: set immediately before each create so a client-side failure after the
# server created the object still triggers label-checked cleanup; preflight proved
# absence or spike ownership before any create.
NS_CREATED=no
NETPOL_CREATED=no
LK_NS_CREATED=no
S3_PREFIX_EMPTY=no
SPIKE_ENV_CREATED=no
TRINO_DEPLOYED=no
LK_PREFIX=""
CLEANUP_DONE=no

# ---------------------------------------------------------------------------
# Port-forwards and redaction helpers
# ---------------------------------------------------------------------------
free_port() {
  python3 - <<'PY'
import socket
s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()
PY
}

pf_start() { # <tag> <svc> <svc-port>
  local tag="$1" svc="$2" svc_port="$3" port pid _
  pf_stop "$tag"
  port="$(free_port)"
  kubectl -n "$NS" port-forward "svc/$svc" "${port}:${svc_port}" >"$tmp/pf-$tag.log" 2>&1 &
  pid=$!
  printf '%s\n' "$pid" > "$tmp/pf-$tag.pid"
  printf '%s\n' "$port" > "$tmp/pf-$tag.port"
  for _ in $(seq 1 120); do
    if python3 - "$port" <<'PY'
import socket, sys
try:
    s = socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=0.5)
    s.close()
    sys.exit(0)
except OSError:
    sys.exit(1)
PY
    then return 0; fi
    if ! kill -0 "$pid" 2>/dev/null; then return 1; fi
    sleep 0.25
  done
  return 1
}

pf_stop() { # <tag>
  local tag="$1" pid cmdline
  if [ -f "$tmp/pf-$tag.pid" ]; then
    pid="$(cat "$tmp/pf-$tag.pid" 2>/dev/null || true)"
    if [ -n "$pid" ]; then
      cmdline="$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)"
      case "$cmdline" in
        *kubectl*"$NS"*port-forward*|*kubectl*"$SCRATCH_NS"*port-forward*|\
        *kubectl*port-forward*"$NS"*|*kubectl*port-forward*"$SCRATCH_NS"*)
          kill "$pid" 2>/dev/null || true
          wait "$pid" 2>/dev/null || true
          ;;
      esac
    fi
    rm -f "$tmp/pf-$tag.pid" "$tmp/pf-$tag.port"
  fi
}

pf_reopen() { # <tag> <svc> <svc-port>; retry with a fresh local port
  local _
  for _ in 1 2 3; do
    if pf_start "$1" "$2" "$3"; then return 0; fi
    sleep 1
  done
  return 1
}

# Print a log file to stderr with secrets removed by the shared redaction helper.
redact_file() { # <path> [max-lines]
  python3 "$tmp/redact.py" file "$1" "${2:-120}" "$tmp" >&2
}

# ---------------------------------------------------------------------------
# S3 helper (curl AWS SigV4; credentials live only in a mode-0600 curl config)
# ---------------------------------------------------------------------------
write_s3tool() {
  cat > "$tmp/s3tool.py" <<'PY'
#!/usr/bin/env python3
import base64, hashlib, re, subprocess, sys, urllib.parse
import xml.etree.ElementTree as ET
from xml.sax.saxutils import escape

def tag(e):
    return e.tag.split("}")[-1]

class S3:
    def __init__(self, base, bucket, region, config):
        self.base = base.rstrip("/"); self.bucket = bucket
        self.region = region; self.config = config
    def call(self, url, method="GET", body=None, extra=None):
        cmd = ["curl", "-fsS", "-m", "60", "-K", self.config,
               "--aws-sigv4", "aws:amz:%s:s3" % self.region, "-X", method]
        for h in (extra or []):
            cmd += ["-H", h]
        if body is not None:
            cmd += ["--data-binary", "@-"]
        cmd.append(url)
        p = subprocess.run(cmd, input=body, capture_output=True)
        if p.returncode != 0:
            msg = p.stderr.decode(errors="replace").strip().splitlines()
            sys.stderr.write("s3 request failed: %s\n" % (msg[-1] if msg else "curl exit %d" % p.returncode))
            sys.exit(1)
        return p.stdout
    def list_keys(self, prefix):
        keys = []
        token = None
        seen = set()
        for _ in range(1000):
            q = "list-type=2&prefix=%s" % urllib.parse.quote(prefix, safe="")
            if token:
                q += "&continuation-token=%s" % urllib.parse.quote(token, safe="")
            url = "%s/%s?%s" % (self.base, self.bucket, q)
            data = self.call(url)
            root = ET.fromstring(data)
            keys.extend(e.text or "" for e in root.iter() if tag(e) == "Key")
            truncated = next((e.text or "" for e in root.iter()
                              if tag(e) == "IsTruncated"), "false")
            if truncated.lower() != "true":
                return keys
            nxt = next((e.text or "" for e in root.iter()
                        if tag(e) == "NextContinuationToken"), "")
            if not nxt or nxt in seen:
                sys.stderr.write("s3 listing was truncated without a new "
                                 "continuation token\n")
                sys.exit(1)
            seen.add(nxt)
            token = nxt
        sys.stderr.write("s3 listing exceeded 1000 pages\n")
        sys.exit(1)
    def delete_prefix(self, prefix):
        if not prefix.endswith("/"):
            prefix += "/"
        total = 0
        for _ in range(50):
            keys = self.list_keys(prefix)
            if not keys:
                print("deleted=%d remaining=0" % total)
                return
            batch = keys[:1000]
            xml = "<Delete><Quiet>true</Quiet>" + "".join(
                "<Object><Key>%s</Key></Object>" % escape(k) for k in batch) + "</Delete>"
            md5 = base64.b64encode(hashlib.md5(xml.encode()).digest()).decode()
            url = "%s/%s?delete=" % (self.base, self.bucket)
            self.call(url, method="POST", body=xml.encode(),
                      extra=["Content-MD5: " + md5, "Content-Type: application/xml"])
            total += len(batch)
        sys.stderr.write("s3 prefix still has objects after 50 delete batches\n"); sys.exit(1)
    def version(self, prefix):
        if not prefix.endswith("/"):
            prefix += "/"
        keys = self.list_keys(prefix)
        versions = []
        for k in keys:
            m = re.search(r"/(\d{20})\.json$", k)
            if m:
                versions.append(int(m.group(1)))
        count = sum(1 for k in keys if re.search(r"/\d{20}\.json$", k))
        print("log_files=%d max_version=%s" % (count, max(versions) if versions else "none"))

def main():
    cmd, base, bucket, region, config = sys.argv[1:6]
    s3 = S3(base, bucket, region, config)
    if cmd == "count":
        print(len(s3.list_keys(sys.argv[6])))
    elif cmd == "delete":
        s3.delete_prefix(sys.argv[6])
    elif cmd == "version":
        s3.version(sys.argv[6])
    else:
        sys.exit("unknown command " + cmd)
if __name__ == "__main__":
    main()
PY
}
write_s3tool

s3_cmd() { # count|delete|version <url-prefix>
  local base
  base="http://127.0.0.1:$(cat "$tmp/pf-s3.port")"
  python3 "$tmp/s3tool.py" "$1" "$base" "$S3_BUCKET" "$S3_REGION" "$tmp/s3-curl.conf" "$2"
}

# ---------------------------------------------------------------------------
# Cleanup: remove the scratch Iceberg namespace and tables, the scratch S3 prefix,
# the additive NetworkPolicy, every object in the scratch namespace and the namespace
# itself. Every step is idempotent and verified; cleanup=yes claims only what is gone.
# ---------------------------------------------------------------------------
cleanup_s3_prefix() {
  local out left
  if ! out="$(s3_cmd delete "${SCRATCH_PREFIX}/" 2>&1)"; then
    pf_stop s3
    if ! pf_reopen s3 seaweedfs-s3 8333; then
      log "cleanup s3 port-forward failed: $out"
      return 1
    fi
    out="$(s3_cmd delete "${SCRATCH_PREFIX}/" 2>&1)" || {
      log "cleanup s3 delete failed: $out"; return 1; }
  fi
  log "cleanup s3 $out"
  left="$(s3_cmd count "${SCRATCH_PREFIX}/" 2>/dev/null || echo unknown)"
  if [ "$left" != 0 ]; then
    log "cleanup s3 prefix ${SCRATCH_PREFIX}/ still has keys: $left"
    return 1
  fi
  return 0
}

lk_cleanup_scratch() {
  local rc=0 code owner t
  code="$(lk_call GET "/catalog/v1/$LK_PREFIX/namespaces/$ICEBERG_NS")"
  case "$code" in
    404)
      log "cleanup iceberg-namespace=$ICEBERG_NS absent"
      return 0 ;;
    200)
      owner="$(jq -r --arg key "$SPIKE_LABEL" '.properties[$key] // empty' "$tmp/lk-out.json" 2>/dev/null || true)"
      if [ "$owner" != "$SPIKE_VALUE" ]; then
        log "cleanup refusing to purge Iceberg namespace $ICEBERG_NS: missing property $SPIKE_LABEL=$SPIKE_VALUE"
        return 1
      fi ;;
    *)
      log "cleanup Iceberg namespace $ICEBERG_NS precheck answered $code: $(lk_detail)"
      return 1 ;;
  esac
  for t in three_versions deletion_vectors column_mapping liquid_clustering; do
    code="$(lk_call DELETE "/catalog/v1/$LK_PREFIX/namespaces/$ICEBERG_NS/tables/$t?purgeRequested=true")"
    case "$code" in
      200|204|404) ;;
      *) log "cleanup Iceberg table $ICEBERG_NS.$t answered $code: $(lk_detail)"; rc=1 ;;
    esac
  done
  code="$(lk_call DELETE "/catalog/v1/$LK_PREFIX/namespaces/$ICEBERG_NS")"
  case "$code" in
    200|204|404) ;;
    *) log "cleanup Iceberg namespace $ICEBERG_NS answered $code: $(lk_detail)"; rc=1 ;;
  esac
  code="$(lk_call GET "/catalog/v1/$LK_PREFIX/namespaces/$ICEBERG_NS")"
  if [ "$code" = 404 ]; then
    log "cleanup iceberg-namespace=$ICEBERG_NS ok"
  else
    log "cleanup Iceberg namespace $ICEBERG_NS still present (HTTP $code)"
    rc=1
  fi
  return "$rc"
}

run_cleanup() {
  local rc=0
  set +e
  pf_stop trino
  # Stop scratch workloads before verifying product-side cleanup: delete the scratch
  # namespace and wait for it to be gone so no pod can recreate Iceberg tables or S3
  # objects after lk_cleanup_scratch / cleanup_s3_prefix check absence.
  if [ "$NS_CREATED" = yes ]; then
    if ! kubectl get namespace "$SCRATCH_NS" >/dev/null 2>&1; then
      log "cleanup namespace=$SCRATCH_NS ok"
    elif ! kubectl get namespace -l "$SPIKE_LABEL=$SPIKE_VALUE" \
        -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null \
        | grep -Fxq "$SCRATCH_NS"; then
      log "cleanup refusing to delete namespace $SCRATCH_NS: missing label $SPIKE_LABEL=$SPIKE_VALUE"
      rc=1
    else
      kubectl delete namespace "$SCRATCH_NS" --wait=false >/dev/null 2>&1
      local waited=0
      while [ "$waited" -lt "$CLEANUP_TIMEOUT" ]; do
        if ! kubectl get namespace "$SCRATCH_NS" >/dev/null 2>&1; then break; fi
        sleep 1
        waited=$((waited + 1))
      done
      if kubectl get namespace "$SCRATCH_NS" >/dev/null 2>&1; then
        log "cleanup namespace $SCRATCH_NS still exists after ${CLEANUP_TIMEOUT}s"
        kubectl delete namespace "$SCRATCH_NS" --force --grace-period=0 >/dev/null 2>&1
        rc=1
      else
        log "cleanup namespace=$SCRATCH_NS ok"
      fi
    fi
  fi
  # Once the scratch namespace is gone, a cleanup-time 401 must refresh only the
  # host token files: replacing spike-env or restarting Trino can no longer succeed.
  if ! kubectl get namespace "$SCRATCH_NS" >/dev/null 2>&1; then
    SPIKE_ENV_CREATED=no
    TRINO_DEPLOYED=no
  fi
  if [ "$NETPOL_CREATED" = yes ]; then
    if ! kubectl -n "$NS" get networkpolicy "$NETPOL" >/dev/null 2>&1; then
      log "cleanup networkpolicy=$NETPOL ok"
    elif ! kubectl -n "$NS" get networkpolicy -l "$SPIKE_LABEL=$SPIKE_VALUE" \
        -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null \
        | grep -Fxq "$NETPOL"; then
      log "cleanup refusing to delete NetworkPolicy $NETPOL: missing label $SPIKE_LABEL=$SPIKE_VALUE"
      rc=1
    elif kubectl -n "$NS" delete networkpolicy "$NETPOL" --ignore-not-found >/dev/null 2>&1 \
         && ! kubectl -n "$NS" get networkpolicy "$NETPOL" >/dev/null 2>&1; then
      log "cleanup networkpolicy=$NETPOL ok"
    else
      log "cleanup networkpolicy=$NETPOL failed"
      rc=1
    fi
  fi
  if [ "$LK_NS_CREATED" = yes ]; then
    lk_cleanup_scratch || rc=1
  fi
  if [ "$S3_PREFIX_EMPTY" = yes ]; then
    cleanup_s3_prefix || rc=1
  fi
  pf_stop lakekeeper
  pf_stop s3
  if [ "$rc" = 0 ]; then CLEANUP_DONE=yes; fi
  set -e
  return "$rc"
}

# shellcheck disable=SC2329  # invoked by the EXIT trap below (shellcheck >= 0.11 calls it unused)
on_exit() {
  local rc=$? crc=0
  trap - EXIT
  trap '' INT TERM
  if [ "$CLEANUP_DONE" != yes ]; then
    if run_cleanup; then
      crc=0
    else
      crc=$?
      if [ "$CLEANUP_DONE" != yes ]; then
        log "retrying cleanup after a partial failure"
        sleep 2
        if run_cleanup; then crc=0; else crc=$?; fi
      fi
    fi
  fi
  rm -rf "$tmp"
  if [ "$rc" = 0 ] && [ "$crc" != 0 ]; then rc=1; fi
  exit "$rc"
}
trap on_exit EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# ---------------------------------------------------------------------------
# 1. Preflight: reach the cluster and read every input before creating anything.
#    An unreachable cluster exits non-zero with kubectl's exact error and no leftovers.
# ---------------------------------------------------------------------------
if ! cluster_err="$(kubectl --request-timeout=15s get namespace "$NS" 2>&1 >/dev/null)"; then
  die "cannot reach cluster or read namespace $NS: $cluster_err"
fi
if kubectl --request-timeout=15s get namespace "$SCRATCH_NS" >/dev/null 2>&1; then
  owner="$(kubectl --request-timeout=15s get namespace "$SCRATCH_NS" \
    -o jsonpath='{.metadata.labels.stardelt\.io/spike}' 2>/dev/null || true)"
  if [ "$owner" != "$SPIKE_VALUE" ]; then
    die "namespace $SCRATCH_NS already exists and is not this spike's (label $SPIKE_LABEL=$SPIKE_VALUE); refusing to delete it"
  fi
  log "removing leftover spike namespace $SCRATCH_NS"
  NS_CREATED=yes
  kubectl delete namespace "$SCRATCH_NS" --wait=false >/dev/null
  for _ in $(seq 1 "$CLEANUP_TIMEOUT"); do
    kubectl get namespace "$SCRATCH_NS" >/dev/null 2>&1 || break
    sleep 1
  done
  if kubectl get namespace "$SCRATCH_NS" >/dev/null 2>&1; then
    die "leftover scratch namespace $SCRATCH_NS did not go away"
  fi
fi
if kubectl -n "$NS" get networkpolicy "$NETPOL" >/dev/null 2>&1; then
  np_owner="$(kubectl -n "$NS" get networkpolicy "$NETPOL" \
    -o jsonpath='{.metadata.labels.stardelt\.io/spike}' 2>/dev/null || true)"
  if [ "$np_owner" != "$SPIKE_VALUE" ]; then
    die "NetworkPolicy $NETPOL already exists in $NS and is not this spike's (label $SPIKE_LABEL=$SPIKE_VALUE); refusing to delete it"
  fi
  log "removing leftover spike NetworkPolicy $NETPOL in $NS"
  NETPOL_CREATED=yes
  kubectl -n "$NS" delete networkpolicy "$NETPOL" --wait=false >/dev/null
  for _ in $(seq 1 30); do
    kubectl -n "$NS" get networkpolicy "$NETPOL" >/dev/null 2>&1 || break
    sleep 1
  done
  if kubectl -n "$NS" get networkpolicy "$NETPOL" >/dev/null 2>&1; then
    die "leftover NetworkPolicy $NETPOL did not go away"
  fi
fi

get_res() { # kind name out.json
  if ! kubectl -n "$NS" get "$1" "$2" -o json > "$3" 2>"$tmp/get.err"; then
    die "cannot read $1/$2 in namespace $NS: $(cat "$tmp/get.err")"
  fi
}
get_res secret stardelt-s3-creds "$tmp/s3-secret.json"
get_res secret svc-catalog-bootstrap "$tmp/bootstrap-secret.json"
get_res configmap stardelt-identity "$tmp/identity.json"
get_res secret ghcr-creds "$tmp/ghcr-secret.json"

python3 - "$tmp" <<'PY'
import base64, json, os, sys
tmp = sys.argv[1]
def data(name):
    o = json.load(open(os.path.join(tmp, name)))
    return o.get("data") or {}
def decode(d, key, outname):
    if key not in d:
        raise SystemExit("missing key %s in source Secret" % key)
    v = base64.b64decode(d[key]).decode()
    p = os.path.join(tmp, outname)
    open(p, "w").write(v)
    os.chmod(p, 0o600)
    return v
s3 = data("s3-secret.json")
for k in ("access-key", "secret-key", "bucket", "endpoint", "region"):
    if k not in s3:
        raise SystemExit("stardelt-s3-creds missing key: " + k)
for k, n in (("access-key", "s3-access-key"), ("secret-key", "s3-secret-key"),
             ("bucket", "s3-bucket"), ("endpoint", "s3-endpoint"), ("region", "s3-region")):
    decode(s3, k, n)
bs = data("bootstrap-secret.json")
for k in ("client-id", "client-secret"):
    if k not in bs:
        raise SystemExit("svc-catalog-bootstrap missing key: " + k)
decode(bs, "client-id", "client-id")
decode(bs, "client-secret", "client-secret")
idm = json.load(open(os.path.join(tmp, "identity.json"))).get("data") or {}
tok_host = idm.get("tokenEndpoint", "")
issuer = idm.get("issuerUrl", "").rstrip("/")
if not tok_host:
    if not issuer:
        raise SystemExit("ConfigMap stardelt-identity has neither tokenEndpoint nor issuerUrl")
    tok_host = issuer + "/protocol/openid-connect/token"
open(os.path.join(tmp, "token-url-host"), "w").write(tok_host)
gh = json.load(open(os.path.join(tmp, "ghcr-secret.json")))
if gh.get("type") != "kubernetes.io/dockerconfigjson":
    raise SystemExit("Secret ghcr-creds is not kubernetes.io/dockerconfigjson")
PY
S3_BUCKET="$(cat "$tmp/s3-bucket")"
S3_REGION="$(cat "$tmp/s3-region")"
S3_ENDPOINT="$(cat "$tmp/s3-endpoint")"
BOOTSTRAP_TOKEN_URL="$(cat "$tmp/token-url-host")"
if [ -z "$S3_BUCKET" ] || [ -z "$S3_REGION" ] || [ -z "$S3_ENDPOINT" ]; then
  die "stardelt-s3-creds has an empty bucket, endpoint or region"
fi

python3 - "$tmp" <<'PY'
import os, sys
tmp = sys.argv[1]
ak = open(os.path.join(tmp, "s3-access-key")).read().strip()
sk = open(os.path.join(tmp, "s3-secret-key")).read().strip()
if not ak or not sk:
    raise SystemExit("stardelt-s3-creds has an empty access-key or secret-key")
p = os.path.join(tmp, "s3-curl.conf")
open(p, "w").write('user = "%s:%s"\n' % (ak, sk))
os.chmod(p, 0o600)
PY

# Services and the platform NetworkPolicy the additive policy sits beside.
python3 - "$tmp" "$NS" <<'PY'
import json, subprocess, sys
tmp = sys.argv[1]; ns = sys.argv[2]
def get(kind, name, out):
    p = subprocess.run(["kubectl", "-n", ns, "get", kind, name, "-o", "json"],
                       capture_output=True)
    if p.returncode != 0:
        raise SystemExit("cannot read %s/%s in %s: %s" % (
            kind, name, ns, p.stderr.decode(errors="replace").strip()))
    json.dump(json.loads(p.stdout), open("%s/%s" % (tmp, out), "w"))
get("service", "seaweedfs-s3", "svc-s3.json")
get("service", "lakekeeper", "svc-lakekeeper.json")
get("networkpolicy", "lakekeeper-ingress", "np-lakekeeper-ingress.json")
np_live = json.load(open(tmp + "/np-lakekeeper-ingress.json"))
expected_selector = {"matchLabels": {
    "app.kubernetes.io/name": "lakekeeper",
    "app.kubernetes.io/component": "catalog"}}
live_selector = (np_live.get("spec") or {}).get("podSelector")
if live_selector != expected_selector:
    raise SystemExit(
        "NetworkPolicy lakekeeper-ingress podSelector drifted (%s); refusing to "
        "create an additive policy whose selector would not match" %
        json.dumps(live_selector, sort_keys=True))
svc = json.load(open(tmp + "/svc-s3.json"))
if not any(p.get("port") == 8333 for p in svc.get("spec", {}).get("ports", [])):
    raise SystemExit("Service seaweedfs-s3 has no port 8333")
lk = json.load(open(tmp + "/svc-lakekeeper.json"))
if not any(p.get("port") == 8181 for p in lk.get("spec", {}).get("ports", [])):
    raise SystemExit("Service lakekeeper has no port 8181")
PY

if ! pf_start s3 seaweedfs-s3 8333; then
  die "port-forward to svc/seaweedfs-s3:8333 failed"
fi
if ! pf_start lakekeeper lakekeeper 8181; then
  die "port-forward to svc/lakekeeper:8181 failed"
fi

count="$(s3_cmd count "${SCRATCH_PREFIX}/" 2>"$tmp/s3-count.err")" \
  || die "cannot list scratch S3 prefix ${SCRATCH_PREFIX}/: $(cat "$tmp/s3-count.err")"
if [ "$count" != 0 ]; then
  die "scratch S3 prefix ${SCRATCH_PREFIX}/ already has $count object(s); refusing to touch it"
fi
S3_PREFIX_EMPTY=yes

# ---------------------------------------------------------------------------
# 2. Lakekeeper: mint a bootstrap catalog token on the host, read the warehouse
#    prefix and create the scratch Iceberg namespace (verified absent first).
# ---------------------------------------------------------------------------
bootstrap_auth() {
  if ! curl -fsS -m 30 -X POST "$BOOTSTRAP_TOKEN_URL" \
      --data-urlencode grant_type=client_credentials \
      --data-urlencode client_id@"$tmp/client-id" \
      --data-urlencode client_secret@"$tmp/client-secret" \
      -o "$tmp/token.json" 2>"$tmp/token.err"; then
    local body
    body="$(jq -r '.error // .error_description // empty' "$tmp/token.json" 2>/dev/null || true)"
    log "token endpoint refused svc-catalog-bootstrap: ${body:-curl failed: $(tail -n 1 "$tmp/token.err" 2>/dev/null || true)}"
    return 1
  fi
  python3 - "$tmp/token.json" "$tmp/lk-auth" "$tmp/catalog-token" \
    "$tmp/token-expiry" "$tmp/minted-tokens" "$tmp/token-expires-in" <<'PY'
import base64, json, os, sys, time
d = json.load(open(sys.argv[1]))
t = d.get("access_token")
if not t:
    sys.exit("token response has no access_token")
p = sys.argv[2]
open(p, "w").write("Authorization: Bearer %s\n" % t)
os.chmod(p, 0o600)
p = sys.argv[3]
open(p, "w").write(t)
os.chmod(p, 0o600)
claims = {}
try:
    payload = t.split(".")[1]
    payload += "=" * (-len(payload) % 4)
    claims = json.loads(base64.urlsafe_b64decode(payload))
except Exception:
    claims = {}
exp = None
if isinstance(claims.get("exp"), (int, float)):
    exp = float(claims["exp"])
if exp is None and isinstance(d.get("expires_in"), (int, float)):
    exp = time.time() + float(d["expires_in"])
if exp is None:
    exp = time.time() + 300.0
open(sys.argv[4], "w").write("%.3f\n" % exp)
os.chmod(sys.argv[4], 0o600)
minted = []
for key in ("access_token", "refresh_token", "id_token"):
    v = d.get(key)
    if v and len(str(v)) >= 4:
        minted.append(str(v))
if len(t) >= 4 and t not in minted:
    minted.insert(0, t)
p = sys.argv[5]
with open(p, "a") as f:
    for v in minted:
        f.write(v + "\n")
os.chmod(p, 0o600)
lifetime = None
if isinstance(d.get("expires_in"), (int, float)):
    lifetime = float(d["expires_in"])
elif isinstance(claims.get("exp"), (int, float)) and isinstance(claims.get("iat"), (int, float)):
    lifetime = float(claims["exp"]) - float(claims["iat"])
p = sys.argv[6]
open(p, "w").write("" if lifetime is None else "%d\n" % int(round(lifetime)))
os.chmod(p, 0o600)
PY
}

token_seconds_left() {
  python3 - "$tmp/token-expiry" <<'PY'
import sys, time
try:
    exp = float(open(sys.argv[1]).read().strip())
except Exception:
    exp = 0.0
print(max(0, int(exp - time.time())))
PY
}

update_spike_env_secret() {
  kubectl -n "$SCRATCH_NS" create secret generic spike-env \
    --from-file=S3_ACCESS_KEY="$tmp/s3-access-key" \
    --from-file=S3_SECRET_KEY="$tmp/s3-secret-key" \
    --from-file=S3_ENDPOINT="$tmp/s3-endpoint" \
    --from-file=S3_BUCKET="$tmp/s3-bucket" \
    --from-file=S3_REGION="$tmp/s3-region" \
    --from-file=CATALOG_TOKEN="$tmp/catalog-token" \
    --dry-run=client -o yaml 2>/dev/null | kubectl -n "$SCRATCH_NS" replace -f - >/dev/null
}

lk_call() { # <method> <path> [data-file] -> status code in $tmp/lk-code, body $tmp/lk-out.json
  local method="$1" path="$2" data="${3-}" code refreshed=no reopened=no port
  while :; do
    port="$(cat "$tmp/pf-lakekeeper.port" 2>/dev/null || true)"
    if [ -z "$port" ]; then code=000
    elif [ -n "$data" ]; then
      code="$(curl -sS -m 30 -H @"$tmp/lk-auth" -H 'Content-Type: application/json' \
        -X "$method" -d @"$data" "http://127.0.0.1:$port$path" \
        -o "$tmp/lk-out.json" -w '%{http_code}' 2>"$tmp/lk-curl.err")" || code=000
    else
      code="$(curl -sS -m 30 -H @"$tmp/lk-auth" -X "$method" \
        "http://127.0.0.1:$port$path" -o "$tmp/lk-out.json" -w '%{http_code}' \
        2>"$tmp/lk-curl.err")" || code=000
    fi
    if [ "$code" = 401 ] && [ "$refreshed" = no ]; then
      refreshed=yes
      if ! bootstrap_auth; then echo 000; return 0; fi
      if [ "${SPIKE_ENV_CREATED:-no}" = yes ]; then
        if ! update_spike_env_secret; then
          log "catalog token refresh could not update spike-env"
          echo 000; return 0
        fi
        : > "$tmp/token-needs-rollout"
      fi
      continue
    fi
    if [ "$code" = 000 ] && [ "$reopened" = no ]; then
      reopened=yes
      if pf_reopen lakekeeper lakekeeper 8181; then continue; fi
    fi
    break
  done
  echo "${code:-000}"
}

lk_detail() {
  jq -r '(.error.message // .message // .error // empty) | if type == "string" then . else tostring end' \
    "$tmp/lk-out.json" 2>/dev/null | head -c 400 | redact_stream || true
}

bootstrap_auth || die "cannot mint bootstrap catalog token"

code="$(lk_call GET "/catalog/v1/config?warehouse=$WAREHOUSE")"
if [ "$code" != 200 ]; then
  die "Lakekeeper GET /catalog/v1/config?warehouse=$WAREHOUSE answered $code: $(lk_detail)"
fi
LK_PREFIX="$(jq -r '.defaults.prefix // .prefix // empty' "$tmp/lk-out.json" 2>/dev/null)"
[ -n "$LK_PREFIX" ] || die "Lakekeeper catalog config has no defaults.prefix"
log "warehouse=$WAREHOUSE prefix=$LK_PREFIX"
LK_NS_CREATED=yes

code="$(lk_call GET "/catalog/v1/$LK_PREFIX/namespaces/$ICEBERG_NS")"
case "$code" in
  404) : ;;
  200)
    owner="$(jq -r --arg key "$SPIKE_LABEL" '.properties[$key] // empty' "$tmp/lk-out.json" 2>/dev/null || true)"
    if [ "$owner" = "$SPIKE_VALUE" ]; then
      log "removing leftover spike Iceberg namespace $ICEBERG_NS"
      lk_cleanup_scratch || die "leftover spike Iceberg namespace $ICEBERG_NS could not be removed"
      code="$(lk_call GET "/catalog/v1/$LK_PREFIX/namespaces/$ICEBERG_NS")"
      [ "$code" = 404 ] || die "leftover spike Iceberg namespace $ICEBERG_NS still present (HTTP $code): $(lk_detail)"
    else
      die "Iceberg namespace $ICEBERG_NS already exists in warehouse $WAREHOUSE; refusing to touch it"
    fi ;;
  *) die "Lakekeeper namespace check answered $code: $(lk_detail)" ;;
esac
jq -n --arg ns "$ICEBERG_NS" --arg key "$SPIKE_LABEL" --arg value "$SPIKE_VALUE" \
  '{namespace: [$ns], properties: {($key): $value}}' > "$tmp/lk-create-ns.json"
code="$(lk_call POST "/catalog/v1/$LK_PREFIX/namespaces" "$tmp/lk-create-ns.json")"
case "$code" in
  200|201|204) ;;
  *) die "creating Iceberg namespace $ICEBERG_NS answered $code: $(lk_detail)" ;;
esac
log "created scratch Iceberg namespace $ICEBERG_NS"

wait_pod_succeeded() { # pod
  local pod="$1" deadline phase
  deadline=$(( $(date +%s) + POD_TIMEOUT ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    phase="$(kubectl -n "$SCRATCH_NS" get pod "$pod" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
    case "$phase" in
      Succeeded) return 0 ;;
      Failed)
        log "pod $pod failed"
        kubectl -n "$SCRATCH_NS" logs "$pod" > "$tmp/$pod.fail.log" 2>&1 || true
        redact_file "$tmp/$pod.fail.log" 120
        return 1
        ;;
    esac
    sleep 2
  done
  log "pod $pod did not finish within ${POD_TIMEOUT}s (phase=${phase:-unknown})"
  kubectl -n "$SCRATCH_NS" describe pod "$pod" > "$tmp/$pod.describe" 2>&1 || true
  redact_file "$tmp/$pod.describe" 80
  return 1
}

pod_result() { # pod out.json
  local pod="$1" out="$2"
  wait_pod_succeeded "$pod" || return 1
  if ! kubectl -n "$SCRATCH_NS" logs "$pod" > "$tmp/$pod.log" 2>"$tmp/$pod.log.err"; then
    log "cannot read logs of pod $pod: $(cat "$tmp/$pod.log.err")"
    return 1
  fi
  if ! python3 - "$tmp/$pod.log" "$out" <<'PY'
import json, sys
path, out = sys.argv[1], sys.argv[2]
found = None
for line in open(path, errors="replace"):
    if line.startswith("RESULT_JSON: "):
        found = json.loads(line[len("RESULT_JSON: "):])
if found is None:
    sys.exit("no RESULT_JSON marker in pod log")
json.dump(found, open(out, "w"), sort_keys=True)
PY
  then
    log "pod $pod did not print a parseable RESULT_JSON marker"
    redact_file "$tmp/$pod.log" 100
    return 1
  fi
}

wait_deploy() { # deployment [timeout-seconds]
  local deployment="$1" timeout="${2:-$ROLLOUT_TIMEOUT}" out rc=0
  out="$(kubectl -n "$SCRATCH_NS" rollout status "deployment/$deployment" \
    --timeout="${timeout}s" 2>&1)" || rc=$?
  if [ "$rc" != 0 ] && [ -n "$out" ]; then
    printf '%s\n' "$out" | redact_stream >&2
  fi
  return "$rc"
}

wait_trino_ready() { # local port [timeout-seconds]
  local port="$1" timeout="${2:-$ROLLOUT_TIMEOUT}"
  python3 - "$port" "$timeout" <<'PY'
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

trino_pf_start() {
  local port pid
  pf_stop trino
  port="$(free_port)"
  TRINO_PORT="$port"
  kubectl -n "$SCRATCH_NS" port-forward svc/trino "$TRINO_PORT:8080" >"$tmp/pf-trino.log" 2>&1 &
  pid=$!
  printf '%s\n' "$pid" > "$tmp/pf-trino.pid"
  printf '%s\n' "$TRINO_PORT" > "$tmp/pf-trino.port"
  if ! python3 - "$TRINO_PORT" <<'PY'
import socket, sys, time
port = int(sys.argv[1])
for _ in range(240):
    try:
        s = socket.create_connection(("127.0.0.1", port), timeout=0.5)
        s.close(); sys.exit(0)
    except OSError:
        time.sleep(0.25)
sys.exit(1)
PY
  then
    return 1
  fi
  return 0
}

refresh_catalog_token() { # <reason>
  local reason="$1"
  bootstrap_auth || { log "refreshing catalog token before $reason failed"; return 1; }
  if [ "${SPIKE_ENV_CREATED:-no}" = yes ]; then
    update_spike_env_secret || { log "updating spike-env before $reason failed"; return 1; }
  fi
  if [ "${TRINO_DEPLOYED:-no}" = yes ]; then
    : > "$tmp/token-needs-rollout"
  fi
}

ensure_catalog_token_fresh() { # <phase> [min-seconds] [restart-trino:yes|no]
  local phase="$1" left min="${2:-${TOKEN_REFRESH_MARGIN:-90}}" restart="${3:-yes}"
  local restart_reserve="${TOKEN_RESTART_RESERVE:-60}"
  left="$(token_seconds_left)"
  if [ "$left" -lt "$min" ]; then
    log "catalog token has ${left}s left; refreshing before $phase"
    refresh_catalog_token "$phase" || return 1
    left="$(token_seconds_left)"
  fi
  if [ "$left" -lt "$min" ]; then
    log "catalog token has only ${left}s left for $phase; need at least ${min}s"
    return 1
  fi
  if [ "$restart" = yes ] && [ "${TRINO_DEPLOYED:-no}" = yes ] && [ -f "$tmp/token-needs-rollout" ]; then
    if [ "$left" -lt "$((min + restart_reserve))" ]; then
      log "catalog token has ${left}s left; refreshing before restarting Trino for $phase"
      refresh_catalog_token "$phase (Trino restart)" || {
        log "Trino restart exceeded the catalog token budget for $phase: token refresh failed"
        return 1
      }
      left="$(token_seconds_left)"
    fi
    if [ "$left" -lt "$min" ]; then
      log "Trino restart exceeded the catalog token budget for $phase: ${left}s left, need at least ${min}s"
      return 1
    fi
    local budget=$(( left - min ))
    log "restarting throwaway Trino with refreshed catalog token before $phase (budget ${budget}s)"
    if ! kubectl -n "$SCRATCH_NS" rollout restart deployment/trino >/dev/null; then
      log "Trino restart exceeded the catalog token budget for $phase: rollout restart failed"
      return 1
    fi
    if ! wait_deploy trino "$budget"; then
      log "Trino restart exceeded the catalog token budget for $phase: rollout did not finish within ${budget}s"
      return 1
    fi
    left="$(token_seconds_left)"
    if [ "$left" -lt "$min" ]; then
      log "Trino restart exceeded the catalog token budget for $phase: ${left}s left after rollout, need at least ${min}s"
      return 1
    fi
    if ! trino_pf_start; then
      log "Trino restart exceeded the catalog token budget for $phase: port-forward did not open"
      return 1
    fi
    left="$(token_seconds_left)"
    if [ "$left" -lt "$min" ]; then
      log "Trino restart exceeded the catalog token budget for $phase: ${left}s left after port-forward, need at least ${min}s"
      return 1
    fi
    budget=$(( left - min ))
    if ! wait_trino_ready "$TRINO_PORT" "$budget"; then
      log "Trino restart exceeded the catalog token budget for $phase: readiness did not finish within ${budget}s"
      return 1
    fi
    left="$(token_seconds_left)"
    if [ "$left" -lt "$min" ]; then
      log "Trino restart exceeded the catalog token budget for $phase: ${left}s left after readiness, need at least ${min}s"
      return 1
    fi
    rm -f "$tmp/token-needs-rollout"
  fi
  return 0
}

run_trino_phase() { # <tag> <request-file> <out-file>
  local tag="$1" req="$2" out="$3" count i=0
  count="$(python3 - "$req" "$tmp" "$tag" <<'PY'
import json, os, sys
req, tmp, tag = sys.argv[1], sys.argv[2], sys.argv[3]
arr = json.load(open(req))
for i, item in enumerate(arr):
    json.dump([item], open(os.path.join(tmp, "%s-part-%d.json" % (tag, i)), "w"))
print(len(arr))
PY
)"
  : > "$tmp/$tag.parts"
  while [ "$i" -lt "$count" ]; do
    ensure_catalog_token_fresh "Trino $tag query $((i + 1))/$count" \
      "$((QUERY_TIMEOUT + TOKEN_SAFETY_MARGIN))" yes \
      || { log "catalog token refresh before Trino $tag query $((i + 1)) failed"; return 1; }
    TRINO_PORT="$TRINO_PORT" QUERY_TIMEOUT="$QUERY_TIMEOUT" \
      python3 "$tmp/trino_client.py" < "$tmp/$tag-part-$i.json" \
      > "$tmp/$tag-part-$i.out.json" \
      || { log "Trino $tag query client failed"; return 1; }
    printf '%s\n' "$tmp/$tag-part-$i.out.json" >> "$tmp/$tag.parts"
    i=$((i + 1))
  done
  python3 - "$tmp/$tag.parts" "$out" <<'PY'
import json, sys
parts = [line for line in open(sys.argv[1]).read().splitlines() if line]
out = []
for p in parts:
    out.extend(json.load(open(p)))
json.dump(out, open(sys.argv[2], "w"), ensure_ascii=False)
PY
}

# Read pins from tracked files, as a run-time measurement of what this checkout uses.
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
trino_version="${trino_pin%%@*}"
trino_image="trinodb/trino:${trino_pin}"

spark_meta="$(python3 - <<'PY'
import json, sys
d = json.load(open("chart/files/spark-runtimes.json"))
v = d.get("spark-4.1-py3.13")
if not v:
    for k, val in d.items():
        if "4.1" in k and "image" in val:
            v = val; break
if not v or not v.get("image") or not v.get("sparkVersion"):
    sys.exit("cannot read spark-4.1-py3.13 image/sparkVersion from chart/files/spark-runtimes.json")
if "@sha256:" not in v["image"]:
    sys.exit("Spark image is not pinned by digest: " + v["image"])
print(v["image"] + "\n" + v["sparkVersion"])
PY
)"
spark_image="${spark_meta%%$'\n'*}"
spark_version="${spark_meta#*$'\n'}"

# ---------------------------------------------------------------------------
# 3. Scratch namespace and copies of the credentials by Secret name only.
# ---------------------------------------------------------------------------
python3 - "$SCRATCH_NS" "$SPIKE_LABEL" "$SPIKE_VALUE" "$tmp/scratch-ns.json" <<'PY'
import json, sys
ns, label, value, out = sys.argv[1:5]
json.dump({"apiVersion": "v1", "kind": "Namespace",
           "metadata": {"name": ns, "labels": {label: value}}}, open(out, "w"))
PY
NS_CREATED=yes
kubectl create -f "$tmp/scratch-ns.json" >/dev/null
log "created scratch namespace $SCRATCH_NS"

SPIKE_ENV_CREATED=yes
kubectl -n "$SCRATCH_NS" create secret generic spike-env \
  --from-file=S3_ACCESS_KEY="$tmp/s3-access-key" \
  --from-file=S3_SECRET_KEY="$tmp/s3-secret-key" \
  --from-file=S3_ENDPOINT="$tmp/s3-endpoint" \
  --from-file=S3_BUCKET="$tmp/s3-bucket" \
  --from-file=S3_REGION="$tmp/s3-region" \
  --from-file=CATALOG_TOKEN="$tmp/catalog-token" \
  --dry-run=client -o yaml 2>/dev/null | kubectl -n "$SCRATCH_NS" create -f - >/dev/null

python3 - "$tmp/ghcr-secret.json" "$SCRATCH_NS" "$tmp/ghcr-secret-copy.json" <<'PY'
import json, os, sys
o = json.load(open(sys.argv[1]))
ns = sys.argv[2]
new = {"apiVersion": "v1", "kind": "Secret",
       "metadata": {"name": "ghcr-creds", "namespace": ns},
       "type": o.get("type", "kubernetes.io/dockerconfigjson")}
for k in ("data", "stringData"):
    if k in o:
        new[k] = o[k]
p = sys.argv[3]
json.dump(new, open(p, "w"))
os.chmod(p, 0o600)
PY
kubectl -n "$SCRATCH_NS" create -f "$tmp/ghcr-secret-copy.json" >/dev/null

python3 - "$NS" "$SCRATCH_NS" "$NETPOL" "$SPIKE_VALUE" "$tmp/np.json" <<'PY'
import json, sys
ns, scratch, name, spike, out = sys.argv[1:6]
np = {
  "apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
  "metadata": {"name": name, "namespace": ns,
               "labels": {"stardelt.io/spike": spike}},
  "spec": {
    "podSelector": {"matchLabels": {
      "app.kubernetes.io/name": "lakekeeper",
      "app.kubernetes.io/component": "catalog"}},
    "policyTypes": ["Ingress"],
    "ingress": [{
      "from": [{"namespaceSelector": {"matchLabels": {
        "kubernetes.io/metadata.name": scratch}}}],
      "ports": [{"port": 8181, "protocol": "TCP"}]}]}}
json.dump(np, open(out, "w"))
PY
NETPOL_CREATED=yes
kubectl -n "$NS" create -f "$tmp/np.json" >/dev/null
log "created additive NetworkPolicy $NETPOL in $NS"

# Reachability from inside the scratch namespace (before S3/Lakekeeper are used).
python3 - "$SCRATCH_NS" "$spark_image" "$NS" "$tmp/reach-pod.json" <<'PY'
import json, sys
ns, image, platform_ns, out = sys.argv[1:5]
script = r'''
import json, socket, sys, time
targets = {
  "s3": ("seaweedfs-s3.%s.svc.cluster.local", 8333),
  "lakekeeper": ("lakekeeper.%s.svc.cluster.local", 8181),
}
res = {}
for name, (host, port) in targets.items():
    ok = False; last = ""
    deadline = time.time() + 90
    while time.time() < deadline:
        try:
            s = socket.create_connection((host, port), 2); s.close(); ok = True; break
        except OSError as e:
            last = str(e); time.sleep(1)
    res[name] = {"reachable": ok, "error": None if ok else last}
print("RESULT_JSON: " + json.dumps(res, sort_keys=True))
sys.exit(0 if all(v["reachable"] for v in res.values()) else 1)
''' % (platform_ns, platform_ns)
pod = {
  "apiVersion": "v1", "kind": "Pod",
  "metadata": {"name": "reach", "namespace": ns,
               "labels": {"app": "reach", "stardelt.io/spike": "delta-migration"}},
  "spec": {
    "restartPolicy": "Never", "automountServiceAccountToken": False,
    "imagePullSecrets": [{"name": "ghcr-creds"}],
    "securityContext": {"runAsUser": 185, "runAsGroup": 185, "fsGroup": 185,
                        "runAsNonRoot": True,
                        "seccompProfile": {"type": "RuntimeDefault"}},
    "containers": [{
      "name": "reach", "image": image,
      "command": ["python3", "-c"], "args": [script],
      "securityContext": {"allowPrivilegeEscalation": False,
                          "capabilities": {"drop": ["ALL"]}},
      "resources": {"requests": {"cpu": "50m", "memory": "64Mi"},
                    "limits": {"cpu": "200m", "memory": "256Mi"}},
    }],
  },
}
json.dump(pod, open(out, "w"))
PY
kubectl -n "$SCRATCH_NS" create -f "$tmp/reach-pod.json" >/dev/null
pod_result reach "$tmp/reach.json" || die "scratch pod cannot reach S3:8333 and Lakekeeper:8181"
if ! jq -e '.s3.reachable == true and .lakekeeper.reachable == true' "$tmp/reach.json" >/dev/null; then
  die "scratch pod reachability failed: $(jq -c . "$tmp/reach.json")"
fi
log "scratch namespace reaches S3:8333 and Lakekeeper:8181"

# ---------------------------------------------------------------------------
# 4. Throwaway Hive 3.1.3 metastore (Trino's delta_lake connector needs a metastore)
#    and the Spark source/registration programs used by the scratch pods.
# ---------------------------------------------------------------------------
cat > "$tmp/write_tables.py" <<'PY'
import json, os, sys, traceback
from pyspark.sql import SparkSession

prefix = os.environ["RUN_PREFIX"].rstrip("/")
jar_sha_verified = int(os.environ.get("JARS_SHA256_VERIFIED", "0"))
jar_sha_total = int(os.environ.get("JARS_SHA256_TOTAL", "0"))
jar_licences = {}
try:
    jar_licences = json.load(open("/work/licences.json"))
except Exception:
    jar_licences = {}
spark = (SparkSession.builder.appName("spike-delta-writer")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

def log_texts(loc):
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    Path = jvm.org.apache.hadoop.fs.Path
    p = Path(loc + "/_delta_log")
    fs = p.getFileSystem(conf)
    out = []
    if not fs.exists(p):
        return out
    for st in fs.listStatus(p):
        name = st.getPath().getName()
        if name.endswith(".json"):
            stream = fs.open(st.getPath())
            try:
                scanner = jvm.java.util.Scanner(stream, "UTF-8").useDelimiter("\\A")
                txt = scanner.next() if scanner.hasNext() else ""
                scanner.close()
            finally:
                stream.close()
            out.append((int(name[:-5]), txt))
    out.sort()
    return out

def table_info(loc):
    logs = log_texts(loc)
    versions = [v for v, _ in logs]
    prot = {}
    cfg = {}
    features = []
    dv = False
    for v, txt in logs:
        for line in txt.splitlines():
            if not line.strip():
                continue
            obj = json.loads(line)
            if "protocol" in obj:
                pr = obj["protocol"]
                prot = {
                    "minReaderVersion": pr.get("minReaderVersion"),
                    "minWriterVersion": pr.get("minWriterVersion"),
                    "readerFeatures": pr.get("readerFeatures"),
                    "writerFeatures": pr.get("writerFeatures"),
                }
            if "metaData" in obj:
                md = obj["metaData"]
                cfg = md.get("configuration", {})
                if prot.get("readerFeatures") is not None:
                    features = prot.get("readerFeatures") or []
            if "deletionVector" in line:
                dv = True
    return {"location": loc, "versions": versions, "protocol": prot,
            "configuration": cfg, "deletionVectorInLog": dv}

result = {"prefix": prefix, "spark_version": spark.version, "tables": {}, "rows": {},
          "errors": {}, "licences": jar_licences,
          "jars_sha256_verified": jar_sha_verified,
          "jars_sha256_total": jar_sha_total}

def run_table(name, fn):
    loc = prefix + "/" + name
    try:
        fn(loc)
        result["tables"][name] = table_info(loc)
    except Exception as e:
        result["errors"][name] = "".join(traceback.format_exception_only(type(e), e)).strip()
        traceback.print_exc()

def read_rows(loc, version=None):
    r = spark.read.format("delta")
    if version is not None:
        r = r.option("versionAsOf", version)
    rows = r.load(loc).orderBy("id").collect()
    return [row.asDict() for row in rows]

def three_versions(loc):
    spark.sql(f"""CREATE TABLE delta.`{loc}`
                  USING delta
                  TBLPROPERTIES ('delta.minReaderVersion'='1', 'delta.minWriterVersion'='2')
                  AS SELECT * FROM VALUES (1, 'alpha'), (2, 'beta') AS t(id, name)""")
    spark.sql(f"INSERT INTO delta.`{loc}` VALUES (3, 'gamma')")
    spark.sql(f"UPDATE delta.`{loc}` SET name = 'beta2' WHERE id = 2")
    result["rows"]["three_versions_v0"] = read_rows(loc, 0)
    result["rows"]["three_versions_v1"] = read_rows(loc, 1)
    result["rows"]["three_versions_latest"] = read_rows(loc)

def deletion_vectors(loc):
    spark.sql(f"""CREATE TABLE delta.`{loc}` (id BIGINT, name STRING)
                  USING delta
                  TBLPROPERTIES ('delta.enableDeletionVectors'='true')""")
    spark.sql(f"INSERT INTO delta.`{loc}` VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')")
    spark.sql(f"DELETE FROM delta.`{loc}` WHERE id = 2")
    result["rows"]["deletion_vectors_latest"] = read_rows(loc)

def column_mapping(loc):
    spark.sql(f"""CREATE TABLE delta.`{loc}` (id BIGINT, name STRING)
                  USING delta
                  TBLPROPERTIES ('delta.columnMapping.mode'='name')""")
    spark.sql(f"INSERT INTO delta.`{loc}` VALUES (1, 'alpha'), (2, 'beta')")
    spark.sql(f"ALTER TABLE delta.`{loc}` RENAME COLUMN name TO label")
    result["rows"]["column_mapping_latest"] = read_rows(loc)

def liquid_clustering(loc):
    spark.sql(f"""CREATE TABLE delta.`{loc}` (id BIGINT, name STRING)
                  USING delta
                  CLUSTER BY (id)""")
    spark.sql(f"INSERT INTO delta.`{loc}` VALUES (1, 'alpha'), (2, 'beta')")
    result["rows"]["liquid_clustering_latest"] = read_rows(loc)

run_table("three_versions", three_versions)
run_table("column_mapping", column_mapping)
run_table("deletion_vectors", deletion_vectors)
run_table("liquid_clustering", liquid_clustering)
print("RESULT_JSON: " + json.dumps(result, sort_keys=True))
PY

cat > "$tmp/register_tables.py" <<'PY'
import json, os, traceback
from pyspark.sql import SparkSession

prefix = os.environ["RUN_PREFIX"].rstrip("/")
hms = os.environ["HMS_URI"]
hive_warehouse = os.environ["HIVE_WAREHOUSE"]
jar_sha_verified = int(os.environ.get("JARS_SHA256_VERIFIED", "0"))
jar_sha_total = int(os.environ.get("JARS_SHA256_TOTAL", "0"))
jar_licences = {}
try:
    jar_licences = json.load(open("/work/licences.json"))
except Exception:
    jar_licences = {}
spark = (SparkSession.builder.appName("spike-delta-register")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.catalogImplementation", "hive")
         .config("spark.hadoop.hive.metastore.uris", hms)
         .config("spark.sql.warehouse.dir", hive_warehouse)
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .enableHiveSupport()
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
res = {"registered": {}, "errors": {}, "licences": jar_licences,
       "jars_sha256_verified": jar_sha_verified,
       "jars_sha256_total": jar_sha_total}
schemas = {
  "three_versions": "id BIGINT, name STRING",
  "deletion_vectors": "id BIGINT, name STRING",
  "column_mapping": "id BIGINT, label STRING",
  "liquid_clustering": "id BIGINT, name STRING",
}
spark.sql("CREATE DATABASE IF NOT EXISTS default")
for t, cols in schemas.items():
    loc = f"{prefix}/{t}"
    try:
        spark.sql(f"CREATE TABLE default.{t} ({cols}) USING delta LOCATION '{loc}'")
        res["registered"][t] = loc
    except Exception as e:
        res["errors"][t] = "".join(traceback.format_exception_only(type(e), e)).strip()
        try:
            df = spark.read.format("delta").load(loc)
            df.createOrReplaceTempView(t)
            spark.sql(f"CREATE TABLE default.{t} USING delta LOCATION '{loc}'")
            res["registered"][t] = loc
            res["errors"][t] += " (second attempt ok)"
        except Exception as e2:
            res["errors"][t] += " | second: " + "".join(traceback.format_exception_only(type(e2), e2)).strip()
try:
    res["tables"] = [r.tableName for r in spark.sql("SHOW TABLES IN default").collect()]
except Exception as e:
    res["errors"]["show"] = str(e)
print("RESULT_JSON: " + json.dumps(res, sort_keys=True))
PY

cat > "$tmp/snapshot.py" <<'PY'
import json, os, traceback
from pyspark.sql import SparkSession

prefix = os.environ["RUN_PREFIX"].rstrip("/")
ns = os.environ["ICEBERG_NS"]
warehouse = os.environ.get("WAREHOUSE", "warehouse")
catalog_uri = os.environ["CATALOG_URI"]
token = os.environ["CATALOG_TOKEN"]
s3_endpoint = os.environ["S3_ENDPOINT"]
s3_region = os.environ["S3_REGION"]
s3_access = os.environ["S3_ACCESS_KEY"]
s3_secret = os.environ["S3_SECRET_KEY"]
ssl = "true" if s3_endpoint.startswith("https://") else "false"
jar_sha_verified = int(os.environ.get("JARS_SHA256_VERIFIED", "0"))
jar_sha_total = int(os.environ.get("JARS_SHA256_TOTAL", "0"))
jar_licences = {}
try:
    jar_licences = json.load(open("/work/licences.json"))
except Exception:
    jar_licences = {}

spark = (SparkSession.builder.appName("spike-delta-snapshot")
         .config("spark.ui.enabled", "false")
         .config("spark.master", "local[2]")
         .config("spark.driver.memory", "1g")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
jvm = spark._jvm
hc = spark._jsc.hadoopConfiguration()
for k, v in {
    "fs.s3.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
    "fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
    "fs.s3a.endpoint": s3_endpoint,
    "fs.s3a.endpoint.region": s3_region,
    "fs.s3a.region": s3_region,
    "fs.s3a.path.style.access": "true",
    "fs.s3a.connection.ssl.enabled": ssl,
    "fs.s3a.access.key": s3_access,
    "fs.s3a.secret.key": s3_secret,
    "fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
}.items():
    hc.set(k, v)

props = jvm.java.util.HashMap()
for k, v in {
    "warehouse": warehouse,
    "uri": catalog_uri,
    "io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
    "rest.auth.type": "oauth2",
    # Iceberg's OAuth2Manager reads OAuth2Properties.TOKEN, the bare key "token".
    "token": token,
    "s3.endpoint": s3_endpoint,
    "s3.path-style-access": "true",
    "s3.access-key-id": s3_access,
    "s3.secret-access-key": s3_secret,
    "client.region": s3_region,
    "header.X-Iceberg-Access-Delegation": "vended-credentials",
}.items():
    props.put(k, v)

catalog = jvm.org.apache.iceberg.rest.RESTCatalog()
catalog.initialize(warehouse, props)

def jmap(jm):
    out = {}
    it = jm.entrySet().iterator()
    while it.hasNext():
        e = it.next()
        out[str(e.getKey())] = str(e.getValue())
    return out

def jprops(p):
    out = {}
    it = p.keySet().iterator()
    while it.hasNext():
        k = str(it.next())
        out[k] = str(p.get(k))
    return out

def summarize_table(table):
    snaps = []
    it = table.snapshots().iterator()
    while it.hasNext():
        s = it.next()
        snaps.append({
            "id": str(s.snapshotId()),
            "sequenceNumber": str(s.sequenceNumber()),
            "timestampMillis": str(s.timestampMillis()),
            "summary": jmap(s.summary()),
        })
    refs = {}
    it2 = table.refs().entrySet().iterator()
    while it2.hasNext():
        e = it2.next()
        ref = e.getValue()
        refs[str(e.getKey())] = {
            "snapshotId": str(ref.snapshotId()),
            "type": str(ref.type()),
        }
    p = jprops(table.properties())
    return {
        "identifier": str(table),
        "location": str(table.location()),
        "properties": {
            "snapshot_source": p.get("snapshot_source"),
            "original_location": p.get("original_location"),
            "schema.name-mapping.default": p.get("schema.name-mapping.default"),
            "all_keys": sorted(p.keys()),
        },
        "snapshots": snaps,
        "refs": refs,
    }

def err_text(e):
    je = getattr(e, "java_exception", None)
    if je is not None:
        try:
            return je.getClass().getName() + ": " + str(je.getMessage())
        except Exception:
            return str(je)
    return type(e).__name__ + ": " + str(e)

result = {"namespace": ns, "spark_version": spark.version, "tables": {}, "errors": {},
          "licences": jar_licences,
          "jars_sha256_verified": jar_sha_verified,
          "jars_sha256_total": jar_sha_total}
provider = jvm.org.apache.iceberg.delta.DeltaLakeToIcebergMigrationActionsProvider.defaultActions()
for name in ["three_versions", "column_mapping", "deletion_vectors", "liquid_clustering"]:
    loc = prefix + "/" + name
    tid = jvm.org.apache.iceberg.catalog.TableIdentifier.parse(ns + "." + name)
    try:
        target_loc = prefix + "/iceberg/" + name
        action = provider.snapshotDeltaLakeTable(loc)
        action = getattr(action, "as")(tid)
        action = action.tableLocation(target_loc)
        action = action.icebergCatalog(catalog)
        action = action.deltaLakeConfiguration(hc)
        res = action.execute()
        info = {"imported_files_count": str(res.snapshotDataFilesCount())}
        table = catalog.loadTable(tid)
        info.update(summarize_table(table))
        result["tables"][name] = info
    except Exception as e:
        result["errors"][name] = err_text(e)
        traceback.print_exc()

print("RESULT_JSON: " + json.dumps(result, sort_keys=True))
PY

cat > "$tmp/delta.properties" <<'PROPS'
connector.name=delta_lake
hive.metastore.uri=thrift://hive.@@SCRATCH_NS@@.svc.cluster.local:9083
fs.s3.enabled=true
s3.endpoint=${ENV:S3_ENDPOINT}
s3.region=${ENV:S3_REGION}
s3.path-style-access=true
s3.aws-access-key=${ENV:S3_ACCESS_KEY}
s3.aws-secret-key=${ENV:S3_SECRET_KEY}
delta.register-table-procedure.enabled=true
delta.security=read_only
PROPS

cat > "$tmp/warehouse.properties" <<'PROPS'
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://lakekeeper.@@NS@@.svc.cluster.local:8181/catalog
iceberg.rest-catalog.warehouse=@@WAREHOUSE@@
iceberg.rest-catalog.vended-credentials-enabled=false
iceberg.rest-catalog.security=OAUTH2
iceberg.rest-catalog.oauth2.token=${ENV:CATALOG_TOKEN}
fs.s3.enabled=true
s3.endpoint=${ENV:S3_ENDPOINT}
s3.region=${ENV:S3_REGION}
s3.path-style-access=true
s3.aws-access-key=${ENV:S3_ACCESS_KEY}
s3.aws-secret-key=${ENV:S3_SECRET_KEY}
s3.max-connections=16
iceberg.split-manager-threads=4
iceberg.metadata.parallelism=2
PROPS

python3 - "$tmp" "$NS" "$SCRATCH_NS" "$WAREHOUSE" <<'PY'
import os, sys
tmp, ns, scratch, warehouse = sys.argv[1:5]
for name in ("delta.properties", "warehouse.properties"):
    p = os.path.join(tmp, name)
    t = open(p).read()
    t = t.replace("@@SCRATCH_NS@@", scratch).replace("@@NS@@", ns).replace("@@WAREHOUSE@@", warehouse)
    open(p, "w").write(t)
t = open(os.path.join(tmp, "warehouse.properties")).read()
t = t.replace("iceberg.rest-catalog.vended-credentials-enabled=false",
              "iceberg.rest-catalog.vended-credentials-enabled=true")
# Drop the static S3 fallback so the vended catalog measures vending alone.
t = "\n".join(line for line in t.splitlines()
              if not line.startswith(("s3.aws-access-key=", "s3.aws-secret-key="))) + "\n"
open(os.path.join(tmp, "warehouse_vended.properties"), "w").write(t)
PY

kubectl -n "$SCRATCH_NS" create configmap writer-src \
  --from-file=write_tables.py="$tmp/write_tables.py" >/dev/null
kubectl -n "$SCRATCH_NS" create configmap register-src \
  --from-file=register_tables.py="$tmp/register_tables.py" >/dev/null
kubectl -n "$SCRATCH_NS" create configmap snapshot-src \
  --from-file=snapshot.py="$tmp/snapshot.py" >/dev/null

cat > "$tmp/trino-config.properties" <<'PROPS'
coordinator=true
node-scheduler.include-coordinator=true
http-server.http.port=8080
discovery.uri=http://localhost:8080
query.max-memory=512MB
query.max-memory-per-node=384MB
memory.heap-headroom-per-node=192MB
query.max-execution-time=2m
query.max-run-time=5m
PROPS
cat > "$tmp/trino-node.properties" <<'PROPS'
node.environment=spike
node.data-dir=/data/trino
plugin.dir=/usr/lib/trino/plugin
PROPS
cat > "$tmp/trino-jvm.config" <<'PROPS'
-server
-Xmx768M
-XX:+UseG1GC
-XX:G1HeapRegionSize=32M
-XX:+ExplicitGCInvokesConcurrent
-XX:+ExitOnOutOfMemoryError
PROPS
cat > "$tmp/trino-log.properties" <<'PROPS'
io.trino=INFO
PROPS

kubectl -n "$SCRATCH_NS" create configmap trino-config \
  --from-file=config.properties="$tmp/trino-config.properties" \
  --from-file=node.properties="$tmp/trino-node.properties" \
  --from-file=jvm.config="$tmp/trino-jvm.config" \
  --from-file=log.properties="$tmp/trino-log.properties" >/dev/null
kubectl -n "$SCRATCH_NS" create configmap trino-catalogs \
  --from-file=delta.properties="$tmp/delta.properties" \
  --from-file=warehouse.properties="$tmp/warehouse.properties" \
  --from-file=warehouse_vended.properties="$tmp/warehouse_vended.properties" >/dev/null

python3 - "$SCRATCH_NS" "$HIVE_IMAGE" "$trino_image" "$tmp" <<'PY'
import json, os, sys
ns, hive_image, trino_image, tmp = sys.argv[1:5]

def labels(app):
    return {"app": app, "stardelt.io/spike": "delta-migration"}

hive = [
  {"apiVersion": "apps/v1", "kind": "Deployment",
   "metadata": {"name": "hive", "namespace": ns, "labels": labels("hive")},
   "spec": {
     "replicas": 1, "strategy": {"type": "Recreate"},
     "selector": {"matchLabels": {"app": "hive"}},
     "template": {
       "metadata": {"labels": labels("hive")},
       "spec": {
         "automountServiceAccountToken": False,
         "securityContext": {"runAsUser": 1000, "runAsGroup": 1000, "fsGroup": 1000,
                             "runAsNonRoot": True,
                             "seccompProfile": {"type": "RuntimeDefault"}},
         "containers": [{
           "name": "hive", "image": hive_image,
           "env": [{"name": "SERVICE_NAME", "value": "metastore"},
                   {"name": "DB_DRIVER", "value": "derby"}],
           "ports": [{"name": "thrift", "containerPort": 9083}],
           "readinessProbe": {"tcpSocket": {"port": 9083},
                              "initialDelaySeconds": 5, "periodSeconds": 3,
                              "failureThreshold": 60},
           "resources": {"requests": {"cpu": "200m", "memory": "512Mi"},
                         "limits": {"cpu": "1", "memory": "1536Mi"}},
           "securityContext": {"allowPrivilegeEscalation": False,
                               "capabilities": {"drop": ["ALL"]}},
           "volumeMounts": [{"name": "data", "mountPath": "/opt/hive/data"},
                            {"name": "tmp", "mountPath": "/tmp"}],
         }],
         "volumes": [{"name": "data", "emptyDir": {}},
                     {"name": "tmp", "emptyDir": {}}],
       }}},
  },
  {"apiVersion": "v1", "kind": "Service",
   "metadata": {"name": "hive", "namespace": ns, "labels": labels("hive")},
   "spec": {"selector": {"app": "hive"},
            "ports": [{"name": "thrift", "port": 9083, "targetPort": 9083}]}},
]
trino = [
  {"apiVersion": "apps/v1", "kind": "Deployment",
   "metadata": {"name": "trino", "namespace": ns, "labels": labels("trino")},
   "spec": {
     "replicas": 1, "strategy": {"type": "Recreate"},
     "selector": {"matchLabels": {"app": "trino"}},
     "template": {
       "metadata": {"labels": labels("trino")},
       "spec": {
         "automountServiceAccountToken": False,
         "imagePullSecrets": [{"name": "ghcr-creds"}],
         "securityContext": {"runAsUser": 1000, "runAsGroup": 1000, "fsGroup": 1000,
                             "runAsNonRoot": True,
                             "seccompProfile": {"type": "RuntimeDefault"}},
         "containers": [{
           "name": "trino", "image": trino_image,
           "envFrom": [{"secretRef": {"name": "spike-env"}}],
           "ports": [{"name": "http", "containerPort": 8080}],
           "readinessProbe": {"httpGet": {"path": "/v1/info", "port": 8080, "scheme": "HTTP"},
                              "initialDelaySeconds": 10, "periodSeconds": 3,
                              "failureThreshold": 80},
           "resources": {"requests": {"cpu": "200m", "memory": "512Mi"},
                         "limits": {"cpu": "1", "memory": "1536Mi"}},
           "securityContext": {"allowPrivilegeEscalation": False,
                               "capabilities": {"drop": ["ALL"]}},
           "volumeMounts": [
             {"name": "config", "mountPath": "/etc/trino/config.properties",
              "subPath": "config.properties", "readOnly": True},
             {"name": "config", "mountPath": "/etc/trino/node.properties",
              "subPath": "node.properties", "readOnly": True},
             {"name": "config", "mountPath": "/etc/trino/jvm.config",
              "subPath": "jvm.config", "readOnly": True},
             {"name": "config", "mountPath": "/etc/trino/log.properties",
              "subPath": "log.properties", "readOnly": True},
             {"name": "catalogs", "mountPath": "/etc/trino/catalog", "readOnly": True},
             {"name": "data", "mountPath": "/data"},
           ],
         }],
         "volumes": [{"name": "config", "configMap": {"name": "trino-config"}},
                     {"name": "catalogs", "configMap": {"name": "trino-catalogs"}},
                     {"name": "data", "emptyDir": {}}],
       }}},
  },
  {"apiVersion": "v1", "kind": "Service",
   "metadata": {"name": "trino", "namespace": ns, "labels": labels("trino")},
   "spec": {"selector": {"app": "trino"},
            "ports": [{"name": "http", "port": 8080, "targetPort": 8080}]}},
]
for name, objs in (("hive", hive), ("trino", trino)):
    for idx, obj in enumerate(objs):
        json.dump(obj, open(os.path.join(tmp, "%s-%d.json" % (name, idx)), "w"))
PY

for f in "$tmp"/hive-*.json; do
  kubectl -n "$SCRATCH_NS" create -f "$f" >/dev/null
done
wait_deploy hive || die "Hive 3.1.3 metastore did not become ready"
log "Hive 3.1.3 metastore ready"
for f in "$tmp"/trino-*.json; do
  kubectl -n "$SCRATCH_NS" create -f "$f" >/dev/null
done
wait_deploy trino || die "throwaway Trino $trino_version did not become ready"
TRINO_DEPLOYED=yes
log "throwaway Trino $trino_version ready"

# ---------------------------------------------------------------------------
# 5. Spark writer, metastore registration and iceberg-delta-lake snapshot pods.
#    All jars are fetched from Maven Central into the pod emptyDir and SHA-256
#    verified; no jar is added to a product image.
# ---------------------------------------------------------------------------
python3 - "$NS" "$SCRATCH_NS" "$S3_BUCKET" "$SCRATCH_PREFIX" "$ICEBERG_NS" \
  "$WAREHOUSE" "$spark_image" "$tmp" <<'PY'
import json, os, sys
ns, scratch, bucket, prefix, iceberg_ns, warehouse, spark_image, tmp = sys.argv[1:9]
run_prefix = "s3://%s/%s" % (bucket, prefix.rstrip("/"))
hms_uri = "thrift://hive.%s.svc.cluster.local:9083" % scratch
catalog_uri = "http://lakekeeper.%s.svc.cluster.local:8181/catalog" % ns
hive_warehouse = run_prefix + "/hive-warehouse"

delta_jars = """
fetch delta-spark_2.13/4.3.1/delta-spark_2.13-4.3.1.jar ebf35a4383f0a653c3ee3c7882c0edcac2f846be31ac61af4b96ccfaaf36c171
fetch delta-storage/4.3.1/delta-storage-4.3.1.jar 577c12c7e371be4c041714fb48e88ad86e3c3512beea2bdaffbe7a4debf79718
fetch delta-kernel-api/4.3.1/delta-kernel-api-4.3.1.jar b081b818d6f5686c7d6406588af72c9f8baf6765a41ada8197364aef90a260e8
fetch delta-kernel-defaults/4.3.1/delta-kernel-defaults-4.3.1.jar 27471cca7dd7a36289af2c8d52d2babb37e9e5a13cdaaea76730120f4c72e62f
fetch delta-kernel-unitycatalog/4.3.1/delta-kernel-unitycatalog-4.3.1.jar a288342b7e53da34a608a1a227c8109aa4681fcb582da499ed19347f2193362b
""".strip("\n")

writer_shell = r'''
set -euo pipefail
mkdir -p /work/jars /work/poms /work/tmp /work/conf
cd /work
base=https://repo1.maven.org/maven2/io/delta
sha_ok=0
sha_total=0
fetch() {
  local path="$1" sum="$2"
  local name="$(basename "$path")"
  sha_total=$((sha_total + 1))
  echo "fetching $name"
  curl -fsSL --retry 3 "$base/$path" -o "/work/jars/$name"
  if echo "$sum  /work/jars/$name" | sha256sum -c - >/dev/null; then
    sha_ok=$((sha_ok + 1))
  else
    echo "sha256 mismatch for $name" >&2
    exit 1
  fi
  curl -fsSL --retry 3 "$base/${path%.jar}.pom" -o "/work/poms/$name.pom"
}
@@DELTA_JARS@@
if [ "$sha_total" -eq 0 ] || [ "$sha_ok" -ne "$sha_total" ]; then
  echo "jar SHA-256 verification incomplete: $sha_ok/$sha_total" >&2
  exit 1
fi
export JARS_SHA256_VERIFIED="$sha_ok" JARS_SHA256_TOTAL="$sha_total"
python3 - /work/poms /work/licences.json <<'PYLIC'
import json, os, re, sys
poms, out = sys.argv[1:3]
res = {}
for name in sorted(os.listdir(poms)):
    if not name.endswith(".pom"):
        continue
    text = open(os.path.join(poms, name), errors="replace").read()
    names = []
    for block in re.findall(r"(?is)<licenses>(.*?)</licenses>", text):
        names.extend(
            re.sub(r"\s+", " ", n).strip()
            for n in re.findall(
                r"(?is)<license>.*?<name>\s*(.*?)\s*</name>", block))
    res[name[:-4]] = [n for n in names if n] or ["unknown"]
json.dump(res, open(out, "w"), sort_keys=True)
PYLIC
cp /opt/spark/conf/log4j2.properties /work/conf/ 2>/dev/null || true
ssl=false
case "$S3_ENDPOINT" in https://*) ssl=true ;; esac
cat > /work/conf/spark-defaults.conf <<CONF
spark.master local[2]
spark.driver.memory 1g
spark.sql.extensions io.delta.sql.DeltaSparkSessionExtension
spark.sql.catalog.spark_catalog org.apache.spark.sql.delta.catalog.DeltaCatalog
spark.hadoop.fs.s3.impl org.apache.hadoop.fs.s3a.S3AFileSystem
spark.hadoop.fs.s3a.impl org.apache.hadoop.fs.s3a.S3AFileSystem
spark.hadoop.fs.s3a.endpoint ${S3_ENDPOINT}
spark.hadoop.fs.s3a.endpoint.region ${S3_REGION}
spark.hadoop.fs.s3a.region ${S3_REGION}
spark.hadoop.fs.s3a.path.style.access true
spark.hadoop.fs.s3a.connection.ssl.enabled ${ssl}
spark.hadoop.fs.s3a.access.key ${S3_ACCESS_KEY}
spark.hadoop.fs.s3a.secret.key ${S3_SECRET_KEY}
spark.hadoop.fs.s3a.aws.credentials.provider org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider
spark.log.level ERROR
CONF
chmod 600 /work/conf/spark-defaults.conf
export SPARK_CONF_DIR=/work/conf
export PYSPARK_PYTHON=python3
export TMPDIR=/work/tmp
jars=$(ls /work/jars/*.jar | paste -sd, -)
cp /src/write_tables.py /work/write_tables.py
/opt/spark/bin/spark-submit --jars "$jars" /work/write_tables.py
'''.replace("@@DELTA_JARS@@", delta_jars)

register_shell = r'''
set -euo pipefail
mkdir -p /work/jars /work/poms /work/tmp /work/conf
cd /work
base=https://repo1.maven.org/maven2/io/delta
sha_ok=0
sha_total=0
fetch() {
  local path="$1" sum="$2"
  local name="$(basename "$path")"
  sha_total=$((sha_total + 1))
  curl -fsSL --retry 3 "$base/$path" -o "/work/jars/$name"
  if echo "$sum  /work/jars/$name" | sha256sum -c - >/dev/null; then
    sha_ok=$((sha_ok + 1))
  else
    echo "sha256 mismatch for $name" >&2
    exit 1
  fi
  curl -fsSL --retry 3 "$base/${path%.jar}.pom" -o "/work/poms/$name.pom"
}
@@DELTA_JARS@@
if [ "$sha_total" -eq 0 ] || [ "$sha_ok" -ne "$sha_total" ]; then
  echo "jar SHA-256 verification incomplete: $sha_ok/$sha_total" >&2
  exit 1
fi
export JARS_SHA256_VERIFIED="$sha_ok" JARS_SHA256_TOTAL="$sha_total"
python3 - /work/poms /work/licences.json <<'PYLIC'
import json, os, re, sys
poms, out = sys.argv[1:3]
res = {}
for name in sorted(os.listdir(poms)):
    if not name.endswith(".pom"):
        continue
    text = open(os.path.join(poms, name), errors="replace").read()
    names = []
    for block in re.findall(r"(?is)<licenses>(.*?)</licenses>", text):
        names.extend(
            re.sub(r"\s+", " ", n).strip()
            for n in re.findall(
                r"(?is)<license>.*?<name>\s*(.*?)\s*</name>", block))
    res[name[:-4]] = [n for n in names if n] or ["unknown"]
json.dump(res, open(out, "w"), sort_keys=True)
PYLIC
ssl=false
case "$S3_ENDPOINT" in https://*) ssl=true ;; esac
cat > /work/conf/spark-defaults.conf <<CONF
spark.master local[2]
spark.driver.memory 1g
spark.hadoop.fs.s3.impl org.apache.hadoop.fs.s3a.S3AFileSystem
spark.hadoop.fs.s3a.impl org.apache.hadoop.fs.s3a.S3AFileSystem
spark.hadoop.fs.s3a.endpoint ${S3_ENDPOINT}
spark.hadoop.fs.s3a.endpoint.region ${S3_REGION}
spark.hadoop.fs.s3a.region ${S3_REGION}
spark.hadoop.fs.s3a.path.style.access true
spark.hadoop.fs.s3a.connection.ssl.enabled ${ssl}
spark.hadoop.fs.s3a.access.key ${S3_ACCESS_KEY}
spark.hadoop.fs.s3a.secret.key ${S3_SECRET_KEY}
spark.hadoop.fs.s3a.aws.credentials.provider org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider
spark.log.level ERROR
CONF
chmod 600 /work/conf/spark-defaults.conf
export SPARK_CONF_DIR=/work/conf
export PYSPARK_PYTHON=python3
export TMPDIR=/work/tmp
jars=$(ls /work/jars/*.jar | paste -sd, -)
cp /src/register_tables.py /work/register_tables.py
/opt/spark/bin/spark-submit --jars "$jars" /work/register_tables.py
'''.replace("@@DELTA_JARS@@", delta_jars)

snapshot_shell = r'''
set -euo pipefail
mkdir -p /work/jars /work/poms /work/tmp /work/conf
cd /work
sha_ok=0
sha_total=0
fetch() {
  local url="$1" sum="$2" name="$3"
  sha_total=$((sha_total + 1))
  curl -fsSL --retry 3 "$url" -o "/work/jars/$name"
  printf '%s  %s\n' "$sum" "/work/jars/$name" > "/work/jars/$name.sha256"
  if sha256sum -c "/work/jars/$name.sha256" >/dev/null; then
    sha_ok=$((sha_ok + 1))
  else
    echo "sha256 mismatch for $name" >&2
    exit 1
  fi
  curl -fsSL --retry 3 "${url%.jar}.pom" -o "/work/poms/$name.pom"
}
m=https://repo1.maven.org/maven2
fetch $m/org/apache/iceberg/iceberg-delta-lake/1.12.0/iceberg-delta-lake-1.12.0.jar df33932fdb173092abe8602424e1075871f2ebe99da7bbeacd3bd3a7c5371f57 iceberg-delta-lake-1.12.0.jar
fetch $m/io/delta/delta-standalone_2.13/0.6.0/delta-standalone_2.13-0.6.0.jar bd7cecf2d785afabbe7a457744dd26f4ecfbd6ca388fb001c8d2da3d0ea09af5 delta-standalone_2.13-0.6.0.jar
fetch $m/io/delta/delta-storage/2.2.0/delta-storage-2.2.0.jar 00a0767a5af5731c29f3b4be44b0435a76719a204127d4055a55fa5d4cd51c64 delta-storage-2.2.0.jar
fetch $m/org/scala-lang/modules/scala-collection-compat_2.13/2.4.3/scala-collection-compat_2.13-2.4.3.jar 7f71f1404ce6b54b2f854b0f6c5a5e06c0d915043e44b697a25adf2da573a09e scala-collection-compat_2.13-2.4.3.jar
fetch $m/com/chuusai/shapeless_2.13/2.3.4/shapeless_2.13-2.3.4.jar f964a956c56eb4f26dc1bc04deb6e82507aa6895973a988725e20385baac0d75 shapeless_2.13-2.3.4.jar
fetch $m/org/scala-lang/modules/scala-parallel-collections_2.13/1.0.4/scala-parallel-collections_2.13-1.0.4.jar 68f266c4fa37cb20a76e905ad940e241190ce288b7e4a9877f1dd1261cd1a9a7 scala-parallel-collections_2.13-1.0.4.jar
if [ "$sha_total" -eq 0 ] || [ "$sha_ok" -ne "$sha_total" ]; then
  echo "jar SHA-256 verification incomplete: $sha_ok/$sha_total" >&2
  exit 1
fi
export JARS_SHA256_VERIFIED="$sha_ok" JARS_SHA256_TOTAL="$sha_total"
python3 - /work/poms /work/licences.json <<'PYLIC'
import json, os, re, sys
poms, out = sys.argv[1:3]
res = {}
for name in sorted(os.listdir(poms)):
    if not name.endswith(".pom"):
        continue
    text = open(os.path.join(poms, name), errors="replace").read()
    names = []
    for block in re.findall(r"(?is)<licenses>(.*?)</licenses>", text):
        names.extend(
            re.sub(r"\s+", " ", n).strip()
            for n in re.findall(
                r"(?is)<license>.*?<name>\s*(.*?)\s*</name>", block))
    res[name[:-4]] = [n for n in names if n] or ["unknown"]
json.dump(res, open(out, "w"), sort_keys=True)
PYLIC
cat > /work/conf/spark-defaults.conf <<CONF
spark.master local[2]
spark.driver.memory 1g
spark.log.level ERROR
CONF
chmod 600 /work/conf/spark-defaults.conf
export SPARK_CONF_DIR=/work/conf
export PYSPARK_PYTHON=python3
export TMPDIR=/work/tmp
jars=$(ls /work/jars/*.jar | paste -sd, -)
cp /src/snapshot.py /work/snapshot.py
/opt/spark/bin/spark-submit --jars "$jars" /work/snapshot.py
'''

def secret_env(name, key):
    return {"name": name, "valueFrom": {"secretKeyRef": {"name": "spike-env", "key": key}}}

def pod(name, shell, env, src_cm, display_name):
    return {
      "apiVersion": "v1", "kind": "Pod",
      "metadata": {"name": name, "namespace": scratch,
                   "labels": {"app": display_name, "stardelt.io/spike": "delta-migration"}},
      "spec": {
        "restartPolicy": "Never", "automountServiceAccountToken": False,
        "imagePullSecrets": [{"name": "ghcr-creds"}],
        "securityContext": {"runAsUser": 185, "runAsGroup": 185, "fsGroup": 185,
                            "runAsNonRoot": True,
                            "seccompProfile": {"type": "RuntimeDefault"}},
        "containers": [{
          "name": display_name, "image": spark_image,
          "env": env + [{"name": "HOME", "value": "/work"}],
          "command": ["bash", "-c"], "args": [shell],
          "securityContext": {"allowPrivilegeEscalation": False,
                              "capabilities": {"drop": ["ALL"]}},
          "resources": {"requests": {"cpu": "250m", "memory": "512Mi"},
                        "limits": {"cpu": "2", "memory": "2Gi"}},
          "volumeMounts": [{"name": "work", "mountPath": "/work"},
                           {"name": "src", "mountPath": "/src", "readOnly": True}],
        }],
        "volumes": [{"name": "work", "emptyDir": {}},
                    {"name": "src", "configMap": {"name": src_cm}}],
      },
    }

common_s3 = [
    secret_env("S3_ACCESS_KEY", "S3_ACCESS_KEY"),
    secret_env("S3_SECRET_KEY", "S3_SECRET_KEY"),
    secret_env("S3_ENDPOINT", "S3_ENDPOINT"),
    secret_env("S3_REGION", "S3_REGION"),
]
writer = pod("writer", writer_shell, [
    {"name": "RUN_PREFIX", "value": run_prefix},
] + common_s3, "writer-src", "writer")
register = pod("register", register_shell, [
    {"name": "RUN_PREFIX", "value": run_prefix},
    {"name": "HMS_URI", "value": hms_uri},
    {"name": "HIVE_WAREHOUSE", "value": hive_warehouse},
] + common_s3, "register-src", "register")
snapshot = pod("snapshot", snapshot_shell, [
    {"name": "RUN_PREFIX", "value": run_prefix},
    {"name": "ICEBERG_NS", "value": iceberg_ns},
    {"name": "WAREHOUSE", "value": warehouse},
    {"name": "CATALOG_URI", "value": catalog_uri},
    secret_env("CATALOG_TOKEN", "CATALOG_TOKEN"),
] + common_s3, "snapshot-src", "snapshot")
for name, obj in (("writer", writer), ("register", register), ("snapshot", snapshot)):
    json.dump(obj, open(os.path.join(tmp, name + "-pod.json"), "w"))
PY

ensure_catalog_token_fresh "Delta writer pod" "$((POD_TIMEOUT + TOKEN_SAFETY_MARGIN))" no \
  || die "catalog token refresh before Delta writer pod failed"
kubectl -n "$SCRATCH_NS" create -f "$tmp/writer-pod.json" >/dev/null
pod_result writer "$tmp/writer-result.json" || die "Delta writer pod failed"
if ! jq -e '.tables.three_versions != null' "$tmp/writer-result.json" >/dev/null; then
  die "Delta writer did not build three_versions: $(jq -c '.errors' "$tmp/writer-result.json")"
fi
log "Delta writer built three_versions ($(jq -r '(.errors // {}) | length' "$tmp/writer-result.json") feature-table error(s)) under s3://$S3_BUCKET/$SCRATCH_PREFIX"

ensure_catalog_token_fresh "Delta metastore registration pod" "$((POD_TIMEOUT + TOKEN_SAFETY_MARGIN))" no \
  || die "catalog token refresh before Delta metastore registration pod failed"
kubectl -n "$SCRATCH_NS" create -f "$tmp/register-pod.json" >/dev/null
pod_result register "$tmp/register-result.json" || die "Delta metastore registration pod failed"
if ! jq -e '.registered.three_versions != null' "$tmp/register-result.json" >/dev/null; then
  die "Delta metastore registration did not register three_versions: $(jq -c '.errors' "$tmp/register-result.json")"
fi
log "registered three_versions and $(jq -r '(.registered | length) - 1' "$tmp/register-result.json") feature table(s) in throwaway Hive metastore"

ensure_catalog_token_fresh "iceberg-delta-lake snapshot pod" "$((POD_TIMEOUT + TOKEN_SAFETY_MARGIN))" no \
  || die "catalog token refresh before iceberg-delta-lake snapshot pod failed"
kubectl -n "$SCRATCH_NS" create -f "$tmp/snapshot-pod.json" >/dev/null
pod_result snapshot "$tmp/snapshot-result.json" || die "iceberg-delta-lake snapshot pod failed"
if ! jq -e '.tables.three_versions != null' "$tmp/snapshot-result.json" >/dev/null; then
  die "snapshot did not produce three_versions: $(jq -c '.errors' "$tmp/snapshot-result.json")"
fi
log "iceberg-delta-lake snapshot pod finished"

# ---------------------------------------------------------------------------
# 6. Query the throwaway Trino coordinator over one HTTP connection per query.
#    Outputs JSON only; credentials stay in pod/Secret environment, never argv.
# ---------------------------------------------------------------------------
cat > "$tmp/trino_client.py" <<'PY'
#!/usr/bin/env python3
import http.client, json, os, sys, time, urllib.parse

PORT = int(os.environ["TRINO_PORT"])
TIMEOUT = float(os.environ.get("QUERY_TIMEOUT", "180"))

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

def timeout_error():
    return {"errorName": "CLIENT_TIMEOUT", "errorType": "CLIENT",
            "errorCode": None, "message": "client timeout %ss" % TIMEOUT,
            "causes": []}

class Client:
    def query(self, item):
        sql = item["sql"]
        user = item.get("user") or "spike"
        t0 = time.time()
        deadline = t0 + TIMEOUT
        cols, rows, err = [], [], None
        data = {}
        conn = http.client.HTTPConnection("127.0.0.1", PORT, timeout=TIMEOUT)
        def arm():
            rem = deadline - time.time()
            if rem <= 0:
                return False
            conn.timeout = max(0.1, rem)
            if conn.sock is not None:
                conn.sock.settimeout(conn.timeout)
            return True
        try:
            if not arm():
                raise TimeoutError("client timeout")
            conn.request("POST", "/v1/statement", body=sql.encode(),
                         headers={"X-Trino-User": user,
                                  "X-Trino-Source": "spike-delta-migration",
                                  "Content-Type": "text/plain"})
            if not arm():
                raise TimeoutError("client timeout")
            r = conn.getresponse()
            data = json.loads(r.read())
            while True:
                if time.time() > deadline:
                    err = timeout_error()
                    break
                if data.get("error"):
                    err = format_error(data["error"])
                    break
                if data.get("columns") and not cols:
                    cols = [c["name"] for c in data["columns"]]
                rows.extend(data.get("data") or [])
                if data.get("nextUri"):
                    if not arm():
                        raise TimeoutError("client timeout")
                    u = urllib.parse.urlsplit(data["nextUri"])
                    path = u.path + ("?" + u.query if u.query else "")
                    conn.request("GET", path, headers={"X-Trino-User": user})
                    if not arm():
                        raise TimeoutError("client timeout")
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
        except TimeoutError:
            return {"label": item.get("label"), "sql": sql, "user": user,
                    "columns": cols, "rows": rows,
                    "error": timeout_error(),
                    "wall_s": round(time.time() - t0, 3),
                    "server_elapsed_ms": None, "state": None}
        except Exception as exc:
            error = timeout_error() if time.time() >= deadline else {
                "errorName": "CLIENT_ERROR", "errorType": "CLIENT",
                "errorCode": None,
                "message": type(exc).__name__ + ": " + str(exc),
                "causes": []}
            return {"label": item.get("label"), "sql": sql, "user": user,
                    "columns": cols, "rows": rows,
                    "error": error,
                    "wall_s": round(time.time() - t0, 3),
                    "server_elapsed_ms": None, "state": None}
        finally:
            conn.close()

def main():
    requests = json.load(sys.stdin)
    c = Client()
    out = []
    for r in requests:
        out.append(c.query(r))
    print(json.dumps(out, ensure_ascii=False))

if __name__ == "__main__":
    main()
PY

trino_pf_start || die "port-forward to trino:8080 did not open"
wait_trino_ready "$TRINO_PORT" || die "throwaway Trino did not answer /v1/info"
log "Trino HTTP endpoint at 127.0.0.1:$TRINO_PORT"

S3_PREFIX_URI="s3://$S3_BUCKET/${SCRATCH_PREFIX%/}"

python3 - "$ICEBERG_NS" "$S3_PREFIX_URI" "$tmp/qa-request.json" <<'PY'
import json, sys
ns, src, out = sys.argv[1:4]
req = [
  {"label": "d1_show", "sql": "SHOW TABLES FROM delta.default"},
  {"label": "d1_latest", "sql": "SELECT id, name FROM delta.default.three_versions ORDER BY id"},
  {"label": "d1_v1", "sql": "SELECT id, name FROM delta.default.three_versions FOR VERSION AS OF 1 ORDER BY id"},
  {"label": "d2_insert", "sql": "INSERT INTO delta.default.three_versions VALUES (4, 'spike')"},
  {"label": "d2_create", "sql": "CREATE TABLE delta.default.spike_new (id BIGINT)"},
  {"label": "d2_delete", "sql": "DELETE FROM delta.default.three_versions WHERE id = 1"},
  {"label": "d2_register", "sql": "CALL delta.system.register_table(schema_name => 'default', table_name => 'spike_reg', table_location => '%s/three_versions')" % src},
  {"label": "d3_deletion_vectors", "sql": "SELECT id, name FROM delta.default.deletion_vectors ORDER BY id"},
  {"label": "d3_column_mapping", "sql": "SELECT id, label FROM delta.default.column_mapping ORDER BY id"},
  {"label": "d3_liquid_clustering", "sql": "SELECT id, name FROM delta.default.liquid_clustering ORDER BY id"},
  {"label": "d5_show", "sql": "SHOW TABLES FROM warehouse.%s" % ns},
  {"label": "d5_latest", "sql": "SELECT id, name FROM warehouse.%s.three_versions ORDER BY id" % ns},
  {"label": "d5_snapshots", "sql": "SELECT snapshot_id, committed_at FROM warehouse.%s.\"three_versions$snapshots\" ORDER BY committed_at ASC" % ns},
  {"label": "d5_history", "sql": "SELECT * FROM warehouse.%s.\"three_versions$history\"" % ns},
  {"label": "d5_vended_latest", "sql": "SELECT id, name FROM warehouse_vended.%s.three_versions ORDER BY id" % ns},
]
json.dump(req, open(out, "w"))
PY

run_trino_phase qa "$tmp/qa-request.json" "$tmp/qa.json" \
  || die "Trino query client failed"

# Pick the earliest imported snapshot for the time-travel measurement.
python3 - "$tmp/qa.json" "$tmp/qb-request.json" <<'PY'
import json, sys
arr = json.load(open(sys.argv[1]))
snap = next((r for r in arr if r.get("label") == "d5_snapshots"), None)
req = []
if snap and not snap.get("error"):
    cols = snap.get("columns") or []
    rows = snap.get("rows") or []
    idx = next((i for i, c in enumerate(cols) if "snapshot_id" in c.lower()), None)
    if idx is not None and rows:
        sid = str(rows[0][idx])
        if sid.isdigit():
            ns = next((r["sql"].split("warehouse.")[1].split(".")[0]
                       for r in arr if r.get("label") == "d5_latest" and "warehouse." in r.get("sql", "")), None)
            if ns:
                req = [{"label": "d5_time_travel",
                        "sql": "SELECT id, name FROM warehouse.%s.three_versions FOR VERSION AS OF %s ORDER BY id" % (ns, sid)}]
json.dump(req, open(sys.argv[2], "w"))
PY
run_trino_phase qb "$tmp/qb-request.json" "$tmp/qb.json" \
  || die "Trino time-travel query client failed"

S3_BEFORE="$(s3_cmd version "${SCRATCH_PREFIX}/three_versions/" 2>"$tmp/s3-before.err")" \
  || die "cannot inspect source Delta log version before D6: $(cat "$tmp/s3-before.err")"

python3 - "$ICEBERG_NS" "$tmp/qc-request.json" <<'PY'
import json, sys
ns, out = sys.argv[1:3]
req = [
  {"label": "d6_insert", "sql": "INSERT INTO warehouse.%s.three_versions VALUES (4, 'delta')" % ns},
  {"label": "d6_iceberg_latest", "sql": "SELECT id, name FROM warehouse.%s.three_versions ORDER BY id" % ns},
  {"label": "d6_delta_latest", "sql": "SELECT id, name FROM delta.default.three_versions ORDER BY id"},
]
json.dump(req, open(out, "w"))
PY
run_trino_phase qc "$tmp/qc-request.json" "$tmp/qc.json" \
  || die "Trino post-insert query client failed"
S3_AFTER="$(s3_cmd version "${SCRATCH_PREFIX}/three_versions/" 2>"$tmp/s3-after.err")" \
  || die "cannot inspect source Delta log version after D6: $(cat "$tmp/s3-after.err")"
printf '%s\n' "$S3_BEFORE" > "$tmp/s3-before.txt"
printf '%s\n' "$S3_AFTER" > "$tmp/s3-after.txt"

# Expiry runs only after time travel and D6, so a successful expiry cannot hide the
# snapshots or files they measure. The vended-credentials read ran earlier in qa,
# before any expiry attempt could alter the table.
python3 - "$ICEBERG_NS" "$tmp/qd-request.json" <<'PY'
import json, sys
ns, out = sys.argv[1:3]
req = [
  {"label": "d5_snapshots_before_expire", "sql": "SELECT snapshot_id FROM warehouse.%s.\"three_versions$snapshots\"" % ns},
  {"label": "d5_expire_call", "sql": "CALL warehouse.system.expire_snapshots(schema_name => '%s', table_name => 'three_versions', retain_last => 1)" % ns},
  {"label": "d5_expire_zero", "sql": "ALTER TABLE warehouse.%s.three_versions EXECUTE expire_snapshots(retention_threshold => '0s')" % ns},
  {"label": "d5_expire_retain", "sql": "ALTER TABLE warehouse.%s.three_versions EXECUTE expire_snapshots(retain_last => 1)" % ns},
  {"label": "d5_snapshots_after", "sql": "SELECT snapshot_id FROM warehouse.%s.\"three_versions$snapshots\"" % ns},
]
json.dump(req, open(out, "w"))
PY
run_trino_phase qd "$tmp/qd-request.json" "$tmp/qd.json" \
  || die "Trino final query client failed"

# ---------------------------------------------------------------------------
# 7. Turn the measured JSON into one D line per question (stdout only after
#    cleanup has been verified); errors are normalized to one line.
# ---------------------------------------------------------------------------
python3 - "$tmp" "$trino_version" "$spark_version" "$SCRIPT_PATH" <<'PY'
import json, os, re, sys

tmp, trino_version, spark_pin, script_path = sys.argv[1:5]

def load(name):
    return json.load(open(os.path.join(tmp, name)))

def by_label(arr):
    return {r.get("label"): r for r in arr}

writer = load("writer-result.json")
register = load("register-result.json")
snapshot = load("snapshot-result.json")
qa = by_label(load("qa.json"))
qb = by_label(load("qb.json"))
qc = by_label(load("qc.json"))
qd = by_label(load("qd.json"))

sys.path.insert(0, tmp)
import redact as redactor

secret_words = redactor.secret_words(tmp)

def redact(s):
    return redactor.redact_text(s, secret_words)

def one_line(s):
    return " ".join(str(s).split())

def err_text(r):
    if not r or not r.get("error"):
        return None
    e = r["error"]
    parts = ["%s: %s" % (e.get("errorName") or "ERROR", e.get("message") or "")]
    causes = e.get("causes")
    if isinstance(causes, list):
        cleaned = [one_line(c) for c in causes
                   if isinstance(c, str) and one_line(c)]
        if cleaned:
            parts.append("causes: " + " | ".join(cleaned))
    return one_line("; ".join(parts))

AUTH_TOKEN_RE = re.compile(
    r"(?i)invalid[ _-]?token|token[^.\n]{0,30}(?:expired|invalid)|"
    r"expired[ _-]?token|notauthorizedexception|unauthorized_client|"
    r"invalid_client|oauth2?[ _-]?(?:token|bearer)[^.\n]{0,40}(?:invalid|expired)|"
    r"(?:invalid|expired)[^.\n]{0,40}oauth2?(?:[ _-]?(?:token|bearer))?")
AUTH_STATUS_RE = re.compile(r"(?i)\b401\b|unauthori[sz]ed|unauthenticated")
AUTH_CATALOG_CONTEXT_RE = re.compile(
    r"(?i)lakekeeper|catalog/v1|rest[ _-]?catalog|restsessioncatalog|"
    r"restexception|notauthorizedexception|invalid_token|oauth2/token|/oauth/")

def auth_text_problem(text, vended_s3=False):
    if not isinstance(text, str):
        return False
    if AUTH_TOKEN_RE.search(text):
        return True
    if AUTH_STATUS_RE.search(text):
        if vended_s3 and not AUTH_CATALOG_CONTEXT_RE.search(text):
            return False
        return True
    return False

def auth_problem(label, value, vended_s3=False):
    if isinstance(value, str):
        return ("%s: %s" % (label, one_line(value))
                if auth_text_problem(value, vended_s3) else None)
    if isinstance(value, dict):
        name = value.get("errorName") or value.get("errorType") or "ERROR"
        parts = []
        for key in ("errorName", "errorType", "message"):
            v = value.get(key)
            if isinstance(v, str) and v:
                parts.append(v)
        causes = value.get("causes")
        if isinstance(causes, list):
            for c in causes:
                if isinstance(c, str) and c:
                    parts.append(c)
        matched = next((p for p in parts
                        if p != name and auth_text_problem(p, vended_s3)),
                       None)
        if matched is None:
            matched = next((p for p in parts
                            if auth_text_problem(p, vended_s3)), None)
        if matched is None:
            return None
        return "%s: %s: %s" % (label, name, one_line(matched))
    return None

def check_auth_failures():
    problems = []
    for label, obj in (("writer", writer), ("register", register),
                       ("snapshot", snapshot)):
        for key, err in (obj.get("errors") or {}).items():
            p = auth_problem("%s.%s" % (label, key), err)
            if p:
                problems.append(p)
    for label, batch in (("qa", qa), ("qb", qb), ("qc", qc), ("qd", qd)):
        for name, item in batch.items():
            err = item.get("error") if isinstance(item, dict) else None
            if err:
                p = auth_problem(
                    "%s.%s" % (label, name), err,
                    vended_s3=(label == "qa" and name == "d5_vended_latest"))
                if p:
                    problems.append(p)
    if problems:
        raise SystemExit(redact(
            "catalog authentication failed during measurement "
            "(setup error, not a finding): " + "; ".join(problems[:3])))

check_auth_failures()

def built_state(name):
    if name in (writer.get("tables") or {}):
        return None
    err = (writer.get("errors") or {}).get(name)
    return ("not_built(%s)" % one_line(err)) if err else "not_built"

def registered_state(name):
    state = built_state(name)
    if state:
        return state
    if name in (register.get("registered") or {}):
        return None
    err = (register.get("errors") or {}).get(name)
    return ("not_registered(%s)" % one_line(err)) if err else "not_registered"

def jmeta(v):
    return one_line(json.dumps(v, separators=(",", ":"), ensure_ascii=False))

def table_meta(name):
    info = (writer.get("tables") or {}).get(name)
    if not info:
        return ""
    p = info.get("protocol") or {}
    return (", protocol=%s,%s, reader_features=%s, writer_features=%s, "
            "configuration=%s, deletion_vector_in_log=%s, versions=%s" % (
                p.get("minReaderVersion"), p.get("minWriterVersion"),
                jmeta(p.get("readerFeatures") or []),
                jmeta(p.get("writerFeatures") or []),
                jmeta(info.get("configuration") or {}),
                "true" if info.get("deletionVectorInLog") else "false",
                jmeta(info.get("versions") or [])))

def registration_note(name):
    if name in (register.get("registered") or {}):
        return ""
    err = (register.get("errors") or {}).get(name)
    return ((", registration=not_registered(%s)" % one_line(err)) if err
            else ", registration=not_registered")

def rows_json(r):
    return json.dumps(r.get("rows") if r else None, separators=(",", ":"), ensure_ascii=False)

def snapshot_ids_from(r):
    if not r or r.get("error"):
        return None
    cols = r.get("columns") or []
    idx = next((i for i, c in enumerate(cols)
                if "snapshot_id" in str(c).lower()), 0)
    ids = []
    for row in r.get("rows") or []:
        if row and len(row) > idx:
            ids.append(str(row[idx]))
    return ids

def show_names(r):
    if not r or r.get("error"):
        return None
    out = []
    for row in r.get("rows") or []:
        if row:
            out.append(str(row[-1]))
    return sorted(out)

def trino_pairs(r):
    if not r or r.get("error"):
        return None
    out = []
    for row in r.get("rows") or []:
        if len(row) >= 2:
            out.append([row[0], row[1]])
    return out

def spark_pairs(rows):
    return [[x.get("id"), x.get("name")] for x in (rows or [])]

def outcome(r):
    if r is None:
        return "missing"
    e = err_text(r)
    if e:
        return e
    return "UNEXPECTED_SUCCESS(rows=%s)" % rows_json(r)

def d1():
    parts = []
    names = show_names(qa.get("d1_show"))
    if names is None:
        parts.append("show_tables=" + (err_text(qa.get("d1_show")) or "missing"))
    else:
        parts.append("tables=" + ",".join(names))
    for key, label in (("d1_latest", "latest"), ("d1_v1", "version_1")):
        r = qa.get(key)
        e = err_text(r)
        if e:
            parts.append("%s=refused(%s)" % (label, e))
        elif r is None:
            parts.append("%s=missing" % label)
        else:
            parts.append("%s=rows(%s)" % (label, rows_json(r)))
    return "D1: " + "; ".join(parts)

def d2():
    return "D2: insert=%s; create_table=%s; delete=%s; register_table=%s" % (
        outcome(qa.get("d2_insert")), outcome(qa.get("d2_create")),
        outcome(qa.get("d2_delete")), outcome(qa.get("d2_register")))

def d3():
    out = []
    for key, name in (("d3_column_mapping", "column_mapping"),
                      ("d3_deletion_vectors", "deletion_vectors"),
                      ("d3_liquid_clustering", "liquid_clustering")):
        meta = table_meta(name)
        state = registered_state(name)
        if state:
            out.append("%s=%s%s" % (name, state, meta))
            continue
        r = qa.get(key)
        e = err_text(r)
        if e:
            outcome = "refused(%s)" % e
        elif r is None:
            outcome = "missing"
        else:
            outcome = "read(columns=%s,rows=%s)" % (
                ",".join(r.get("columns") or []), rows_json(r))
        out.append("%s=%s%s" % (name, outcome, meta))
    return "D3: " + "; ".join(out)

def snap_status(name):
    state = built_state(name)
    if state:
        return state
    meta = table_meta(name)
    reg = registration_note(name)
    if name in snapshot.get("tables", {}):
        info = snapshot["tables"][name]
        props = info.get("properties") or {}
        return ("success(imported_files_count=%s, identifier=%s, location=%s, "
                "snapshot_source=%s, original_location=%s, "
                "schema.name-mapping.default=%s, snapshots=%d)%s%s" % (
                    info.get("imported_files_count"), one_line(info.get("identifier")),
                    one_line(info.get("location")),
                    one_line(props.get("snapshot_source")),
                    one_line(props.get("original_location")),
                    one_line(props.get("schema.name-mapping.default")),
                    len(info.get("snapshots") or []), meta, reg))
    if name in snapshot.get("errors", {}):
        return "refused(%s)%s%s" % (one_line(snapshot["errors"][name]), meta, reg)
    return "missing%s%s" % (meta, reg)

def d4():
    return ("D4: three_versions=%s; column_mapping=%s; deletion_vectors=%s; "
            "liquid_clustering=%s" % (
                snap_status("three_versions"), snap_status("column_mapping"),
                snap_status("deletion_vectors"), snap_status("liquid_clustering")))

def d5():
    parts = []
    names = show_names(qa.get("d5_show"))
    if names is None:
        parts.append("warehouse_tables=" + (err_text(qa.get("d5_show")) or "missing"))
    else:
        parts.append("warehouse_tables=" + ",".join(names))
    latest = qa.get("d5_latest")
    e = err_text(latest)
    if e:
        parts.append("read_back=refused(%s)" % e)
    elif latest is None:
        parts.append("read_back=missing")
    else:
        d1_latest = qa.get("d1_latest")
        if d1_latest is None or err_text(d1_latest):
            parts.append("samedelta=unknown")
        else:
            same = trino_pairs(latest) == trino_pairs(d1_latest)
            parts.append("samedelta=%s" % ("true" if same else "false"))
        parts.append("read_back_rows=%s" % rows_json(latest))
    snaps = qa.get("d5_snapshots")
    snap_ids = snapshot_ids_from(snaps)
    if snap_ids is not None:
        parts.append("snapshots=%d" % len(snaps.get("rows") or []))
        parts.append("snapshot_ids=%s" % ",".join(snap_ids))
    else:
        snap_ids = []
        parts.append("snapshots=refused(%s)" % (err_text(snaps) or "missing"))
    hist = qa.get("d5_history")
    if hist and not hist.get("error"):
        hcols = hist.get("columns") or []
        hidx = next((i for i, c in enumerate(hcols) if "snapshot_id" in c.lower()), None)
        hids = [str(row[hidx]) for row in (hist.get("rows") or []) if hidx is not None and row]
        parts.append("history_entries=%d" % len(hist.get("rows") or []))
        if hids:
            parts.append("history_snapshot_ids=%s" % ",".join(hids))
        if snap_ids:
            parts.append("history_covers_snapshots=%s" % (
                "true" if set(snap_ids).issubset(set(hids)) else "false"))
    else:
        parts.append("history=refused(%s)" % (err_text(hist) or "missing"))
    tt = qb.get("d5_time_travel")
    et = err_text(tt)
    if et:
        parts.append("time_travel=refused(%s)" % et)
    elif tt is None:
        parts.append("time_travel=unavailable")
    else:
        pairs = trino_pairs(tt)
        matches = []
        for label, key in (("delta_v0", "three_versions_v0"), ("delta_v1", "three_versions_v1"),
                           ("delta_latest", "three_versions_latest")):
            if pairs == spark_pairs(writer.get("rows", {}).get(key)):
                matches.append(label)
        parts.append("time_travel_rows=%s" % rows_json(tt))
        parts.append("time_travel_matches=%s" % (",".join(matches) if matches else "none"))
    ec = qd.get("d5_expire_call")
    eec = err_text(ec)
    parts.append("expire_procedure=%s" % (("refused(%s)" % eec) if eec else (
        "missing" if ec is None else "accepted(rows=%s)" % rows_json(ec))))
    ez = qd.get("d5_expire_zero")
    eez = err_text(ez)
    parts.append("expire_retention_0s=%s" % (("refused(%s)" % eez) if eez else (
        "missing" if ez is None else "accepted(rows=%s)" % rows_json(ez))))
    er = qd.get("d5_expire_retain")
    eer = err_text(er)
    if eer:
        parts.append("expire_retain_last=refused(%s)" % eer)
    elif er is None:
        parts.append("expire_retain_last=missing")
    else:
        after = qd.get("d5_snapshots_after")
        ea = err_text(after)
        pre = qd.get("d5_snapshots_before_expire")
        before_ids = snapshot_ids_from(pre)
        if ea:
            parts.append("expire_retain_last=accepted; snapshots_after=refused(%s)" % ea)
        elif after is None:
            parts.append("expire_retain_last=accepted; snapshots_after=missing")
        else:
            after_ids = snapshot_ids_from(after)
            after_count = len(after.get("rows") or [])
            if before_ids is None or after_ids is None:
                parts.append("expire_retain_last=accepted; snapshots_after=%d; snapshots_unchanged=unknown" % after_count)
            else:
                unchanged = sorted(before_ids) == sorted(after_ids)
                parts.append("expire_retain_last=accepted; snapshots_after=%d; snapshots_unchanged=%s" % (
                    after_count, "true" if unchanged else "false"))
    vv = qa.get("d5_vended_latest")
    evv = err_text(vv)
    if evv:
        parts.append("platform_vended_catalog=refused(%s)" % evv)
    elif vv is None:
        parts.append("platform_vended_catalog=missing")
    else:
        parts.append("platform_vended_catalog=success(rows=%s)" % rows_json(vv))
    return "D5: " + "; ".join(parts)

def d6():
    parts = []
    ins = qc.get("d6_insert")
    eins = err_text(ins)
    if eins:
        parts.append("insert=refused(%s)" % eins)
    elif ins is None:
        parts.append("insert=missing")
    else:
        parts.append("insert=success(columns=%s,rows=%s)" % (
            ",".join(ins.get("columns") or []), rows_json(ins)))
    ice = qc.get("d6_iceberg_latest")
    eice = err_text(ice)
    if eice:
        parts.append("iceberg_latest=refused(%s)" % eice)
    elif ice is None:
        parts.append("iceberg_latest=missing")
    else:
        parts.append("iceberg_latest=%s" % rows_json(ice))
    delta = qc.get("d6_delta_latest")
    edelta = err_text(delta)
    if edelta:
        parts.append("delta_latest=refused(%s)" % edelta)
    elif delta is None:
        parts.append("delta_latest=missing")
    else:
        parts.append("delta_latest=%s" % rows_json(delta))
    before = open(os.path.join(tmp, "s3-before.txt")).read().strip()
    after = open(os.path.join(tmp, "s3-after.txt")).read().strip()
    parts.append("source_log_before=%s" % before)
    parts.append("source_log_after=%s" % after)
    parts.append("source_version_unchanged=%s" % ("true" if before == after and before else "false"))
    d1_latest = qa.get("d1_latest")
    if not err_text(delta) and delta is not None and not err_text(d1_latest) and d1_latest is not None:
        parts.append("source_rows_unchanged=%s" % (
            "true" if trino_pairs(delta) == trino_pairs(d1_latest) else "false"))
    else:
        parts.append("source_rows_unchanged=unknown")
    if (ins is not None and not eins and ice is not None and not eice
            and delta is not None and not edelta):
        parts.append("diverges=%s" % (
            "true" if trino_pairs(ice) != trino_pairs(delta) else "false"))
    else:
        parts.append("diverges=unknown")
    return "D6: " + "; ".join(parts)

def fetch_jars():
    src = open(script_path, encoding="utf-8").read()
    hm = re.search(r'(?m)^HIVE_IMAGE="apache/hive:([^@"\s]+)@sha256:[0-9a-f]{64}"$', src)
    hive_version = hm.group(1) if hm else "unknown"
    delta = []
    for path, sha in re.findall(
            r'(?m)^\s*fetch ([^$\s]\S*/[^/\s]+/[^/\s]+\.jar) ([0-9a-fA-F]+)\s*$', src):
        parts = path.split("/")
        ver = parts[-2]
        fname = parts[-1][:-4]
        art = fname[:-(len(ver) + 1)] if fname.endswith("-" + ver) else fname
        delta.append((art, ver, sha))
    snap = []
    for path, sha, _name in re.findall(
            r'(?m)^\s*fetch \$m/(\S+\.jar) ([0-9a-fA-F]+) (\S+)\s*$', src):
        parts = path.split("/")
        ver = parts[-2]
        fname = parts[-1][:-4]
        art = fname[:-(len(ver) + 1)] if fname.endswith("-" + ver) else fname
        snap.append((art, ver, sha))
    return delta, snap, hive_version

def token_expires_in():
    try:
        v = open(os.path.join(tmp, "token-expires-in")).read().strip()
    except OSError:
        v = ""
    return v or "unknown"

def d7():
    actual_spark = writer.get("spark_version") or snapshot.get("spark_version") or spark_pin
    def ver_of(items, artifact):
        return next((v for a, v, _ in items if a == artifact), "unknown")
    delta_writer_jars = ",".join("%s:%s" % (a, v) for a, v, _ in delta)
    transitive = [a for a, v, _ in snap
                  if a not in ("iceberg-delta-lake", "delta-standalone_2.13",
                               "delta-storage")]
    snap_transitive = ",".join("%s:%s" % (a, v) for a, v, _ in snap
                               if a in transitive)
    return ("D7: spark=%s; delta_spark=%s (4.5.0 requires Spark 4.3.0); "
            "iceberg_delta_lake=%s; delta_standalone=%s; "
            "delta_storage=%s; delta_writer_jars=%s; "
            "snapshot_transitive_jars=%s; "
            "hive_metastore=%s; trino=%s; token_expires_in=%s; "
            "licences_declared=%s; jars_sha256_verified=%d/%d" % (
                actual_spark, ver_of(delta, "delta-spark_2.13"),
                ver_of(snap, "iceberg-delta-lake"),
                ver_of(snap, "delta-standalone_2.13"),
                ver_of(snap, "delta-storage"), delta_writer_jars, snap_transitive,
                hive_version, trino_version, token_expires_in(),
                licences_declared, verified_checks, expected_checks))

delta, snap, hive_version = fetch_jars()
if not delta or not snap:
    raise SystemExit("cannot read jar fetch declarations from %s" % script_path)
expected_checks = 2 * len(delta) + len(snap)
verified_checks = 0
for item in (writer, register, snapshot):
    try:
        verified_checks += int(item.get("jars_sha256_verified", 0))
    except (TypeError, ValueError):
        pass
if expected_checks <= 0 or verified_checks != expected_checks:
    raise SystemExit("jar SHA-256 verification incomplete: %d/%d"
                     % (verified_checks, expected_checks))

def norm_licence(name):
    s = one_line(name)
    low = s.lower()
    if low in ("apache 2", "apache-2.0", "apache 2.0",
               "apache license, version 2.0",
               "the apache software license, version 2.0"):
        return "Apache-2.0"
    if "apache" in low and ("2.0" in low or low.endswith("2")):
        return "Apache-2.0"
    return s

licence_entries = 0
licence_names = []
for item in (writer, register, snapshot):
    licences = item.get("licences")
    if not isinstance(licences, dict):
        continue
    for _jar, raw in sorted(licences.items()):
        licence_entries += 1
        values = raw if isinstance(raw, list) else [raw]
        for value in values:
            if isinstance(value, str) and value.strip():
                licence_names.append(norm_licence(value))
if licence_entries != expected_checks:
    raise SystemExit("jar licence metadata incomplete: %d/%d"
                     % (licence_entries, expected_checks))
licences_declared = (",".join(sorted(set(licence_names)))
                     if licence_names else "unknown")

for n, fn in (("D1", d1), ("D2", d2), ("D3", d3), ("D4", d4),
              ("D5", d5), ("D6", d6), ("D7", d7)):
    line = redact(fn())
    if "\n" in line or "\r" in line:
        raise SystemExit("%s line contains a newline" % n)
    for w in secret_words:
        if w in line:
            raise SystemExit("%s line still contains a known secret value" % n)
    open(os.path.join(tmp, n + ".txt"), "w").write(line + "\n")
PY

for n in D1 D2 D3 D4 D5 D6 D7; do
  [ -s "$tmp/$n.txt" ] || die "measurement line $n was not produced"
done
run_cleanup || {
  log "cleanup did not verify every scratch resource gone; retrying once"
  sleep 2
  run_cleanup || die "cleanup did not verify every scratch resource gone"
}
for n in D1 D2 D3 D4 D5 D6 D7; do
  [ -s "$tmp/$n.txt" ] || die "measurement line $n is missing"
  cat "$tmp/$n.txt"
done
echo "cleanup=yes"
