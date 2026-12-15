#!/usr/bin/env bash
# Spike (stardelt/stardelt#77): can a laptop client sign in to the Iceberg REST catalog with
# the person's `stardelt login` token, read a table it is granted, be refused one it is not,
# append a row through the catalog, and reach the data files through SeaweedFS?
#
#   bash scripts/spike-laptop-catalog.sh
#   (or: make spike-laptop-catalog)
#
# The lab has no catalog ingress; the script forwards Lakekeeper (8181) and SeaweedFS S3
# (8333) to loopback unless CATALOG_URL / S3_ENDPOINT name a public route. It installs
# PyIceberg (0.12.0), pyarrow and DuckDB into a scratch venv, reads the sign-in from
# STARDELT_TOKEN, TOKEN_FILE or the `stardelt login` credentials file (refreshing an expiring
# token exactly as `python/stardelt/login.py` does), and prints one line per question:
#
#   L1  whoami status, principal presence, host
#   L2  REST config status, namespaces, warehouses, transport
#   L3  vended S3 credentials, delegation header acceptance, scan result
#   L4  DuckDB attach/read beside the PyIceberg row count
#   L5  denied catalog/table read
#   L6  scratch table create + append + readback (PyIceberg and DuckDB)
#   L7  client versions, Lakekeeper version, cleanup
#
# Scratch data only: one uniquely named table `spike_laptop_<epoch>_<pid>` in
# WRITE_CATALOG/WRITE_SCHEMA (default sandbox/spike_laptop), dropped in cleanup together with
# a schema the run itself created. No other table, schema or catalog is created, modified or
# deleted. Calling `/catalog/v1/config?warehouse=...` may record the person's principal in
# Lakekeeper (`config-call-creation`, #538); that is expected for the path being measured.
# No token or password is printed, passed on a command line or written under $tmp.
#
# Exit 0 = measured (a refusal or an unreachable S3 endpoint is a finding),
#      1 = FAIL, 3 = UNVERIFIED (no kubectl, no python3, no sign-in, no catalog/S3 answer
#      within the timeout, scratch venv install failed).
#
# Environment (all overridable):
#   NS / NAMESPACE   namespace, default stardelt
#   CREDENTIALS      the `stardelt login` credentials file, default
#                    $XDG_CONFIG_HOME/stardelt/credentials.json or ~/.config/stardelt/credentials.json
#   TOKEN_FILE       optional mode-0600 file holding a bearer token (alternative to login)
#   LK_PORT          local port-forward port for Lakekeeper, default 18181
#   S3_PORT          local port-forward port for SeaweedFS S3, default 18333
#   CATALOG_URL      REST base, default http://127.0.0.1:$LK_PORT/catalog
#   S3_ENDPOINT      S3 endpoint, default http://127.0.0.1:$S3_PORT
#   ALLOW_CATALOG    readable warehouse, default gold
#   ALLOW_TABLE      readable table in it, default shop.daily_revenue
#   DENY_TABLE       refused table as catalog.namespace.table, default finance.seed.nation
#   WRITE_CATALOG    writable warehouse, default sandbox
#   WRITE_SCHEMA     writable schema, default spike_laptop
#   TIMEOUT          seconds to wait for each forwarded Service, default 30
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
umask 077

NAME=spike-laptop-catalog
NS="${NS:-${NAMESPACE:-stardelt}}"
CREDENTIALS="${CREDENTIALS:-${XDG_CONFIG_HOME:-$HOME/.config}/stardelt/credentials.json}"
TOKEN_FILE="${TOKEN_FILE:-}"
LK_PORT="${LK_PORT:-18181}"
S3_PORT="${S3_PORT:-18333}"
CATALOG_DIRECT=no
S3_DIRECT=no
if [ -n "${CATALOG_URL:-}" ]; then CATALOG_DIRECT=yes; fi
if [ -n "${S3_ENDPOINT:-}" ]; then S3_DIRECT=yes; fi
CATALOG_URL="${CATALOG_URL:-http://127.0.0.1:${LK_PORT}/catalog}"
S3_ENDPOINT="${S3_ENDPOINT:-http://127.0.0.1:${S3_PORT}}"
ALLOW_CATALOG="${ALLOW_CATALOG:-gold}"
ALLOW_TABLE="${ALLOW_TABLE:-shop.daily_revenue}"
DENY_TABLE="${DENY_TABLE:-finance.seed.nation}"
WRITE_CATALOG="${WRITE_CATALOG:-sandbox}"
WRITE_SCHEMA="${WRITE_SCHEMA:-spike_laptop}"
TIMEOUT="${TIMEOUT:-30}"
SCRATCH_TABLE="spike_laptop_$(date +%s)_$$"

unverified() { echo "$NAME: UNVERIFIED ($*)"; exit 3; }

command -v python3 >/dev/null 2>&1 || unverified "python3 not found"
command -v curl >/dev/null 2>&1 || unverified "curl not found"
if [ "$CATALOG_DIRECT" != yes ] || [ "$S3_DIRECT" != yes ]; then
  command -v kubectl >/dev/null 2>&1 || unverified "kubectl not found"
fi

scratch_root="${TMPDIR:-$HOME/.cache/opencode-scratch}"
mkdir -p "$scratch_root"
tmp="$(mktemp -d "$scratch_root/spike-laptop-catalog.XXXXXX")"

PF_PIDS=()
TUNNEL_STARTED=no
WORK_DONE=no
CLEANUP_REPORTED=no
PF_STOPPED_OK=yes

# shellcheck disable=SC2329  # called by the trap below
stop_forwards() {
  local pid up
  for pid in "${PF_PIDS[@]:-}"; do
    [ -n "$pid" ] || continue
    kill "$pid" 2>/dev/null || true
  done
  for pid in "${PF_PIDS[@]:-}"; do
    [ -n "$pid" ] || continue
    up=yes
    for _ in $(seq 1 50); do
      if ! kill -0 "$pid" 2>/dev/null; then up=no; break; fi
      sleep 0.1
    done
    if [ "$up" = yes ]; then
      kill -9 "$pid" 2>/dev/null || true
      sleep 0.1
      if kill -0 "$pid" 2>/dev/null; then
        PF_STOPPED_OK=no
      fi
    fi
  done
  wait 2>/dev/null || true
}

# shellcheck disable=SC2329  # called by the trap below
run_drop() {
  [ -n "${tmp:-}" ] || return 0
  [ -x "$tmp/venv/bin/python" ] || return 1
  [ -f "$tmp/probe.py" ] || return 1
  HOME="$tmp/home" MARKER_DIR="$tmp" \
    CATALOG_URL="$CATALOG_URL" S3_ENDPOINT="$S3_ENDPOINT" \
    ALLOW_CATALOG="$ALLOW_CATALOG" ALLOW_TABLE="$ALLOW_TABLE" DENY_TABLE="$DENY_TABLE" \
    WRITE_CATALOG="$WRITE_CATALOG" WRITE_SCHEMA="$WRITE_SCHEMA" SCRATCH_TABLE="$SCRATCH_TABLE" \
    CREDENTIALS="$CREDENTIALS" TOKEN_FILE="$TOKEN_FILE" \
    "$tmp/venv/bin/python" "$tmp/probe.py" --cleanup >/dev/null 2>&1
}

# shellcheck disable=SC2317,SC2329  # called by the trap below
cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  local drop_ok=yes
  if [ "$WORK_DONE" != yes ] && [ -n "$tmp" ] && [ -f "$tmp/probe.py" ] &&
     { [ -f "$tmp/created-table" ] || [ -f "$tmp/pending-table" ] ||
       [ -f "$tmp/created-namespace" ] || [ -f "$tmp/pending-namespace" ]; }; then
    if ! run_drop; then drop_ok=no; fi
  fi
  stop_forwards
  if [ -n "$tmp" ]; then rm -rf "$tmp"; fi
  if [ "$CLEANUP_REPORTED" != yes ] && [ "$TUNNEL_STARTED" = yes ]; then
    if [ "$drop_ok" = yes ] && [ "$PF_STOPPED_OK" = yes ]; then
      echo "cleanup=yes"
    else
      echo "cleanup=no"
    fi
  fi
  exit "$rc"
}
trap cleanup EXIT INT TERM

# ---------------------------------------------------------------------------
# 0. Port-forwards (unless public endpoints were supplied) and wait for both Services.
# ---------------------------------------------------------------------------
if [ "$CATALOG_DIRECT" != yes ]; then
  kubectl -n "$NS" port-forward svc/lakekeeper "${LK_PORT}:8181" \
    >/dev/null 2>"$tmp/lk-pf.err" &
  PF_PIDS+=("$!")
fi
if [ "$S3_DIRECT" != yes ]; then
  kubectl -n "$NS" port-forward svc/seaweedfs-s3 "${S3_PORT}:8333" \
    >/dev/null 2>"$tmp/s3-pf.err" &
  PF_PIDS+=("$!")
fi

if [ "${#PF_PIDS[@]}" -gt 0 ]; then
  TUNNEL_STARTED=yes
else
  TUNNEL_STARTED=no
fi
if [ "$CATALOG_DIRECT" != yes ]; then
  TRANSPORT="catalog:port-forward"
  LK_BASE="http://127.0.0.1:${LK_PORT}"
  LK_HEALTH="${LK_BASE}/management/v1/info"
else
  TRANSPORT="catalog:direct"
  LK_BASE=""
  LK_HEALTH="$(python3 - "$CATALOG_URL" <<'PY'
import sys, urllib.parse
u = urllib.parse.urlsplit(sys.argv[1])
print("%s://%s/management/v1/info" % (u.scheme, u.netloc))
PY
)"
fi
if [ "$S3_DIRECT" != yes ]; then
  TRANSPORT="${TRANSPORT},s3:port-forward"
  S3_HEALTH="http://127.0.0.1:${S3_PORT}/"
else
  TRANSPORT="${TRANSPORT},s3:direct"
  S3_HEALTH="${S3_ENDPOINT%/}/"
fi

wait_http() { # <url> -> 0 when any HTTP code answers, else 1; error text in $2 file
  local url="$1" errfile="$2" deadline code
  deadline=$(( $(date +%s) + TIMEOUT ))
  while :; do
    code="$(curl -sS -o /dev/null -m 2 -w '%{http_code}' "$url" 2>"$errfile" || true)"
    if [ -n "$code" ] && [ "$code" != "000" ]; then
      return 0
    fi
    if [ "$(date +%s)" -ge "$deadline" ]; then
      return 1
    fi
    sleep 1
  done
}

if ! wait_http "$LK_HEALTH" "$tmp/lk-curl.err"; then
  unverified "Lakekeeper did not answer at $LK_HEALTH within ${TIMEOUT}s: $(tail -n 1 "$tmp/lk-curl.err" 2>/dev/null || echo 'no answer')"
fi
if ! wait_http "$S3_HEALTH" "$tmp/s3-curl.err"; then
  unverified "SeaweedFS S3 did not answer at $S3_HEALTH within ${TIMEOUT}s: $(tail -n 1 "$tmp/s3-curl.err" 2>/dev/null || echo 'no answer')"
fi

# ---------------------------------------------------------------------------
# The probe: stdlib-only for --signin (L1), full PyIceberg/DuckDB checks for --measure,
# and --cleanup drops the scratch table and a namespace this run created.
# ---------------------------------------------------------------------------
mkdir -p "$tmp/home"
cat > "$tmp/probe.py" <<'PY'
import base64
import importlib.metadata as md
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

CATALOG_URL = os.environ.get("CATALOG_URL", "")
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "")
ALLOW_CATALOG = os.environ.get("ALLOW_CATALOG", "")
ALLOW_TABLE = os.environ.get("ALLOW_TABLE", "")
DENY_TABLE = os.environ.get("DENY_TABLE", "")
WRITE_CATALOG = os.environ.get("WRITE_CATALOG", "")
WRITE_SCHEMA = os.environ.get("WRITE_SCHEMA", "")
SCRATCH_TABLE = os.environ.get("SCRATCH_TABLE", "")
CREDENTIALS = os.environ.get("CREDENTIALS", "")
TOKEN_FILE = os.environ.get("TOKEN_FILE", "")
LK_BASE = os.environ.get("LK_MANAGEMENT_BASE", "")
MARKER_DIR = os.environ.get("MARKER_DIR", "")
TRANSPORT = os.environ.get("TRANSPORT", "direct")
NAME = os.environ.get("NAME", "spike-laptop-catalog")


class NoSignIn(Exception):
    pass


SECRET_PATTERNS = (
    (re.compile(r"eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)?"), "<redacted-token>"),
    (re.compile(r"Bearer\s+\S+", re.I), "Bearer <redacted>"),
    (re.compile(r"X-Amz-[A-Za-z0-9-]+=[^&\s]+"), "<redacted-sig>"),
    (re.compile(r"(?i)(s3\.(?:access-key-id|secret-access-key|session-token)['\"]?\s*[:=]\s*['\"]?)([^'\"\s,}]+)"), r"\1<redacted>"),
    (re.compile(r"\bAKIA[A-Z0-9]{12,}\b"), "<redacted-key>"),
)
_REDACT_VALUES = []


def remember_secret(value):
    value = str(value or "")
    if len(value) >= 8 and value not in _REDACT_VALUES:
        _REDACT_VALUES.append(value)


def redact(text):
    text = str(text)
    for value in sorted(_REDACT_VALUES, key=len, reverse=True):
        text = text.replace(value, "<redacted-token>")
    for pattern, replacement in SECRET_PATTERNS:
        text = pattern.sub(replacement, text)
    return text


def out(line):
    print(redact(line), flush=True)


def described(exc, limit=80):
    text = redact(" ".join(str(exc).split()))[-limit:]
    return "%s: %s" % (type(exc).__name__, text) if text else type(exc).__name__


def http_request(method, url, token=None, headers=None, body=None):
    hdrs = {"User-Agent": "stardelt/0.0.6"}
    if token:
        hdrs["Authorization"] = "Bearer " + token
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(url, data=body, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return resp.status, resp.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        try:
            return exc.code, exc.read().decode("utf-8", "replace")
        except Exception:
            return exc.code, ""
    except Exception as exc:
        return 0, type(exc).__name__ + ": " + str(exc)


def origin(url):
    u = urllib.parse.urlsplit(url)
    return "%s://%s" % (u.scheme, u.netloc)


def short_http_error(body):
    try:
        data = json.loads(body)
        err = data.get("error") if isinstance(data, dict) else None
        if isinstance(err, dict):
            name = err.get("type") or err.get("message") or ""
            msg = err.get("message") or ""
            text = "%s: %s" % (name, msg) if name and msg and name != msg else (name or msg)
            return redact(" ".join(str(text).split()))[-80:] or "-"
        if isinstance(err, str):
            return redact(" ".join(err.split()))[-80:] or "-"
    except ValueError:
        pass
    return redact(" ".join(body.split()))[-80:] or "-"


def management_base():
    return LK_BASE.rstrip("/") if LK_BASE else origin(CATALOG_URL)


def save_credentials(path, creds):
    path = Path(path)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temp = path.with_name(path.name + ".tmp")
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as handle:
        json.dump(creds, handle, indent=2)
    os.replace(temp, path)


def refresh_credentials(creds, path):
    data = urllib.parse.urlencode({
        "grant_type": "refresh_token",
        "refresh_token": creds["refresh_token"],
        "client_id": creds["client_id"],
    }).encode()
    status, body = http_request(
        "POST", creds["token_endpoint"],
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        body=data,
    )
    if status != 200:
        raise NoSignIn("stored sign-in could not be refreshed (HTTP %s)" % status)
    try:
        answer = json.loads(body)
    except ValueError:
        raise NoSignIn("stored sign-in refresh returned no JSON")
    if "access_token" not in answer:
        raise NoSignIn("stored sign-in refresh returned no access_token")
    now = time.time()
    renewed = {
        "issuer": creds.get("issuer"),
        "client_id": creds.get("client_id"),
        "token_endpoint": creds.get("token_endpoint"),
        "access_token": answer["access_token"],
        "refresh_token": answer.get("refresh_token") or creds.get("refresh_token"),
        "expires_at": int(now + int(answer.get("expires_in", 300))),
    }
    renewed["host"] = creds.get("host")
    try:
        save_credentials(path, renewed)
    except OSError:
        # As login.py's _keep: a read-only config dir must not end the run.
        sys.stderr.write("the sign-in could not be saved; it is used for this run only\n")
    return renewed


def load_token():
    env_token = os.environ.get("STARDELT_TOKEN", "").strip()
    if env_token:
        remember_secret(env_token)
        return env_token, "direct"
    if TOKEN_FILE:
        try:
            with open(TOKEN_FILE) as handle:
                token = handle.read().strip()
        except OSError as exc:
            raise NoSignIn("cannot read TOKEN_FILE (%s)" % type(exc).__name__)
        if not token:
            raise NoSignIn("TOKEN_FILE is empty")
        remember_secret(token)
        return token, "direct"
    try:
        creds = json.loads(Path(CREDENTIALS).read_text())
    except OSError:
        raise NoSignIn("no credentials file")
    except ValueError:
        raise NoSignIn("credentials file is not JSON")
    if not isinstance(creds, dict) or not creds.get("access_token"):
        raise NoSignIn("credentials file has no access_token")
    if creds.get("expires_at", 0) - time.time() <= 60:
        if creds.get("token_endpoint") and creds.get("refresh_token") and creds.get("client_id"):
            creds = refresh_credentials(creds, CREDENTIALS)
        else:
            raise NoSignIn("stored sign-in has expired")
    remember_secret(creds["access_token"])
    return creds["access_token"], (creds.get("host") or "direct")


def no_signin(detail):
    out("%s: UNVERIFIED (no sign-in: %s; run stardelt login --host https://alpha.dev.stardelt.io or set STARDELT_TOKEN)" % (NAME, detail))
    sys.exit(3)


def marker(name, value="1"):
    if not MARKER_DIR:
        raise OSError("no marker directory")
    with open(os.path.join(MARKER_DIR, name), "w") as handle:
        handle.write(value)


def token_expiry_seconds(token):
    try:
        payload = token.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        data = json.loads(base64.urlsafe_b64decode(payload.encode()).decode())
        exp = data.get("exp")
        if exp is None:
            return None
        return int(float(exp) - time.time())
    except Exception:  # noqa: BLE001
        return None


def remember_token(token):
    seconds = token_expiry_seconds(token)
    if seconds is not None:
        try:
            marker("token-expires-in", str(seconds))
        except OSError:
            pass
    return seconds


def token_for_phase():
    try:
        token, _host = load_token()
    except NoSignIn as exc:
        no_signin(str(exc))
    seconds = remember_token(token)
    if seconds is not None and seconds <= 0:
        out("%s: UNVERIFIED (token expired during the run; refresh STARDELT_TOKEN/TOKEN_FILE)" % NAME)
        sys.exit(3)
    return token


def marker_exists(name):
    return bool(MARKER_DIR) and os.path.exists(os.path.join(MARKER_DIR, name))


def pyiceberg_props(token, warehouse):
    return {
        "type": "rest",
        "uri": CATALOG_URL,
        "warehouse": warehouse,
        "token": token,
        "s3.endpoint": S3_ENDPOINT,
        "s3.region": "us-east-1",
        "s3.path-style-access": "true",
    }


def sql_literal(value):
    text = str(value)
    if any(ord(ch) < 32 for ch in text):
        raise ValueError("control character in SQL literal")
    return "'" + text.replace("'", "''") + "'"


def sql_ident_path(path):
    return ".".join('"%s"' % part.replace('"', '""') for part in str(path).split(".") if part)


def table_rest_path(prefix, namespace, table):
    prefix = (prefix or "").strip("/")
    base = "/v1/" + (prefix + "/" if prefix else "")
    return base + "namespaces/%s/tables/%s" % (
        urllib.parse.quote(namespace, safe=""),
        urllib.parse.quote(table, safe=""),
    )


def vended(table):
    props = getattr(getattr(table, "io", None), "properties", None) or {}
    prefixes = ("s3.access-key-id", "s3.secret-access-key", "s3.session-token")
    return any(str(key).startswith(prefixes) for key in props)


def fetch_lakekeeper_version(token):
    status, body = http_request("GET", management_base() + "/management/v1/info", token)
    version = "-"
    if status == 200:
        try:
            info = json.loads(body)
            raw = info.get("version") or info.get("api_version") or "-"
            version = " ".join(str(raw).split())[:60] or "-"
        except ValueError:
            version = "-"
    try:
        with open(os.path.join(MARKER_DIR, "lakekeeper-version"), "w") as handle:
            handle.write(version)
    except OSError:
        pass
    return version


def signin_main():
    try:
        token, host = load_token()
    except NoSignIn as exc:
        no_signin(str(exc))
    remember_token(token)
    fetch_lakekeeper_version(token)
    url = management_base() + "/management/v1/whoami"
    status, body = http_request("GET", url, token)
    principal = "none"
    err = ""
    if status == 200:
        try:
            data = json.loads(body)
            if isinstance(data, dict) and (data.get("id") or data.get("name")):
                principal = "present"
        except ValueError:
            principal = "none"
    elif status:
        err = " error=" + short_http_error(body)
    else:
        err = " error=" + short_http_error(body)
    out("L1: whoami=%s principal=%s host=%s%s" % (status or "000", principal, host, err))
    sys.exit(0)


def measure_main():
    token = token_for_phase()
    fetch_lakekeeper_version(token)

    # --- L2: catalog reachability and visibility ---------------------------------------
    cfg_url = CATALOG_URL.rstrip("/") + "/v1/config?warehouse=" + urllib.parse.quote(ALLOW_CATALOG)
    config_status, _config_body = http_request("GET", cfg_url, token)
    allow_catalog = None
    ns_count = "-"
    warehouse_count = "-"
    l2_error = ""
    try:
        from pyiceberg.catalog import load_catalog
        allow_catalog = load_catalog("allow", **pyiceberg_props(token, ALLOW_CATALOG))
        ns_count = str(len(allow_catalog.list_namespaces()))
    except Exception as exc:  # noqa: BLE001 (class and message are the answer)
        l2_error = " error=%s" % described(exc, 80)
        allow_catalog = None
    wh_status, wh_body = http_request("GET", management_base() + "/management/v1/warehouse", token)
    if wh_status == 200:
        try:
            data = json.loads(wh_body)
            if isinstance(data, dict) and isinstance(data.get("warehouses"), list):
                warehouse_count = str(len(data["warehouses"]))
            elif isinstance(data, list):
                warehouse_count = str(len(data))
        except ValueError:
            pass
    out("L2: config=%s namespaces=%s warehouses=%s transport=%s%s" % (
        config_status or "000", ns_count, warehouse_count, TRANSPORT, l2_error))
    after_status, after_body = http_request("GET", management_base() + "/management/v1/whoami", token)
    principal_after = "none"
    if after_status == 200:
        try:
            after_data = json.loads(after_body)
            if isinstance(after_data, dict) and (after_data.get("id") or after_data.get("name")):
                principal_after = "present"
        except ValueError:
            pass
    try:
        marker("principal-after", principal_after)
    except OSError:
        pass
    if config_status == 401 or wh_status == 401 or after_status == 401:
        out("%s: UNVERIFIED (catalog answered 401 with this token)" % NAME)
        sys.exit(3)

    # --- L3: storage access and vending -------------------------------------------------
    plain_table = None
    deleg_table = None
    header_accepted = "no"
    vended_present = False
    scan_state = "error"
    scan_rows = "-"
    l3_error = ""
    if allow_catalog is not None:
        try:
            plain_table = allow_catalog.load_table(ALLOW_TABLE)
        except Exception as exc:  # noqa: BLE001
            l3_error = " error=%s" % described(exc, 80)
        try:
            from pyiceberg.catalog import load_catalog
            deleg_props = pyiceberg_props(token, ALLOW_CATALOG)
            deleg_props["header.X-Iceberg-Access-Delegation"] = "vended-credentials"
            deleg_catalog = load_catalog("delegated", **deleg_props)
            deleg_table = deleg_catalog.load_table(ALLOW_TABLE)
            header_accepted = "yes"
        except Exception as exc:  # noqa: BLE001
            if not l3_error:
                l3_error = " error=%s" % described(exc, 80)
        vended_present = (plain_table is not None and vended(plain_table)) or (
            deleg_table is not None and vended(deleg_table))
        scan_target = deleg_table if deleg_table is not None else plain_table
        if scan_target is not None:
            try:
                scan_rows = str(scan_target.scan(limit=5).to_arrow().num_rows)
                scan_state = "ok"
            except Exception as exc:  # noqa: BLE001
                scan_state = "error"
                scan_rows = "-"
                l3_error = " error=%s" % described(exc, 80)
    else:
        l3_error = " error=no_catalog"
    out("L3: vended-s3=%s header-accepted=%s scan=%s rows=%s%s" % (
        "present" if vended_present else "none", header_accepted, scan_state, scan_rows, l3_error))

    # --- L4: embedded SQL read in DuckDB ------------------------------------------------
    duckdb_version = "-"
    try:
        duckdb_version = md.version("duckdb")
    except Exception:
        pass
    l4_attach = "error"
    l4_rows = "-"
    l4_error = ""
    try:
        import duckdb
        con = duckdb.connect()
        con.execute("INSTALL iceberg")
        con.execute("LOAD iceberg")
        con.execute("CREATE SECRET iceberg_spike (TYPE iceberg, TOKEN ?)", [token])
        con.execute(
            "ATTACH %s AS spike_cat (TYPE iceberg, URI %s, SECRET 'iceberg_spike', "
            "ACCESS_DELEGATION_MODE 'vended_credentials', DEFAULT_REGION 'us-east-1')" % (
                sql_literal(ALLOW_CATALOG), sql_literal(CATALOG_URL)))
        l4_attach = "ok"
        row = con.execute(
            "SELECT count(*) FROM spike_cat." + sql_ident_path(ALLOW_TABLE)).fetchall()
        l4_rows = str(row[0][0]) if row else "0"
    except Exception as exc:  # noqa: BLE001
        l4_error = " error=%s" % described(exc, 80)
    pyice_side = ("%s" % scan_rows) if scan_state == "ok" else ("error" if scan_rows == "-" else scan_rows)
    out("L4: duckdb=%s attach=%s rows=%s pyiceberg_rows=%s%s" % (
        duckdb_version, l4_attach, l4_rows, pyice_side, l4_error))

    # Refresh an expiring login token before the later phases.
    token = token_for_phase()

    # --- L5: denied read ----------------------------------------------------------------
    deny_parts = DENY_TABLE.split(".")
    if len(deny_parts) >= 3:
        deny_catalog, deny_ns, deny_table_name = deny_parts[0], ".".join(deny_parts[1:-1]), deny_parts[-1]
    elif len(deny_parts) == 2:
        deny_catalog, deny_ns, deny_table_name = deny_parts[0], "", deny_parts[1]
    else:
        deny_catalog, deny_ns, deny_table_name = DENY_TABLE, "", ""
    deny_ident = (deny_ns + "." + deny_table_name) if deny_ns else deny_table_name
    deny_state = "no"
    deny_code = "000"
    deny_class = "-"
    deny_message = "-"
    try:
        from pyiceberg.catalog import load_catalog
        deny_cat = load_catalog("deny", **pyiceberg_props(token, deny_catalog))
        deny_tbl = deny_cat.load_table(deny_ident)
        deny_tbl.scan(limit=5).to_arrow()
        deny_code = "200"
        deny_state = "no"
    except Exception as exc:  # noqa: BLE001
        deny_class = type(exc).__name__
        deny_message = redact(" ".join(str(exc).split()))[-80:] or "-"
        # The REST catalog status: config first, then the load-table endpoint.
        cfg_status, cfg_body = http_request(
            "GET", CATALOG_URL.rstrip("/") + "/v1/config?warehouse=" + urllib.parse.quote(deny_catalog), token)
        deny_code = str(cfg_status or "000")
        if cfg_status == 401:
            out("%s: UNVERIFIED (catalog answered 401 during the denied read)" % NAME)
            sys.exit(3)
        if cfg_status == 200:
            prefix = ""
            try:
                cfg_json = json.loads(cfg_body)
                prefix = (cfg_json.get("defaults") or {}).get("prefix") or (cfg_json.get("overrides") or {}).get("prefix") or ""
            except ValueError:
                pass
            path = table_rest_path(prefix, deny_ns, deny_table_name)
            table_status, _ = http_request("GET", CATALOG_URL.rstrip("/") + path, token)
            if table_status == 401:
                out("%s: UNVERIFIED (catalog answered 401 during the denied read)" % NAME)
                sys.exit(3)
            deny_code = str(table_status or "000")
        if deny_code in ("403", "404"):
            deny_state = "yes"
    out("L5: denied=%s code=%s error=%s message=%s" % (deny_state, deny_code, deny_class, deny_message))

    # --- L6: scratch append and readback ------------------------------------------------
    py_append = "error"
    duck_append = ""
    readback_rows = "0"
    py_error = ""
    duck_error = ""
    write_cat = None
    token = token_for_phase()
    try:
        from pyiceberg.catalog import load_catalog
        write_cat = load_catalog("write", **pyiceberg_props(token, WRITE_CATALOG))
        namespaces = [tuple(ns) for ns in write_cat.list_namespaces()]
        schema_parts = tuple(WRITE_SCHEMA.split("."))
        if schema_parts not in namespaces:
            marker("pending-namespace")
            write_cat.create_namespace(WRITE_SCHEMA)
            marker("created-namespace")
        from pyiceberg.schema import Schema
        from pyiceberg.types import LongType, NestedField, StringType
        schema = Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "note", StringType(), required=False),
        )
        table_ident = WRITE_SCHEMA + "." + SCRATCH_TABLE
        marker("pending-table")
        table = write_cat.create_table(table_ident, schema=schema)
        marker("created-table")
        try:
            import pyarrow as pa
            table.append(pa.table({"id": [1], "note": ["spike"]}))
            py_append = "ok"
        except Exception as exc:  # noqa: BLE001
            py_error = described(exc, 80)
        # Read back through the catalog (fresh handle).
        try:
            fresh = load_catalog("write-read", **pyiceberg_props(token, WRITE_CATALOG))
            readback_rows = str(fresh.load_table(table_ident).scan().to_arrow().num_rows)
        except Exception as exc:  # noqa: BLE001
            readback_rows = "0"
            if not py_error:
                py_error = described(exc, 80)
        # DuckDB write attempt against the created table.
        try:
            import duckdb
            con2 = duckdb.connect()
            con2.execute("INSTALL iceberg")
            con2.execute("LOAD iceberg")
            con2.execute("CREATE SECRET iceberg_write (TYPE iceberg, TOKEN ?)", [token])
            con2.execute(
                "ATTACH %s AS spike_wr (TYPE iceberg, URI %s, SECRET 'iceberg_write', "
                "ACCESS_DELEGATION_MODE 'vended_credentials', DEFAULT_REGION 'us-east-1')" % (
                    sql_literal(WRITE_CATALOG), sql_literal(CATALOG_URL)))
            con2.execute(
                "INSERT INTO spike_wr.%s VALUES (2, 'spike-duckdb')" % (
                    sql_ident_path(WRITE_SCHEMA + "." + SCRATCH_TABLE)))
            duck_append = "ok"
            try:
                fresh2 = load_catalog("write-read2", **pyiceberg_props(token, WRITE_CATALOG))
                readback_rows = str(fresh2.load_table(table_ident).scan().to_arrow().num_rows)
            except Exception:  # noqa: BLE001
                pass
        except Exception as exc:  # noqa: BLE001
            duck_append = "error"
            duck_error = described(exc, 80)
    except Exception as exc:  # noqa: BLE001
        py_error = described(exc, 80)
    append_part = "pyiceberg:" + py_append
    if duck_append:
        append_part += "|duckdb:" + duck_append
    line = "L6: append=%s readback_rows=%s" % (append_part, readback_rows)
    if py_error:
        line += " pyiceberg_error=" + py_error
    if duck_error:
        line += " duckdb_error=" + duck_error
    out(line)
    sys.exit(0)


def cleanup_main():
    try:
        token, _host = load_token()
    except NoSignIn:
        sys.exit(1)
    from pyiceberg.catalog import load_catalog
    from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError
    try:
        write_cat = load_catalog("cleanup", **pyiceberg_props(token, WRITE_CATALOG))
    except Exception:
        sys.exit(1)
    ok = True
    table_ident = WRITE_SCHEMA + "." + SCRATCH_TABLE
    schema_parts = tuple(WRITE_SCHEMA.split("."))
    if marker_exists("created-table") or marker_exists("pending-table"):
        try:
            write_cat.drop_table(table_ident)
        except (NoSuchTableError, NoSuchNamespaceError):
            pass
        except Exception:  # noqa: BLE001
            ok = False
        try:
            if SCRATCH_TABLE in [tuple(t)[-1] for t in write_cat.list_tables(schema_parts)]:
                ok = False  # still there
        except NoSuchNamespaceError:
            pass
        except Exception:  # noqa: BLE001
            ok = False
    if marker_exists("created-namespace") or marker_exists("pending-namespace"):
        try:
            write_cat.drop_namespace(WRITE_SCHEMA)
        except NoSuchNamespaceError:
            pass
        except Exception:  # noqa: BLE001
            ok = False
        try:
            if schema_parts in [tuple(ns) for ns in write_cat.list_namespaces()]:
                ok = False
        except Exception:  # noqa: BLE001
            ok = False
    sys.exit(0 if ok else 1)


def main():
    if "--signin" in sys.argv:
        signin_main()
    elif "--cleanup" in sys.argv:
        cleanup_main()
    else:
        measure_main()


if __name__ == "__main__":
    main()
PY

# ---------------------------------------------------------------------------
# 3. Sign-in check (L1), stdlib only, before installing the venv.
# ---------------------------------------------------------------------------
set +e
signin_out="$(HOME="$tmp/home" NAME="$NAME" CREDENTIALS="$CREDENTIALS" TOKEN_FILE="$TOKEN_FILE" \
  CATALOG_URL="$CATALOG_URL" LK_MANAGEMENT_BASE="$LK_BASE" MARKER_DIR="$tmp" \
  python3 "$tmp/probe.py" --signin 2>&1)"
signin_rc=$?
set -e
printf '%s\n' "$signin_out"
if [ "$signin_rc" -ne 0 ]; then
  exit "$signin_rc"
fi

# ---------------------------------------------------------------------------
# Scratch venv with pinned PyIceberg and the latest DuckDB wheel.
# ---------------------------------------------------------------------------
if ! python3 -m venv "$tmp/venv" >"$tmp/venv.log" 2>&1; then
  unverified "scratch venv creation failed: $(tail -n 1 "$tmp/venv.log" | cut -c1-160)"
fi
if ! TMPDIR="$tmp" PIP_CACHE_DIR="$tmp/pip-cache" PIP_DISABLE_PIP_VERSION_CHECK=1 \
    "$tmp/venv/bin/python" -m pip install --quiet --no-cache-dir --retries 5 --timeout 60 \
    "pyiceberg==0.12.0" pyarrow duckdb >"$tmp/pip.log" 2>&1; then
  unverified "scratch venv install failed: $(tail -n 1 "$tmp/pip.log" | cut -c1-160)"
fi

# ---------------------------------------------------------------------------
# L2-L7 from the venv.
# ---------------------------------------------------------------------------
set +e
measure_out="$(HOME="$tmp/home" NAME="$NAME" TRANSPORT="$TRANSPORT" \
  CREDENTIALS="$CREDENTIALS" TOKEN_FILE="$TOKEN_FILE" \
  CATALOG_URL="$CATALOG_URL" S3_ENDPOINT="$S3_ENDPOINT" \
  LK_MANAGEMENT_BASE="$LK_BASE" MARKER_DIR="$tmp" \
  ALLOW_CATALOG="$ALLOW_CATALOG" ALLOW_TABLE="$ALLOW_TABLE" DENY_TABLE="$DENY_TABLE" \
  WRITE_CATALOG="$WRITE_CATALOG" WRITE_SCHEMA="$WRITE_SCHEMA" SCRATCH_TABLE="$SCRATCH_TABLE" \
  "$tmp/venv/bin/python" "$tmp/probe.py" --measure 2>&1)"
measure_rc=$?
set -e
printf '%s\n' "$measure_out"
if [ "$measure_rc" -ne 0 ]; then
  if [ "$measure_rc" -eq 3 ]; then exit 3; fi
  echo "$NAME: FAIL (probe exited $measure_rc)"
  exit 1
fi

# ---------------------------------------------------------------------------
# Cleanup: drop the scratch table (and the scratch namespace if we made it), verify,
# stop the port-forwards and wait for them to exit, then print L7.
# ---------------------------------------------------------------------------
drop_ok=yes
if [ -f "$tmp/created-table" ] || [ -f "$tmp/pending-table" ] ||
   [ -f "$tmp/created-namespace" ] || [ -f "$tmp/pending-namespace" ]; then
  if ! run_drop; then
    if ! run_drop; then drop_ok=no; fi
  fi
fi
stop_forwards
pf_ok="$PF_STOPPED_OK"
WORK_DONE=yes
CLEANUP_REPORTED=yes

cleanup_flag=no
if [ "$drop_ok" = yes ] && [ "$pf_ok" = yes ]; then cleanup_flag=yes; fi
lk_version="-"
if [ -f "$tmp/lakekeeper-version" ]; then
  lk_version="$(tr -d '\n' < "$tmp/lakekeeper-version")"
  [ -n "$lk_version" ] || lk_version="-"
fi
principal_after="-"
if [ -f "$tmp/principal-after" ]; then
  principal_after="$(tr -d '\n' < "$tmp/principal-after")"
  [ -n "$principal_after" ] || principal_after="-"
fi
token_expires_in="-"
if [ -f "$tmp/token-expires-in" ]; then
  token_expires_in="$(tr -d '\n' < "$tmp/token-expires-in")"
  [ -n "$token_expires_in" ] || token_expires_in="-"
fi
HOME="$tmp/home" "$tmp/venv/bin/python" - "$lk_version" "$cleanup_flag" "$principal_after" "$token_expires_in" <<'PY'
import importlib.metadata as md
import sys


def version(name):
    try:
        return md.version(name)
    except Exception:
        return "-"


extension = "-"
try:
    import duckdb
    con = duckdb.connect()
    con.execute("INSTALL iceberg")
    con.execute("LOAD iceberg")
    rows = con.execute(
        "SELECT extension_version FROM duckdb_extensions() WHERE extension_name = 'iceberg'"
    ).fetchall()
    if rows and rows[0] and rows[0][0]:
        extension = str(rows[0][0])
except Exception:
    pass
print("L7: pyiceberg=%s pyarrow=%s duckdb=%s iceberg-extension=%s "
      "iceberg-options=token,vended_credentials lakekeeper=%s principal=%s "
      "token-expires-in=%s cleanup=%s" % (
          version("pyiceberg"), version("pyarrow"), version("duckdb"),
          extension, sys.argv[1], sys.argv[3], sys.argv[4], sys.argv[2]))
PY

if [ "$cleanup_flag" != yes ]; then
  echo "$NAME: FAIL (cleanup incomplete)"
  exit 1
fi
echo "$NAME: OK"
exit 0
