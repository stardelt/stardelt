#!/usr/bin/env bash
# Four measurements through one Connect front (stardelt/stardelt#84 Q4, spike #208, the shared
# front built in stardelt/stardelt#231, authorization added in stardelt/stardelt#404, one front
# per group Spark cluster added in stardelt/stardelt#2677), all with tokens Keycloak really
# signed:
#
#   1. a token with `aud spark-connect`, for the front's signed user, runs range(10) through
#      https://<front host> and gets 10;
#   2. a client with no token, same host, is refused with `Jwt is missing`;
#   3. a token without the audience (admin-cli's password grant) is refused too — the audience
#      is enforced, not decorative;
#   4. a token that is signed, carries the audience, and belongs to a person the front's RBAC
#      does not admit is refused with PERMISSION_DENIED — the front checks the `groups` claim,
#      so a valid token is not yet a member (stardelt/stardelt#404).
#
#   make verify-spark-auth                (the shared front, spark.<baseDomain>)
#   make verify-spark-auth CLUSTER=demo   (that SparkCluster's own front, spark-demo.<baseDomain>)
#
#   NS=…, BASE_DOMAIN=…, CLUSTER=…, SIGNED_USER=…, DENIED_USER=…, TIMEOUT=… to override.
#
# The two fronts differ only in whom they admit, so the two roles are parameters:
#   shared          SIGNED_USER=analyst (`stardelt-users`), DENIED_USER=demo (`visitors` only)
#   CLUSTER=<name>  SIGNED_USER=demo    (a viewer of that cluster), DENIED_USER=analyst (a non-member)
# `CLUSTER` names a SparkCluster in $NS: its front is the Ingress and Service `spark-<name>` and
# `spc-<name>-auth` on `spark-<name>.<baseDomain>` (stardelt/stardelt#2677). A cluster whose
# operator predates that renders no front: UNVERIFIED, never FAIL.
#
# A curl at the ingress only shows the unsigned refusal: a misconfigured JWKS, a wrong issuer,
# a missing audience and an upstream that downgrades to HTTP/1 all look the same from outside.
# The point here is a streaming gRPC session that a real token opened.
#
# Measured on the lab 2026-11-19, all three facts below are traps the first version of this
# check fell into:
#   * the token must be MINTED. Keycloak's admin API `evaluate-scopes/
#     generate-example-access-token` answers a claims JSON object, not a JWS, and Envoy refuses
#     it. scripts/mint-user-token.py does the OAuth2 device grant on the public client
#     `stardelt-dev` (PKCE S256 is mandatory on Keycloak 26.8.2).
#   * the host is the front's own, `spark.$BASE_DOMAIN` or `spark-<cluster>.$BASE_DOMAIN`.
#     `$BASE_DOMAIN` alone is Nova: its ingress answers 405 to
#     `/spark.connect.SparkConnectService/Config`.
#   * `dev-seed-users`' values end with a newline; the minting script strips it, or a correct
#     password answers `invalid_grant`.
#
# The realm user is `SIGNED_USER`, not `USER`: the environment's `USER` is the login name of
# whoever runs the check, so it can never default to a realm account.
#
# PASS = a signed query ran 10 rows, both negative lines were refused, and the denied line
# was refused or skipped (no password for that user). FAIL = one of the judgements (or a token
# without the audience, or a non-member's token) did not hold. UNVERIFIED (exit 3) = the check
# could not run at all (a tool, the front or the Secret is missing, the client pod never
# started); a check that could not run never prints PASS or FAIL.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
NS="${NS:-${NAMESPACE:-stardelt}}"
BASE_DOMAIN="${BASE_DOMAIN:-alpha.dev.stardelt.io}"
TIMEOUT="${TIMEOUT:-300}"
POD=verify-spark-auth

CLUSTER="${CLUSTER:-}"
if [ -n "$CLUSTER" ]; then
  SIGNED_USER="${SIGNED_USER:-demo}"     # a viewer of the cluster
  DENIED_USER="${DENIED_USER:-analyst}"  # a non-member
  SPARK_HOST="spark-$CLUSTER.$BASE_DOMAIN"
else
  SIGNED_USER="${SIGNED_USER:-analyst}"
  DENIED_USER="${DENIED_USER:-demo}"
  SPARK_HOST="spark.$BASE_DOMAIN"
fi

for tool in kubectl curl python3 base64; do
  command -v "$tool" >/dev/null 2>&1 || { echo "verify-spark-auth: UNVERIFIED ($tool not found)"; exit 3; }
done

# `CLUSTER` set and no front rendered: UNVERIFIED, never FAIL (a check that could not run says
# nothing about the authorization it measures).
if [ -n "$CLUSTER" ]; then
  if ! kubectl -n "$NS" get ingress "spark-$CLUSTER" >/dev/null 2>&1 \
     || ! kubectl -n "$NS" get service "spc-$CLUSTER-auth" >/dev/null 2>&1; then
    echo "verify-spark-auth: UNVERIFIED ($SPARK_HOST is not rendered yet: the operator on this cluster predates stardelt/stardelt#2677)"
    exit 3
  fi
fi

tmp="$(mktemp -d)"
chmod 700 "$tmp"
# No pod, Secret, ConfigMap or password is left behind: not on PASS, not on FAIL, not on Ctrl-C.
cleanup() {
  kubectl -n "$NS" delete pod "$POD" --ignore-not-found >/dev/null 2>&1 || true
  kubectl -n "$NS" delete configmap "$POD-script" --ignore-not-found >/dev/null 2>&1 || true
  kubectl -n "$NS" delete secret "$POD-token" --ignore-not-found >/dev/null 2>&1 || true
  rm -rf "$tmp"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

fail() {  # <logs> <reason>: the tail of the pod log, then the judged FAIL line.
  printf '%s\n' "$1" | tail -n 40
  echo "verify-spark-auth: FAIL ($2)"
  exit 1
}

# <user> <file> [published]: the realm user's password into <file>, from the Secret
# `make seed-dev-access` creates. `dev-seed-users` has no key for the public demo's `demo`
# (scripts/public-demo.sh creates it), so that one user falls back to <published> or `demo`.
# 0 = <file> holds a password, 1 = nowhere to find one. It never reaches argv or the terminal:
# kubectl writes it straight into the 0700 temp dir.
password_of() {
  kubectl -n "$NS" get secret dev-seed-users -o jsonpath="{.data.$1}" | base64 -d > "$2" || true
  if [ ! -s "$2" ] && [ "$1" = demo ]; then
    printf '%s' "${3:-demo}" > "$2"
  fi
  [ -s "$2" ]
}

ISSUER="https://id.$BASE_DOMAIN/realms/stardelt"

# 1. A real signed token for the signed user, from the device grant on `stardelt-dev`.
if ! password_of "$SIGNED_USER" "$tmp/pw"; then
  echo "verify-spark-auth: UNVERIFIED (Secret dev-seed-users has no key $SIGNED_USER — run 'make seed-dev-access')"
  exit 3
fi
chmod 600 "$tmp/pw"
if ! out="$(ISSUER="$ISSUER" USER="$SIGNED_USER" PASSWORD_FILE="$tmp/pw" \
      TOKEN_FILE="$tmp/signed" python3 scripts/mint-user-token.py 2>&1)"; then
  printf '%s\n' "$out" | tail -n 5
  echo "verify-spark-auth: FAIL (could not mint a token for $SIGNED_USER through the device grant)"
  exit 1
fi
printf '%s\n' "$out"
case "$out" in
  *aud=*spark-connect*) ;;
  *) echo "verify-spark-auth: FAIL (the token for $SIGNED_USER carries no spark-connect audience — run 'make sync-spark-audience' (stardelt#231) and try again)"
     exit 1 ;;
esac

# 2. The control token: same user, but `admin-cli`'s password grant carries no audience for
#    this API. It must not, or the third measurement proves nothing.
if ! out="$(ADMIN_PASSWORD_GRANT=1 ISSUER="$ISSUER" USER="$SIGNED_USER" PASSWORD_FILE="$tmp/pw" \
      TOKEN_FILE="$tmp/noaud" python3 scripts/mint-user-token.py 2>&1)"; then
  printf '%s\n' "$out" | tail -n 5
  echo "verify-spark-auth: FAIL (could not mint the no-audience control token through admin-cli)"
  exit 1
fi
printf '%s\n' "$out"
if ! out="$(python3 scripts/mint-user-token.py --decode "$tmp/noaud" 2>&1)"; then
  printf '%s\n' "$out" | tail -n 5
  echo "verify-spark-auth: FAIL (the control token is not a readable JWS)"
  exit 1
fi
printf '%s\n' "$out"
case "$out" in
  *spark-connect*) echo "verify-spark-auth: FAIL (the admin-cli control token carries spark-connect: the audience is not enforced)"
                   exit 1 ;;
esac

# 3. The denied leg (stardelt/stardelt#404): a real token for a person the front's RBAC does
#    not admit — on the shared front a person in `visitors` only, on a cluster front a
#    non-member of the cluster — refused with PERMISSION_DENIED. The password comes from
#    `dev-seed-users` when `make seed-dev-access` created that user; the public demo's `demo`
#    has a fixed, published password (`demo`, the "Try the demo" sign-in) and no key there, so
#    the leg falls back to it. `DENIED_PASSWORD` overrides both.
denied=skipped
if password_of "$DENIED_USER" "$tmp/denied-pw" "${DENIED_PASSWORD:-}"; then
  chmod 600 "$tmp/denied-pw"
  if ! out="$(ISSUER="$ISSUER" USER="$DENIED_USER" PASSWORD_FILE="$tmp/denied-pw" \
        TOKEN_FILE="$tmp/denied" python3 scripts/mint-user-token.py 2>&1)"; then
    printf '%s\n' "$out" | tail -n 5
    echo "verify-spark-auth: FAIL (could not mint a token for $DENIED_USER through the device grant)"
    exit 1
  fi
  printf '%s\n' "$out"
  case "$out" in
    *aud=*spark-connect*) denied=token ;;
    *) echo "verify-spark-auth: FAIL ($DENIED_USER's token carries no spark-connect audience — run 'make sync-spark-audience' (stardelt#231) and try again)"
       exit 1 ;;
  esac
fi

secret_args=(--from-file=signed="$tmp/signed" --from-file=noaud="$tmp/noaud")
[ "$denied" = token ] && secret_args+=(--from-file=denied="$tmp/denied")
kubectl -n "$NS" create secret generic "$POD-token" "${secret_args[@]}" \
  --dry-run=client -o yaml | kubectl apply --server-side --field-manager=stardelt-scripts --force-conflicts -f - >/dev/null

# The client is the spawn image the hub runs; `scripts/check-notebook-image-pin.sh` keeps the
# two in step. The `dev@sha256:` tag is the only one in that file.
client_digest="$(grep -m1 -E '^[[:space:]]*tag:[[:space:]]*"dev@sha256:[0-9a-f]{64}"' helm-values/jupyterhub.yaml | sed -E 's/.*"dev@(sha256:[0-9a-f]{64})".*/\1/')"
if [ -z "$client_digest" ]; then
  echo "verify-spark-auth: UNVERIFIED (helm-values/jupyterhub.yaml names no dev@sha256 notebook image)"
  exit 3
fi
CLIENT_IMAGE="ghcr.io/stardelt/jupyter-singleuser:dev@${client_digest}"

# The client. Both the URL builder and the four lines are the measurement: a token in the URL
# forces TLS, so all four legs take the same ingress → Envoy path and differ only in the header.
# (The front's own host, never `$BASE_DOMAIN`: that is Nova and answers 405.)
cat > "$tmp/client.py" <<'PY'
import os
import signal

from pyspark.sql import SparkSession

HOST = os.environ["SPARK_HOST"]
SIGNED = os.environ["SIGNED_TOKEN"]
NOAUD = os.environ["NOAUD_TOKEN"]
# Unset when the pod's optional secret key has no value: the denied leg was skipped.
DENIED = os.environ.get("DENIED_TOKEN") or ""


def first_line(exc):
    lines = [l.strip() for l in str(exc).strip().splitlines() if l.strip()]
    picked = [l for l in lines if "StatusCode." in l or "details =" in l]
    return (", ".join(picked) if picked else (lines[0] if lines else type(exc).__name__))[:240]


def alarm():
    def handler(_s, _f):
        raise TimeoutError("no answer within 240s")

    signal.signal(signal.SIGALRM, handler)
    signal.alarm(240)


def query(url, rows):
    alarm()
    try:
        session = SparkSession.builder.remote(url).getOrCreate()
        try:
            return str(rows(session))
        finally:
            try:
                session.stop()
            except Exception:
                pass
    except Exception as exc:  # the error text is the measurement
        return "refused: " + first_line(exc)
    finally:
        signal.alarm(0)


print("unsigned=" + query("sc://%s:443/;use_ssl=true" % HOST, lambda s: s.range(10).count()), flush=True)
print("signed=" + query("sc://%s:443/;use_ssl=true;token=%s" % (HOST, SIGNED),
                        lambda s: s.range(10).count()), flush=True)
print("noaud=" + query("sc://%s:443/;use_ssl=true;token=%s" % (HOST, NOAUD),
                       lambda s: s.range(10).count()), flush=True)
if DENIED:
    print("denied=" + query("sc://%s:443/;use_ssl=true;token=%s" % (HOST, DENIED),
                            lambda s: s.range(10).count()), flush=True)
else:
    print("denied=skipped (no password for the non-member)", flush=True)
PY

kubectl -n "$NS" create configmap "$POD-script" --from-file=client.py="$tmp/client.py" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null

# The pod carries `app.kubernetes.io/name: verify-spark-auth` and nothing else: no
# NetworkPolicy selects it, so it has the egress and DNS the public host needs (measured; a
# `component: singleuser-server` pod is only selected by notebook-public-egress, which has no
# DNS rule and excludes the private ranges).
if ! out="$(kubectl -n "$NS" apply -f - 2>&1 <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: ${POD}
  namespace: ${NS}
  labels:
    app.kubernetes.io/name: verify-spark-auth
spec:
  restartPolicy: Never
  securityContext:
    runAsNonRoot: true
    runAsUser: 1000
    runAsGroup: 1000
    seccompProfile: { type: RuntimeDefault }
  automountServiceAccountToken: false
  containers:
    - name: client
      image: ${CLIENT_IMAGE}
      command: ["python3", "/opt/check/client.py"]
      env:
        - name: HOME
          value: /tmp
        - name: SPARK_HOST
          value: ${SPARK_HOST}
        - name: SIGNED_TOKEN
          valueFrom:
            secretKeyRef: { name: ${POD}-token, key: signed }
        - name: NOAUD_TOKEN
          valueFrom:
            secretKeyRef: { name: ${POD}-token, key: noaud }
        # Optional: the secret has no "denied" key when the denied leg was skipped, and the
        # pod must still start (an env reference to a missing key would hold it in
        # CreateContainerConfigError and turn the whole check into UNVERIFIED).
        - name: DENIED_TOKEN
          valueFrom:
            secretKeyRef: { name: ${POD}-token, key: denied, optional: true }
      securityContext:
        allowPrivilegeEscalation: false
        capabilities:
          drop: ["ALL"]
      resources:
        requests: { cpu: 100m, memory: 256Mi }
        limits: { cpu: 1, memory: 1Gi }
      volumeMounts:
        - name: script
          mountPath: /opt/check
          readOnly: true
  volumes:
    - name: script
      configMap:
        name: ${POD}-script
EOF
)"; then
  echo "verify-spark-auth: UNVERIFIED (the client pod could not be created: $(printf '%s\n' "$out" | tail -n 1))"
  exit 3
fi

# A pod that never starts says nothing about the front: UNVERIFIED, never PASS or FAIL.
if ! kubectl -n "$NS" wait --for=jsonpath='{.status.phase}'=Succeeded "pod/$POD" --timeout="${TIMEOUT}s" >/dev/null 2>&1; then
  mapfile -t state < <(kubectl -n "$NS" get pod "$POD" -o json 2>/dev/null | python3 -c '
import json, sys
try:
    status = json.load(sys.stdin).get("status", {})
except Exception:
    status = {}
print(status.get("phase", "Unknown"))
waiting = (status.get("containerStatuses") or [{}])[0].get("state", {}).get("waiting") or {}
scheduled = [c for c in status.get("conditions") or []
             if c.get("type") == "PodScheduled" and c.get("status") != "True"]
reason = waiting.get("message") or waiting.get("reason") or ""
if not reason and scheduled:
    reason = scheduled[0].get("message", "")
print((reason or "").strip())
')
  phase="${state[0]:-Unknown}"
  reason="${state[1]:-}"
  if [ "$phase" = "Pending" ] || [ "$reason" != "" ]; then
    echo "verify-spark-auth: UNVERIFIED (the client pod did not run: ${reason:-$phase})"
    exit 3
  fi
  fail "$(kubectl -n "$NS" logs "$POD" 2>&1 || true)" "the client pod ended $phase, not Succeeded"
fi

logs="$(kubectl -n "$NS" logs "$POD" 2>&1 || true)"
unsigned="$(printf '%s\n' "$logs" | grep -m1 '^unsigned=' || true)"
signed="$(printf '%s\n' "$logs" | grep -m1 '^signed=' || true)"
noaud="$(printf '%s\n' "$logs" | grep -m1 '^noaud=' || true)"
denied="$(printf '%s\n' "$logs" | grep -m1 '^denied=' || true)"

[ "$signed" = "signed=10" ] || fail "$logs" "a signed query did not run 10 rows: ${signed:-no answer}"
case "$unsigned" in
  unsigned=refused*) ;;
  *) fail "$logs" "an unsigned call was not refused: ${unsigned:-no answer}" ;;
esac
case "$unsigned" in
  *"Jwt is missing"*) ;;
  *) fail "$logs" "an unsigned call was refused without 'Jwt is missing': $unsigned" ;;
esac
# A wrong-audience JWS gets PERMISSION_DENIED "Audiences in Jwt are not allowed"; only a
# missing token gets UNAUTHENTICATED. Both are refusals, so no status is named here.
case "$noaud" in
  noaud=refused*) ;;
  *) fail "$logs" "a token without the audience was admitted: ${noaud:-no answer}" ;;
esac
# A signed token with the audience, held by a person the front's RBAC does not admit: the RBAC
# filter answers 403, which gRPC maps to PERMISSION_DENIED. A non-member admitted is the finding
# this leg exists for.
case "$denied" in
  "denied=skipped (no password for the non-member)") ;;
  denied=refused*PERMISSION_DENIED*) ;;
  denied=refused*) fail "$logs" "a non-member's token was refused, but not with PERMISSION_DENIED: ${denied:-no answer}" ;;
  *) fail "$logs" "a non-member's signed token was admitted: ${denied:-no answer}" ;;
esac

printf '%s\n' "$unsigned" "$signed" "$noaud" "$denied"
if [ "$denied" = "denied=skipped (no password for the non-member)" ]; then
  if [ -n "$CLUSTER" ]; then
    echo "verify-spark-auth: PASS ($SPARK_HOST: a viewer's query ran 10 rows; an unsigned call and a token without the audience were refused; non-member leg skipped: no password for $DENIED_USER)"
  else
    echo "verify-spark-auth: PASS (a signed query ran 10 rows; an unsigned call and a token without the audience were refused; visitor leg skipped: no visitors-only user)"
  fi
elif [ -n "$CLUSTER" ]; then
  echo "verify-spark-auth: PASS ($SPARK_HOST: a viewer's query ran 10 rows; an unsigned call, a token without the audience and a non-member were refused)"
else
  echo "verify-spark-auth: PASS (a signed query ran 10 rows; an unsigned call, a token without the audience and a visitor's token were refused)"
fi
