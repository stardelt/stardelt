#!/usr/bin/env bash
# The identity keys the Trino overlay reads must exist before the helm upgrade
# (platform#1093). `make upgrade` installs identity first (`scripts/platform.sh`),
# but `make trino` alone does not: a ConfigMap that predates `tokenEndpoint`
# leaves CATALOG_TOKEN_URL unset while the overlay still renders the catalog
# properties, and Trino refuses to start
# ("Environment variable is not set: CATALOG_TOKEN_URL").
#
#   NAMESPACE=stardelt BASE_DOMAIN=alpha.dev.stardelt.io bash scripts/identity-contract-preflight.sh
#
# Reads ConfigMap stardelt-identity only. An absent key is repaired by patching
# that one key: `tokenEndpointInCluster` is the provider's own `tokenEndpoint` on
# an external identity provider and the Keycloak Service URL otherwise, and
# `trinoUrl` is Trino's in-cluster URL. Only a key that cannot be derived runs
# scripts/identity-bootstrap.sh once (idempotent: existing Secrets are kept), with
# the base domain taken from the live publicUrl/issuerUrl before BASE_DOMAIN, so a
# partial upgrade never rewrites the install's host. The keys are checked again
# after either repair. Exit 0 = nothing to do or repaired, 1 = cannot repair.
#
# tokenEndpointInCluster is the key a pipeline task pod reads; an install older
# than #3508 has no such key.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

NAMESPACE="${NAMESPACE:-stardelt}"
BASE_DOMAIN="${BASE_DOMAIN:-}"
BOOTSTRAP="${IDENTITY_BOOTSTRAP:-}"
[ -n "$BOOTSTRAP" ] || BOOTSTRAP="scripts/identity-bootstrap.sh"
KEYS=(tokenEndpoint tokenEndpointInCluster trinoUrl)

command -v kubectl >/dev/null 2>&1 || { echo "identity-contract-preflight: kubectl not found" >&2; exit 1; }

if ! kubectl -n "$NAMESPACE" get configmap stardelt-identity >/dev/null 2>&1; then
  echo "identity-contract-preflight: no platform IdP (ConfigMap stardelt-identity is absent) — nothing to check"
  exit 0
fi

# One unset key per word, so a message can list them without word splitting.
missing() {
  local key
  for key in "${KEYS[@]}"; do
    [ -n "$(kubectl -n "$NAMESPACE" get configmap stardelt-identity -o jsonpath="{.data.${key}}")" ] \
      || printf '%s ' "$key"
  done
}

# One value of the contract ConfigMap; empty when the key (or the ConfigMap) is absent.
configmap_value() {
  kubectl -n "$NAMESPACE" get configmap stardelt-identity -o jsonpath="{$1}" 2>/dev/null || true
}

# The umbrella chart labels its ConfigMap `platform` or `external`; the make path has no
# label and always deploys the platform Keycloak, so an unlabelled ConfigMap is `platform`.
identity_mode() {
  local mode
  mode="$(configmap_value '.metadata.labels.stardelt\.io/identity-mode')"
  printf '%s' "${mode:-platform}"
}

host_of() { sed -e 's|^[a-z][a-z0-9+.-]*://||' -e 's|/.*$||'; }

# The install's own base domain: `publicUrl` is the base host itself, `issuerUrl` is id.<base>.
live_base_domain() {
  local base
  base="$(configmap_value '.data.publicUrl' | host_of)"
  if [ -z "$base" ]; then
    base="$(configmap_value '.data.issuerUrl' | host_of | sed 's/^id\.//')"
  fi
  printf '%s' "$base"
}

# The value a missing key gets on this install, or nothing when it cannot be derived.
derive_key() {
  local issuer
  case "$1" in
    tokenEndpointInCluster)
      if [ "$(identity_mode)" = external ]; then
        # The external provider's endpoint is reachable from the pods as it is.
        configmap_value '.data.tokenEndpoint'
      else
        printf 'http://keycloak.%s.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/token' "$NAMESPACE"
      fi
      ;;
    trinoUrl)
      printf 'https://trino.%s.svc.cluster.local:8443' "$NAMESPACE"
      ;;
    tokenEndpoint)
      # Only the platform Keycloak's realm path is derivable; an external provider's
      # token_endpoint cannot be built from its issuer.
      if [ "$(identity_mode)" = external ]; then
        return 0
      fi
      issuer="$(configmap_value '.data.issuerUrl')"
      if [ -n "$issuer" ]; then
        printf '%s/protocol/openid-connect/token' "${issuer%/}"
      fi
      ;;
  esac
}

absent="$(missing)"
if [ -z "$absent" ]; then
  echo "identity-contract-preflight: OK (${KEYS[*]} present)"
  exit 0
fi

# Repair only the keys that are absent. The bootstrap rewrites the whole contract from
# BASE_DOMAIN, so it is the last resort, never the first repair (#3544).
read -r -a missing_keys <<< "$absent"
patch_data=""
bootstrap_key=""
for key in "${missing_keys[@]}"; do
  value="$(derive_key "$key")"
  if [ -z "$value" ]; then
    bootstrap_key="$key"
    break
  fi
  [ -z "$patch_data" ] || patch_data+=","
  patch_data+="\"${key}\":\"${value}\""
done

if [ -z "$bootstrap_key" ]; then
  echo "› ConfigMap stardelt-identity lacks ${absent}— patching only the missing key(s)"
  kubectl -n "$NAMESPACE" patch configmap stardelt-identity --type merge \
    -p "{\"data\":{${patch_data}}}" >/dev/null
else
  # The bootstrap would write the platform Keycloak's URLs into an external provider's
  # contract. Nothing in that mode can be repaired by guessing; stop.
  if [ "$(identity_mode)" = external ]; then
    echo "identity-contract-preflight: ConfigMap stardelt-identity lacks ${bootstrap_key} and the install uses an external identity provider; set the key in the chart values (identity.issuerUrl / identity.tokenEndpoint) and reinstall" >&2
    exit 1
  fi
  # The live ConfigMap is the install's own record of its host. `BASE_DOMAIN` from the
  # Makefile is not evidence of it: a partial upgrade passes the default without the
  # person naming a domain, and the old repair rewrote `publicUrl` to that default.
  live="$(live_base_domain)"
  if [ -n "$live" ]; then
    BASE_DOMAIN="$live"
  fi
  if [ -z "$BASE_DOMAIN" ]; then
    echo "identity-contract-preflight: ConfigMap stardelt-identity lacks ${bootstrap_key} and neither publicUrl/issuerUrl nor BASE_DOMAIN gives the base domain." >&2
    echo "  Run: NAMESPACE=${NAMESPACE} BASE_DOMAIN=<the base domain> bash scripts/identity-bootstrap.sh" >&2
    exit 1
  fi
  echo "› ConfigMap stardelt-identity lacks ${bootstrap_key} — running ${BOOTSTRAP} for BASE_DOMAIN=${BASE_DOMAIN}"
  NAMESPACE="$NAMESPACE" BASE_DOMAIN="$BASE_DOMAIN" bash "$BOOTSTRAP" >/dev/null
fi

absent="$(missing)"
if [ -n "$absent" ]; then
  echo "identity-contract-preflight: ${BOOTSTRAP} did not add ${absent}; refusing to render Trino" >&2
  exit 1
fi
echo "identity-contract-preflight: repaired (${KEYS[*]} present)"
