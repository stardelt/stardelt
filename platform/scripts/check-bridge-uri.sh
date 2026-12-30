#!/usr/bin/env bash
# One source for the bridge's policy paths (stardelt-platform#359).
#
#   make lint
#
# `scripts/lib/bridge.sh` holds the paths Trino is configured with. The
# replay, the latency probe and the capture read them from there; this check
# makes sure `helm-values/trino-identity.yaml` — the file that configures Trino
# — agrees. Without it the replay could keep passing while the engine asks a
# different path (which is exactly what the switch #311 changes).
#
# The values file may not carry the OPA authorizer at all (an install without
# the switch): then there is nothing to compare and the check says so. Once the
# file names an OPA policy path, all four (allow, batch, row filters, column
# masks) must match.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."

VALUES="helm-values/trino-identity.yaml"

# shellcheck source=lib/bridge.sh disable=SC1091
. "$SCRIPT_DIR/lib/bridge.sh"

batched="${BRIDGE_BATCH_PATH#/v1/data/}"
allow="${BRIDGE_ALLOW_PATH#/v1/data/}"
row_filters="${BRIDGE_ROW_FILTERS_PATH#/v1/data/}"
column_masks="${BRIDGE_COLUMN_MASKS_PATH#/v1/data/}"

fail() { echo "check-bridge-uri: $*" >&2; exit 1; }

[ -f "$VALUES" ] || fail "$VALUES is missing"

declared_batched="$(sed -n 's|^[[:space:]]*opa\.policy\.batched-uri=.*/v1/data/\([^[:space:]]*\)$|\1|p' "$VALUES" | sort -u)"
declared_allow="$(sed -n 's|^[[:space:]]*opa\.policy\.uri=.*/v1/data/\([^[:space:]]*\)$|\1|p' "$VALUES" | sort -u)"
declared_row_filters="$(sed -n 's|^[[:space:]]*opa\.policy\.row-filters-uri=.*/v1/data/\([^[:space:]]*\)$|\1|p' "$VALUES" | sort -u)"
declared_column_masks="$(sed -n 's|^[[:space:]]*opa\.policy\.column-masking-uri=.*/v1/data/\([^[:space:]]*\)$|\1|p' "$VALUES" | sort -u)"

if [ -z "$declared_batched" ] && [ -z "$declared_allow" ] && [ -z "$declared_row_filters" ] && [ -z "$declared_column_masks" ]; then
  echo "check-bridge-uri: $VALUES names no OPA policy path (the switch is not applied) — nothing to compare"
  exit 0
fi

[ "$declared_batched" = "$batched" ] \
  || fail "$VALUES: opa.policy.batched-uri must end in /v1/data/$batched (scripts/lib/bridge.sh BRIDGE_BATCH_PATH), found '${declared_batched:-none}'"
[ "$declared_allow" = "$allow" ] \
  || fail "$VALUES: opa.policy.uri must end in /v1/data/$allow (scripts/lib/bridge.sh BRIDGE_ALLOW_PATH), found '${declared_allow:-none}'"
[ "$declared_row_filters" = "$row_filters" ] \
  || fail "$VALUES: opa.policy.row-filters-uri must end in /v1/data/$row_filters (scripts/lib/bridge.sh BRIDGE_ROW_FILTERS_PATH), found '${declared_row_filters:-none}'"
[ "$declared_column_masks" = "$column_masks" ] \
  || fail "$VALUES: opa.policy.column-masking-uri must end in /v1/data/$column_masks (scripts/lib/bridge.sh BRIDGE_COLUMN_MASKS_PATH), found '${declared_column_masks:-none}'"

echo "check-bridge-uri: OK — $VALUES asks /v1/data/$allow, /v1/data/$batched, /v1/data/$row_filters and /v1/data/$column_masks"
