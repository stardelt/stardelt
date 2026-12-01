#!/usr/bin/env bash
# Add one shadcn/ui component the one way this repository does it
# (stardelt/stardelt#2614 phase 0e). Usage: scripts/ui-add.sh <component>
#   cd nova/frontend && scripts/ui-add.sh dropdown-menu
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

SHADCN_VERSION=4.23.1
component="${1:?usage: scripts/ui-add.sh <component>   for example: dropdown-menu}"

if [ ! -f components.json ]; then
  echo "components.json is missing: phase 0c (stardelt/stardelt#2629) has not landed" >&2
  exit 1
fi

npx -y "shadcn@$SHADCN_VERSION" add "$component" --yes --overwrite
node scripts/ui-add-rewrite.mjs "src/components/ui/$component.tsx"
npx tsc --noEmit
