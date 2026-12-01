#!/usr/bin/env node
// The rewrites `scripts/ui-add.sh` applies to one generated shadcn/ui component
// (stardelt/stardelt#2614 phase 0e). Usage: node scripts/ui-add-rewrite.mjs <file>

import { readFileSync, writeFileSync } from 'node:fs'

// The lucide names the base-vega registry uses, and the Icon.tsx name each becomes.
const ICONS = {
  CheckIcon: 'check',
  ChevronDownIcon: 'chevron-down',
  ChevronRightIcon: 'chevron-right',
  ChevronUpIcon: 'chevron-up',
  CircleCheckIcon: 'circle-check',
  InfoIcon: 'info',
  Loader2Icon: 'loader',
  OctagonXIcon: 'octagon-x',
  SearchIcon: 'search',
  TriangleAlertIcon: 'triangle-alert',
  XIcon: 'x',
}

const file = process.argv[2]
if (!file) throw new Error('usage: node scripts/ui-add-rewrite.mjs <file>')

let source = readFileSync(file, 'utf8')

const importLine = /^import \{([^}]+)\} from "lucide-react"\n/m
// A component with no icons (tooltip, label) has nothing to rewrite here.
const match = source.match(importLine)
if (match) {
  for (const raw of match[1].split(',')) {
    const name = raw.trim()
    if (!name) continue
    const icon = ICONS[name]
    if (!icon) {
      throw new Error(
        `no Icon name for ${name}: add it to nova/frontend/src/components/Icon.tsx and to ICONS in this script`,
      )
    }
    source = source.replaceAll(`<${name}`, `<Icon name="${icon}"`)
  }
  source = source.replace(importLine, 'import { Icon } from "@/components/Icon"\n')
}

// shadcn's `accent` is the menu-hover background; ours is the brand colour. The token
// bridge (phase 0d) deliberately defines no `--color-accent-foreground`, so the generated
// class must not survive: `bg-accent` paints the brand, `text-accent-foreground` does not
// compile. Both become our own hover pair.
source = source.replaceAll('bg-accent', 'bg-bg-soft').replaceAll('text-accent-foreground', 'text-text')

writeFileSync(file, source)
console.log(`rewrote ${file}`)
