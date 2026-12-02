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

// cmdk writes `data-selected="false"` on every row, and Tailwind's `data-selected:`
// matches the attribute's presence, not its value, so the generated command item paints
// every row as selected. The value form paints the active row only. shadcn's `accent` is
// the menu-hover fill and ours is the brand colour, so a focused or highlighted row gets
// the brand at 15%, not the full colour. Runs before the `bg-accent` rule below, which
// would otherwise turn these two into the `bg-bg-soft` hover pair (stardelt/stardelt#2864).
const CLASS_REWRITES = [
  ['data-selected:', 'data-[selected=true]:'],
  ['focus:bg-accent', 'focus:bg-accent/15'],
  ['data-[highlighted]:bg-accent', 'data-[highlighted]:bg-accent/15'],
]
for (const [from, to] of CLASS_REWRITES) source = source.replaceAll(from, to)

// shadcn's `accent` is the menu-hover background; ours is the brand colour. The token
// bridge (phase 0d) deliberately defines no `--color-accent-foreground`, so the generated
// class must not survive: `bg-accent` paints the brand, `text-accent-foreground` does not
// compile. Both become our own hover pair. `/15` is the tint written above, kept.
source = source.replace(/bg-accent(?!\/15)/g, 'bg-bg-soft').replaceAll('text-accent-foreground', 'text-text')

// shadcn's `sonner` component reads next-themes; Nova has its own four-theme store, and
// graphite/silver are not Sonner themes. The registry also ships success/error icons, a
// radius and a `cn-toast` class list this repository does not paint. Without this,
// `nova/frontend/scripts/ui-add.sh sonner` writes a file that no longer matches the
// repository (stardelt/stardelt#2614 phase 1 slice 5). The doc comment is the one the
// committed component carries.
const SONNER_DOC = [
  '/**',
  " * Sonner's toaster on our tokens (stardelt/stardelt#2614 phase 1 slice 5): the phase 0d",
  ' * bridge paints it from `--popover` and `--border`, and the four themes map onto the two',
  ' * Sonner knows — dark and graphite are dark, light and silver are light.',
  ' */',
  '',
].join('\n')

if (source.includes('next-themes')) {
  source = source
    .replace(/^import \{ useTheme \} from "next-themes"$/m, 'import { useTheme } from "@/theme"')
    .replaceAll('const { theme = "system" } = useTheme()', 'const theme = useTheme()')
    .replaceAll(
      'theme={theme as ToasterProps["theme"]}',
      'theme={theme === "dark" || theme === "graphite" ? "dark" : "light"}',
    )
    // Not one of our toasts: the registry icon set, its import, the radius and the class list.
    .replace(/^import \{ Icon \} from "@\/components\/Icon"\n/m, '')
    .replace(/^ {6}icons=\{\{\n[\s\S]*?^ {6}\}\}\n/m, '')
    .replace(/^ {10}"--border-radius": "var\(--radius\)",\n/m, '')
    .replace(/^ {6}toastOptions=\{\{\n[\s\S]*?^ {6}\}\}\n/m, '')
    // The React namespace is not imported; import the type it named instead, in the order
    // the committed file lists its imports.
    .replace('} as React.CSSProperties', '} as CSSProperties')
    .replace(/^import \{ useTheme \} from "@\/theme"\n/m, '')
    .replace(
      'import { Toaster as Sonner, type ToasterProps } from "sonner"',
      'import type { CSSProperties } from "react"\nimport { Toaster as Sonner, type ToasterProps } from "sonner"\nimport { useTheme } from "@/theme"',
    )
    .replace('const Toaster = ({ ...props }: ToasterProps) => {', `${SONNER_DOC}const Toaster = ({ ...props }: ToasterProps) => {`)
}
if (source.includes('next-themes')) {
  throw new Error('sonner: the generated file still names next-themes; update this rewrite')
}

writeFileSync(file, source)
console.log(`rewrote ${file}`)
