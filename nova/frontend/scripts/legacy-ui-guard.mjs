#!/usr/bin/env node
// Keeps the legacy UI primitives out (stardelt/stardelt#2614 phase 1): buttons go through the
// `raised` Button variant, and menus and dialogs through `components/ui/`, never a
// hand-written `.btn-ghost`, a `role="menu"`-style attribute, a `<dialog>` element or
// `showModal(`.

import { readdirSync, readFileSync } from 'node:fs'
import { dirname, join, relative, sep } from 'node:path'
import { fileURLToPath } from 'node:url'

const frontend = join(dirname(fileURLToPath(import.meta.url)), '..')
const override = process.argv[2]
const root = override ?? join(frontend, 'src')
// The generated primitives in components/ui/ are exactly where native dialogs and menu roles
// are allowed, so the default walk skips them; an override root is scanned whole.
const skipUi = override === undefined

const RULES = [
  { name: 'btn-ghost', re: /btn-ghost/ },
  { name: 'role="menu"', re: /role=(?:"menu"|'menu')/ },
  { name: 'role="listbox"', re: /role=(?:"listbox"|'listbox')/ },
  { name: 'role="combobox"', re: /role=(?:"combobox"|'combobox')/ },
  { name: '<dialog', re: /<dialog\b/ },
  { name: 'showModal(', re: /showModal\(/ },
]

function* filesIn(dir) {
  const entries = readdirSync(dir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))
  for (const entry of entries) {
    const path = join(dir, entry.name)
    if (entry.isDirectory()) {
      if (skipUi && relative(root, path).split(sep).join('/') === 'components/ui') continue
      yield* filesIn(path)
    } else if (entry.name.endsWith('.ts') || entry.name.endsWith('.tsx')) {
      yield path
    }
  }
}

let hits = 0
for (const path of filesIn(root)) {
  // An override root is echoed as given (so a scratch directory reads plainly); the default
  // root is shown relative to the frontend directory.
  const shown = skipUi ? relative(frontend, path) : path
  readFileSync(path, 'utf8')
    .split('\n')
    .forEach((line, index) => {
      const trimmed = line.trimStart()
      if (trimmed.startsWith('//') || trimmed.startsWith('*') || trimmed.startsWith('/*')) return
      for (const rule of RULES) {
        if (!rule.re.test(line)) continue
        hits += 1
        console.log(`${shown}:${index + 1}: ${rule.name}`)
      }
    })
}

if (hits > 0) {
  console.log(`legacy-ui-guard: ${hits} finding(s)`)
  process.exit(1)
}
