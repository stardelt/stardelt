#!/usr/bin/env node
// Keeps the legacy UI primitives out (stardelt/stardelt#2614 phase 1) and holds the rest of the
// migration to a ratchet (#3111 N1): buttons go through the `raised` Button variant, menus and
// dialogs through `components/ui/`, and the counts in `legacy-ui-baseline.json` may only go down.
//
//   node scripts/legacy-ui-guard.mjs            check: bans, then the ratchet
//   node scripts/legacy-ui-guard.mjs --update   write the current counts into the baseline
//   node scripts/legacy-ui-guard.mjs <dir>      bans only, over a scratch directory (the guard's own test)

import { readdirSync, readFileSync, writeFileSync } from 'node:fs'
import { dirname, join, relative, sep } from 'node:path'
import { fileURLToPath } from 'node:url'

const frontend = join(dirname(fileURLToPath(import.meta.url)), '..')
const update = process.argv[2] === '--update'
const override = update ? undefined : process.argv[2]
const root = override ?? join(frontend, 'src')
// The generated primitives in components/ui/ are exactly where native dialogs and menu roles
// are allowed, so the default walk skips them; an override root is scanned whole.
const skipUi = override === undefined
const baselineFile = join(frontend, 'scripts', 'legacy-ui-baseline.json')

const RULES = [
  { name: 'btn-ghost', re: /btn-ghost/ },
  { name: 'role="menu"', re: /role=(?:"menu"|'menu')/ },
  { name: 'role="listbox"', re: /role=(?:"listbox"|'listbox')/ },
  { name: 'role="combobox"', re: /role=(?:"combobox"|'combobox')/ },
  { name: '<dialog', re: /<dialog\b/ },
  { name: 'showModal(', re: /showModal\(/ },
]

// The ratchet (#3111 §5.3): what is still hand-rolled. Each entry counts its hits in one line;
// `skip` says which files hold the component the pattern is allowed in.
const CLASS_TOKENS = ['card', 'input', 'label', 'badge', 'th', 'td']
const STRING = /(['"`])((?:\\.|(?!\1).)*)\1/g
const RATCHET = [
  ...CLASS_TOKENS.map((token) => ({
    name: `class .${token}`,
    count: (line) => {
      let n = 0
      for (const m of line.matchAll(STRING)) n += m[2].split(/\s+/).filter((t) => t === token).length
      return n
    },
  })),
  { name: '<select', count: (line) => (line.match(/<select\b/g) ?? []).length },
  {
    name: 'role="alert" outside ErrorBox',
    skip: (file) => file.endsWith('/ErrorBox.tsx'),
    count: (line) => (line.match(/role=(?:"alert"|'alert')/g) ?? []).length,
  },
  {
    name: 'raw palette colour',
    count: (line) =>
      (line.match(/\b(?:bg|text|border|ring|fill|stroke|from|to)-(?:red|amber|emerald|green|sky|blue|violet|yellow|orange|rose|slate|gray|zinc)-\d{2,3}\b/g) ?? []).length,
  },
  { name: 'Button with px-/py-', count: (line) => (/<Button\b[^>]*\b(?:px|py)-\d/.test(line) ? 1 : 0) },
  { name: 'text-[10px]', count: (line) => line.split('text-[10px]').length - 1 },
  { name: 'odd radius', count: (line) => (line.match(/rounded-\[(?:2|4|6|12)px\]/g) ?? []).length },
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
// pattern → file → hits, for the files that have any.
const counts = Object.fromEntries(RATCHET.map((rule) => [rule.name, {}]))
for (const path of filesIn(root)) {
  // An override root is echoed as given (so a scratch directory reads plainly); the default
  // root is shown relative to the frontend directory.
  const shown = skipUi ? relative(frontend, path) : path
  const inSrc = relative(root, path).split(sep).join('/')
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
      if (!skipUi) return
      for (const rule of RATCHET) {
        if (rule.skip?.(inSrc)) continue
        const n = rule.count(line)
        if (n > 0) counts[rule.name][inSrc] = (counts[rule.name][inSrc] ?? 0) + n
      }
    })
}

if (hits > 0) {
  console.log(`legacy-ui-guard: ${hits} finding(s)`)
  process.exit(1)
}
if (!skipUi) process.exit(0)

if (update) {
  writeFileSync(baselineFile, `${JSON.stringify(counts, null, 2)}\n`)
  console.log(`legacy-ui-guard: baseline written (${Object.keys(counts).length} patterns)`)
  process.exit(0)
}

// The gate is the total per pattern, so code that moves from one file to another passes; the
// per-file counts only say where to look when a total grew.
const baseline = JSON.parse(readFileSync(baselineFile, 'utf8'))
const total = (byFile) => Object.values(byFile).reduce((sum, n) => sum + n, 0)
let grew = false
let stale = false
for (const rule of RATCHET) {
  const now = counts[rule.name]
  const allowed = baseline[rule.name] ?? {}
  const [n, max] = [total(now), total(allowed)]
  if (n > max) {
    grew = true
    console.log(`legacy-ui-guard: ${rule.name}: ${n} > baseline ${max}; more than before in:`)
    for (const [file, k] of Object.entries(now)) {
      if (k > (allowed[file] ?? 0)) console.log(`  src/${file}: ${k} (baseline ${allowed[file] ?? 0})`)
    }
  } else if (n < max) {
    stale = true
    console.log(`legacy-ui-guard: ${rule.name}: ${n} < baseline ${max}`)
  }
}
if (grew) {
  console.log('legacy-ui-guard: a hand-rolled pattern grew; use the components/ui primitive instead (#3111)')
  process.exit(1)
}
// A lower count is the goal, not a failure: it only asks for the baseline to follow.
if (stale) console.log('legacy-ui-guard: counts went down; run `npm run lint:legacy-ui -- --update` and commit scripts/legacy-ui-baseline.json')
console.log('legacy-ui-guard: clean')
