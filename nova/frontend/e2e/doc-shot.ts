import { copyFileSync, mkdirSync } from 'node:fs'
import { dirname } from 'node:path'
import { fileURLToPath } from 'node:url'
import type { Page } from '@playwright/test'

const tracked = (rel: string) => fileURLToPath(new URL(`../../docs/screenshots/${rel}`, import.meta.url))
const scratch = (rel: string) => fileURLToPath(new URL(`../test-results/docs-screenshots/${rel}`, import.meta.url))
const updating = () => process.env.UPDATE_DOC_SCREENSHOTS === '1'

/** Write a documentation screenshot; the tracked tree only on a deliberate update run. */
export async function docShot(page: Page, rel: string, options: Parameters<Page['screenshot']>[0] = {}) {
  const path = updating() ? tracked(rel) : scratch(rel)
  mkdirSync(dirname(path), { recursive: true })
  return page.screenshot({ ...options, animations: 'disabled', path })
}

/** Copy a shot another step took; the tracked tree only on a deliberate update run. */
export function docCopy(rel: string, src: string) {
  const dest = updating() ? tracked(rel) : scratch(rel)
  mkdirSync(dirname(dest), { recursive: true })
  copyFileSync(src, dest)
}
