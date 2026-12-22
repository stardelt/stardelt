import { fileURLToPath } from 'node:url'
import { expect, test, type Locator, type Page, type Route } from '@playwright/test'
import { docCopy } from './doc-shot'

// The page against the real backend in its no-cluster dev mode (`playwright.config.ts`):
// `state.kube` is None, so `GET /api/compute` answers an empty list — there is no shared
// server to imply a row (stardelt/stardelt#1829).

test('the Compute page says there is no cluster in the no-cluster dev mode', async ({ page }) => {
  await page.goto('/compute')
  // The header names the page (#337): without the map entry it reads "Not found".
  await expect(page.locator('header')).toContainText('Compute')
  const main = page.locator('main')
  await expect(main.getByRole('heading', { name: 'Compute' })).toBeVisible()
  await expect(main.getByText('No compute clusters')).toBeVisible()
  await expect(page.getByRole('button', { name: 'Start' })).toHaveCount(0)
})

test('the sidebar row Workspace opens Compute', async ({ page }) => {
  await page.goto('/')
  await page.locator('#primary-nav').getByRole('link', { name: 'Workspace' }).click()
  await expect(page.locator('main').getByRole('heading', { name: 'Compute' })).toBeVisible()
})

test('an administrator opens the new-cluster dialog and it validates a bad name', async ({ page }) => {
  await page.goto('/compute')
  await page.getByRole('button', { name: 'New cluster' }).click()
  const dialog = page.getByRole('dialog')
  await expect(dialog.getByRole('heading', { name: 'New cluster' })).toBeVisible()
  await dialog.getByLabel('Name', { exact: true }).fill('Bad Name')
  await expect(dialog.getByText(/use lower-case letters, digits and dashes/)).toBeVisible()
  await expect(dialog.getByRole('button', { name: 'Save' })).toBeDisabled()
  await page.keyboard.press('Escape')
  await expect(dialog).toHaveCount(0)
})

test('the new-cluster dialog validates the viewers field', async ({ page }) => {
  await page.goto('/compute')
  await page.getByRole('button', { name: 'New cluster' }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByLabel('Viewers').fill('not a group')
  await expect(dialog.getByText(/a group of your sign-in provider/)).toBeVisible()
  await expect(dialog.getByRole('button', { name: 'Save' })).toBeDisabled()
  await dialog.getByLabel('Viewers').fill('visitors, analytics')
  await expect(dialog.getByText(/a group of your sign-in provider/)).toHaveCount(0)
  await page.keyboard.press('Escape')
})

test('the new-cluster dialog submits idleStopMinutes 0 (never stops)', async ({ page }) => {
  let sent: { idleStopMinutes?: number } | null = null
  await page.route('**/api/admin/compute/*', (route) => {
    sent = route.request().postDataJSON()
    return route.fulfill({ status: 200, contentType: 'application/json', body: '{}' })
  })
  await page.goto('/compute')
  await page.getByRole('button', { name: 'New cluster' }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByLabel('Name', { exact: true }).fill('never')
  // The owner field has no label of its own; the label names the group/user select beside it.
  await dialog
    .locator('label', { hasText: 'Owner' })
    .locator('xpath=..')
    .locator('input')
    .fill('analytics')
  await dialog.getByLabel('Idle minutes').fill('0')
  await expect(dialog.getByText('0 to 1440 minutes')).toHaveCount(0)
  await expect(dialog.getByText(/0 never stops/)).toBeVisible()
  await dialog.getByRole('button', { name: 'Save' }).click()
  await expect.poll(() => sent?.idleStopMinutes).toBe(0)
  await expect(dialog).toHaveCount(0)
})

test('the new-cluster dialog is reachable by keyboard and Escape returns focus', async ({ page }) => {
  await page.goto('/compute')
  const opener = page.getByRole('button', { name: 'New cluster' })
  await opener.focus()
  await page.keyboard.press('Enter')
  const dialog = page.getByRole('dialog', { name: 'New cluster' })
  const name = dialog.getByLabel('Name', { exact: true })
  await expect(name).toBeFocused()
  // A valid name and an owner enable Save; Cancel then Save are the last two controls.
  await page.keyboard.type('keyboard-cluster')
  await dialog
    .locator('label', { hasText: 'Owner' })
    .locator('xpath=..')
    .locator('input')
    .fill('analytics')
  await name.focus()
  await expect(dialog.getByRole('button', { name: 'Save' })).toBeEnabled()
  const save = dialog.getByRole('button', { name: 'Save' })
  // Save is the last control; a focus guard can take the first backwards Tab and hand
  // focus on asynchronously, so each press settles before the next one.
  await shiftTabUntilFocused(page, save)
  await expect(save).toBeFocused()
  await page.keyboard.press('Escape')
  await expect(dialog).toHaveCount(0)
  await expect(opener).toBeFocused()
})

test('a cluster that never stops says so on its card', async ({ page }) => {
  await page.route('**/api/compute', (route) =>
    json(route, {
      clusters: [
        {
          name: 'never', displayName: null, kind: 'cluster',
          owner: { group: 'analytics', user: null }, ownerMine: true,
          size: 'small', runtime: 'spark-4.1-py3.13', phase: 'Running',
          canUse: true, canAct: true, viewers: [], idleStopMinutes: 0, maxExecutors: 2,
        },
      ],
    }),
  )
  await page.goto('/compute')
  const card = page.locator('article').filter({ hasText: 'never' })
  await expect(card.getByText('Never stops when idle')).toBeVisible()
  await expect(card.getByText(/Stops after 0 min/)).toHaveCount(0)
})

// Compute → SQL (#605): the class this person's queries run in, and every class the engine
// defines. The sidebar card no longer carries the class.

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

/** An absolute path, so the screenshot lands in the repository from any working directory. */
const here = (path: string) => fileURLToPath(new URL(path, import.meta.url))

const ME = { user: 'bob', auth_mode: 'oidc', demo: false, warehouse: 'warehouse', is_admin: true, groups: ['admins'] }

const ROWS = [
  {
    name: 'small', displayName: null, size: 'xs', running: 1, queued: 0, memoryShare: '10%',
    default: true, canUse: true, yours: true,
    scale: { phase: 'Stopped', workers: 0, queriesInFlight: 0, lastQueryAt: '2026-11-16T06:00:00Z' },
  },
  {
    name: 'large', displayName: 'Large', size: 'large', running: 1, queued: 0, memoryShare: '40%',
    default: false, canUse: true, yours: false,
    scale: { phase: 'Starting', workers: 1, queriesInFlight: 2 },
  },
]

test('the SQL tab lists the classes, yours first', async ({ page }) => {
  await page.route('**/api/me', (route) => json(route, ME))
  await page.route('**/api/warehouses', (route) => json(route, ROWS))
  await page.setViewportSize({ width: 1280, height: 800 })
  await page.addInitScript(() => {
    try {
      localStorage.setItem('stardelt-nova:theme', 'dark')
    } catch {
      /* ignore */
    }
  })
  await page.goto('/compute?tab=sql')
  const main = page.locator('main')
  await expect(page.getByRole('tab', { name: 'SQL' })).toHaveAttribute('aria-selected', 'true')
  await expect(main.getByText('One shared SQL engine; resource classes set concurrency and memory share per group.')).toBeVisible()
  await expect(main.getByText('Shared SQL engine', { exact: true })).toBeVisible()
  await expect(main.getByText('Stopped', { exact: true })).toBeVisible()
  await expect(main.getByRole('columnheader')).toHaveText(['Class', 'Size', 'Limits', 'Access'])
  await expect(main.getByRole('columnheader', { name: 'State' })).toHaveCount(0)
  const small = main.getByRole('row', { name: /^small/ })
  await expect(small.getByText('yours', { exact: true })).toBeVisible()
  const large = main.getByRole('row', { name: /Large/ })
  await expect(large).toBeVisible()
  await expect(main.getByText('Start now')).toBeVisible()
  await page.screenshot({ path: here('test-results/compute-sql-1280-dark.png'), fullPage: true })
  docCopy('compute-sql/compute-sql-1280-dark.png', here('test-results/compute-sql-1280-dark.png'))
})

test('the sidebar card no longer shows the SQL class', async ({ page }) => {
  await page.goto('/')
  await expect(page.locator('#primary-nav').locator('..').getByText(/^SQL: /)).toHaveCount(0)
})

// A dialog's focus guard can take the first backwards Tab and hand focus on a moment later;
// let two frames pass so the next press starts from where focus really is.
async function shiftTabUntilFocused(page: Page, target: Locator): Promise<void> {
  for (let i = 0; i < 4; i += 1) {
    if (await target.evaluate((el) => el === document.activeElement)) return
    await page.keyboard.press('Shift+Tab')
    await page.evaluate(
      () => new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve))),
    )
  }
}
