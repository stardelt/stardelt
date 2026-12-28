import { test, expect, type Page, type Route } from '@playwright/test'

// The python task on the pipeline page (stardelt/stardelt#14 slice 4): the Tasks list names the
// `.py` file, its version and the parameters a run passes, and a task that names no file shows
// only its badge — never a `Python —` line.

const ME = { user: 'e2e', auth_mode: 'static-dev', demo: false, warehouse: '', groups: ['sales'] }

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

function detail(tasks: unknown[]) {
  return {
    name: 'training',
    namespace: 'stardelt',
    ownerGroup: 'sales',
    canRun: true,
    canEdit: true,
    schedule: '0 2 * * * (Europe/Berlin)',
    paused: false,
    loaded: true,
    nextRun: null,
    state: 'idle',
    lastRun: null,
    tasks,
    runAs: 'sp-sales',
    concurrency: 'Forbid',
    createdAt: '2026-11-01T09:00:00Z',
    options: { retries: 1, backoffMinutes: 5, timeoutMinutes: 120, concurrency: 'Forbid' },
    runs: [],
    params: {},
    retries: null,
    notify: { onFailure: [] },
  }
}

async function open(page: Page, tasks: unknown[]) {
  await page.route('**/api/**', (route) => {
    const url = new URL(route.request().url())
    if (url.pathname === '/api/me') return json(route, ME)
    if (url.pathname === '/api/pipelines/stardelt/training') return json(route, detail(tasks))
    return json(route, [])
  })
  await page.goto('/pipelines/stardelt/training')
  return page.locator('section', { has: page.getByRole('heading', { name: 'Tasks' }) })
}

test('a python task shows its file, version and parameters', async ({ page }) => {
  const tasks = await open(page, [
    {
      name: 'enrich',
      kind: 'python',
      pythonFile: 'enrich.py',
      pythonObjectVersion: '671ba4bb597f8ed679e5eacad127c706',
      pythonParams: { day: '2026-12-01' },
    },
  ])
  // The detail page opens on Flow at desktop width; the List tab carries the task details.
  await page.getByRole('tab', { name: 'List' }).click()

  await expect(tasks.getByText(/^Python enrich\.py · version 671ba4bb$/)).toBeVisible()
  await expect(tasks.getByText('day', { exact: true })).toBeVisible()
  await expect(tasks.getByText('2026-12-01', { exact: true })).toBeVisible()
})

test('a python task without a file shows only its badge', async ({ page }) => {
  const tasks = await open(page, [{ name: 'enrich', kind: 'python' }])

  await expect(tasks.getByText('python', { exact: true })).toBeVisible()
  await expect(tasks.getByText(/^Python/)).toHaveCount(0)
})
