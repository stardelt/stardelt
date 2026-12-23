import { test, expect, type Page, type Route } from '@playwright/test'

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

const MEMBER = { user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse', is_admin: false, groups: ['analysts'] }

const RUNNING = {
  id: 'run-1',
  conversation: 7,
  question: 'How many orders came in this week?',
  state: 'running',
  startedAt: '2026-12-21T22:00:00Z',
  endedAt: null,
  stepCount: 3,
  origin: 'ui',
  executor: 'inline',
  pendingAction: null,
}

const ANSWERED = {
  id: 'run-2',
  conversation: null,
  question: 'What tables hold sales?',
  state: 'answered',
  startedAt: '2026-12-21T21:00:00Z',
  endedAt: '2026-12-21T21:01:00Z',
  stepCount: 1,
  origin: 'mcp',
  executor: 'inline',
  pendingAction: null,
}

const AWAITING = {
  id: 'run-3',
  conversation: null,
  question: 'Drop the stale orders table',
  state: 'running',
  startedAt: '2026-12-21T22:10:00Z',
  endedAt: null,
  stepCount: 2,
  origin: 'autonomous',
  executor: 'pod',
  pendingAction: '00000000-0000-4000-8000-000000000001',
}

async function stub(
  page: Page,
  runs: () => unknown,
  onCancel?: (route: Route) => void,
) {
  await page.route('**/api/**', async (route) => {
    const req = route.request()
    const path = new URL(req.url()).pathname
    if (path === '/api/me') return json(route, MEMBER)
    if (path === '/api/settings') return json(route, {})
    if (path === '/api/ask/runs' && req.method() === 'GET') {
      return json(route, { runs: runs() })
    }
    if (/^\/api\/ask\/runs\/[^/]+\/cancel$/.test(path) && req.method() === 'POST') {
      if (onCancel) return onCancel(route)
      return json(route, RUNNING)
    }
    return json(route, [])
  })
}

test('lists running and answered jobs with Open and only a running job can be cancelled', async ({ page }) => {
  await stub(page, () => [RUNNING, ANSWERED])
  await page.goto('/agent/jobs')

  await expect(page.getByRole('heading', { name: 'Agent jobs' })).toBeVisible()
  const rows = page.locator('tbody tr')
  await expect(rows).toHaveCount(2)

  const running = rows.nth(0)
  await expect(running).toContainText(RUNNING.question)
  await expect(running).toContainText('running')
  await expect(running).toContainText('3')
  await expect(running.getByRole('link', { name: 'Open' })).toHaveAttribute('href', '/agent?conversation=7')
  await expect(running.getByRole('button', { name: 'Cancel' })).toBeVisible()

  await expect(running).toContainText('UI')
  await expect(running).not.toContainText('Pod')
  await expect(running).not.toContainText('Awaiting approval')
  await expect(running.getByRole('link', { name: 'Review approval' })).toHaveCount(0)

  const answered = rows.nth(1)
  await expect(answered).toContainText(ANSWERED.question)
  await expect(answered).toContainText('MCP')
  await expect(answered).toContainText('answered')
  await expect(answered).toContainText('1')
  await expect(answered.getByRole('link', { name: 'Open' })).toHaveAttribute('href', '/agent')
  await expect(answered.getByRole('button', { name: 'Cancel' })).toHaveCount(0)
})

test('a pod job awaiting approval shows origin, executor, status and the proposals link', async ({ page }) => {
  await stub(page, () => [AWAITING])
  await page.goto('/agent/jobs')

  const row = page.locator('tbody tr').nth(0)
  await expect(row.getByText('Autonomous', { exact: true })).toBeVisible()
  await expect(row.getByText('Pod', { exact: true })).toBeVisible()
  await expect(row.getByText('Awaiting approval', { exact: true })).toBeVisible()
  await expect(row.getByRole('link', { name: 'Review approval' })).toHaveAttribute('href', '/proposals')
})

test('Cancel posts to the cancel route and refreshes the job', async ({ page }) => {
  let cancelled = false
  const cancelledPaths: string[] = []
  await stub(
    page,
    () => [cancelled ? { ...RUNNING, state: 'cancelled' } : RUNNING, ANSWERED],
    (route) => {
      cancelledPaths.push(new URL(route.request().url()).pathname)
      cancelled = true
      return json(route, { ...RUNNING, state: 'cancelled' })
    },
  )
  await page.goto('/agent/jobs')

  await page.getByRole('button', { name: 'Cancel' }).click()

  expect(cancelledPaths).toEqual(['/api/ask/runs/run-1/cancel'])
  await expect(page.locator('tbody tr').nth(0)).toContainText('cancelled')
  await expect(page.getByRole('button', { name: 'Cancel' })).toHaveCount(0)
})

test('a cancelled or failed cancel request shows an alert and keeps the row', async ({ page }) => {
  await stub(page, () => [RUNNING], (route) =>
    json(route, { error: 'the Agent run already ended' }, 409),
  )
  await page.goto('/agent/jobs')

  await page.getByRole('button', { name: 'Cancel' }).click()

  await expect(page.getByRole('alert')).toContainText('the Agent run already ended')
  await expect(page.locator('tbody tr')).toHaveCount(1)
  await expect(page.getByRole('button', { name: 'Cancel' })).toBeEnabled()
})

test('no jobs shows the empty state', async ({ page }) => {
  await stub(page, () => [])
  await page.goto('/agent/jobs')

  await expect(page.getByText('No Agent jobs yet')).toBeVisible()
  await expect(page.locator('table')).toHaveCount(0)
})
