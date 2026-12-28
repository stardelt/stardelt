import { expect, test, type Page, type Route } from '@playwright/test'

// The Flow view of a pipeline (stardelt/stardelt#4125): triggers and connections on the left,
// tasks in the middle, written tables on the right, with the latest run's task states overlaid.
// Every `/api/**` call is stubbed.

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

const ME = {
  user: 'alice', auth_mode: 'dev', demo: false, warehouse: 'warehouse',
  is_admin: false, groups: ['analytics'],
}

const RUN_ID = 'scheduled__2026-12-28T08:00:00+00:00'
const RUN = {
  runId: RUN_ID, state: 'running', type: 'scheduled', logicalDate: null,
  startedAt: '2026-12-28T08:00:00Z', endedAt: null, durationSeconds: 12,
  triggeredBy: 'timetable', note: null,
}

const PIPELINE = {
  name: 'flow-demo', namespace: 'stardelt', ownerGroup: 'analytics',
  description: null, canRun: true, canEdit: true,
  schedule: '0 8 * * *', paused: false, loaded: true, nextRun: null,
  state: 'running', lastRun: RUN,
  triggers: [{ tablesUpdated: ['warehouse.raw.events'], mode: 'any' }],
  tasks: [
    {
      name: 'bronze_load', kind: 'sql', connection: 'warehouse-pg',
      writes: ['warehouse.bronze.orders'],
    },
    {
      name: 'silver_clean', kind: 'spark-pipeline', dependsOn: ['bronze_load'],
      writes: ['warehouse.silver.orders'], project: 'silver',
    },
    {
      name: 'report', kind: 'notebook', connection: 'warehouse-pg', dependsOn: ['silver_clean'],
    },
  ],
  runAs: 'pipeline-analytics', concurrency: 'Forbid', publish: 'direct',
  createdAt: null, runs: [RUN], params: {}, retries: null,
  options: { retries: 0, backoffMinutes: 5, timeoutMinutes: 60, concurrency: 'Forbid' },
  notify: null,
}

const RUN_DETAIL = {
  run: RUN,
  tasks: [
    {
      taskId: 'bronze_load', state: 'success', tryNumber: 1,
      startedAt: '2026-12-28T08:00:01Z', endedAt: '2026-12-28T08:00:21Z',
      durationSeconds: 20, operator: 'SQLExecuteQueryOperator',
    },
    {
      taskId: 'silver_clean', state: 'running', tryNumber: 1,
      startedAt: '2026-12-28T08:00:22Z', endedAt: null,
      durationSeconds: null, operator: 'SparkSubmitOperator',
    },
  ],
}

const EMPTY_FLOW = {
  namespace: 'stardelt', name: 'flow-demo', days: 30, truncated: false,
  inputs: [], outputs: [], tasks: [],
}

const OBSERVED_FLOW = {
  namespace: 'stardelt', name: 'flow-demo', days: 30, truncated: false,
  inputs: ['warehouse.raw.events', 'warehouse.raw.untracked'],
  outputs: [
    'warehouse.bronze.orders', 'warehouse.silver.orders',
    'warehouse.gold.report', 'warehouse.archive.done',
  ],
  tasks: [
    {
      task: 'bronze_load', reads: ['warehouse.raw.events'],
      writes: ['warehouse.bronze.orders'], lastSeen: '2026-12-28T08:00:20Z',
    },
    {
      task: 'silver_clean', reads: ['warehouse.bronze.orders'],
      writes: ['warehouse.silver.orders'], lastSeen: '2026-12-28T08:00:30Z',
    },
    {
      task: 'report', reads: ['warehouse.silver.orders'],
      writes: ['warehouse.gold.report'], lastSeen: '2026-12-28T08:00:40Z',
    },
  ],
}

async function open(
  page: Page,
  viewport: { width: number; height: number },
  flow: unknown = EMPTY_FLOW,
  flowStatus = 200,
) {
  const runPath = `/api/pipelines/stardelt/flow-demo/runs/${RUN_ID}`
  const flowPath = '/api/pipelines/stardelt/flow-demo/flow'
  await page.route('**/api/**', (route) => {
    const url = new URL(route.request().url())
    const path = decodeURIComponent(url.pathname)
    if (url.pathname === '/api/me') return json(route, ME)
    if (url.pathname === '/api/pipelines/stardelt/flow-demo') return json(route, PIPELINE)
    if (path === flowPath) return json(route, flow, flowStatus)
    if (path === runPath) return json(route, RUN_DETAIL)
    if (path === `${runPath}/queries`) return json(route, { queries: [] })
    return json(route, [])
  })
  await page.setViewportSize(viewport)
  await page.addInitScript(() => {
    try {
      localStorage.setItem('stardelt-nova:theme', 'dark')
    } catch {
      /* ignore */
    }
  })
  await page.goto('/pipelines/stardelt/flow-demo')
}

test('desktop starts on Flow with tasks, assets and run statuses', async ({ page }) => {
  await open(page, { width: 1280, height: 800 })

  await expect(page.getByRole('tab', { name: 'Flow' })).toHaveAttribute('aria-selected', 'true')

  await expect(page.getByTitle('bronze_load')).toBeVisible()
  await expect(page.getByTitle('silver_clean')).toBeVisible()
  await expect(page.getByRole('link', { name: /warehouse\.raw\.events/ })).toBeVisible()
  await expect(page.getByRole('link', { name: /warehouse\.bronze\.orders/ })).toBeVisible()
  const silver = page.getByRole('link', { name: /warehouse\.silver\.orders/ })
  await expect(silver).toBeVisible()
  await expect(silver).toHaveAttribute('href', '/catalog?catalog=warehouse&ns=silver&tbl=orders')

  await expect(page.getByTitle('bronze_load').getByText('Succeeded')).toBeVisible()
  await expect(page.getByTitle('silver_clean').getByText('Running')).toBeVisible()
  await expect(page.getByText('Latest run', { exact: true })).toBeVisible()
})

test('observed flow adds reads and writes for a task with no declared writes', async ({ page }) => {
  await open(page, { width: 1280, height: 800 }, OBSERVED_FLOW)

  await expect(page.getByRole('button', { name: 'Task report' })).toBeVisible()
  await expect(page.getByRole('link', { name: /warehouse\.gold\.report/ })).toBeVisible()
  await expect(page.getByRole('link', { name: /Input warehouse\.raw\.untracked/ })).toBeVisible()
  await expect(page.getByRole('link', { name: /Table warehouse\.archive\.done/ })).toBeVisible()
  await expect(page.getByRole('link', { name: /warehouse\.silver\.orders/ })).toBeVisible()

  // Observed edges carry their own marker; unattributed inputs/outputs add no edges.
  await expect(page.locator('.flow-edge-observed')).toHaveCount(3)
  await expect(page.locator('.flow-edge-declared')).toHaveCount(5)
  await expect(page.locator('.flow-edge-order')).toHaveCount(2)
  await expect(page.locator('.react-flow__edge')).toHaveCount(10)
})

test('a 503 from the flow endpoint falls back to the declared graph', async ({ page }) => {
  await open(
    page,
    { width: 1280, height: 800 },
    { error: 'the state store is not configured' },
    503,
  )

  await expect(page.getByTitle('bronze_load')).toBeVisible()
  await expect(page.getByTitle('silver_clean')).toBeVisible()
  await expect(page.getByRole('link', { name: /warehouse\.raw\.events/ })).toBeVisible()
  await expect(page.getByRole('link', { name: /warehouse\.bronze\.orders/ })).toBeVisible()
  await expect(page.getByRole('link', { name: /warehouse\.silver\.orders/ })).toBeVisible()
  await expect(page.getByRole('link', { name: /warehouse\.gold\.report/ })).toHaveCount(0)
  await expect(page.getByText('Showing declared flow only.')).toBeVisible()
  await expect(page.getByRole('alert')).toBeVisible()
})

test('clicking a written table opens it in the catalog', async ({ page }) => {
  await open(page, { width: 1280, height: 800 })
  await page.getByRole('link', { name: /warehouse\.silver\.orders/ }).click()
  await expect(page).toHaveURL(/\/catalog\?catalog=warehouse&ns=silver&tbl=orders$/)
})

test('List switches to the existing task list with its details', async ({ page }) => {
  await open(page, { width: 1280, height: 800 })
  await page.getByRole('tab', { name: 'List' }).click()
  await expect(page.getByRole('tab', { name: 'List' })).toHaveAttribute('aria-selected', 'true')
  await expect(page.getByTitle('bronze_load')).toHaveCount(0)
  await expect(page.getByText('bronze_load', { exact: true })).toBeVisible()
  await expect(page.getByText('silver_clean', { exact: true })).toBeVisible()
  await expect(page.getByText('sql', { exact: true })).toBeVisible()
  await expect(page.getByText('spark-pipeline', { exact: true })).toBeVisible()
  await expect(page.getByText('Spark silver')).toBeVisible()
})

test('mobile starts on List and never scrolls sideways', async ({ page }) => {
  await open(page, { width: 360, height: 740 })
  await expect(page.getByRole('tab', { name: 'List' })).toHaveAttribute('aria-selected', 'true')
  const sizes = await page.evaluate(() => ({
    scrollWidth: document.documentElement.scrollWidth,
    clientWidth: document.documentElement.clientWidth,
  }))
  expect(sizes.scrollWidth).toBeLessThanOrEqual(sizes.clientWidth)
})

test('observed flow keeps long identifiers intact without sideways scroll at 360 px', async ({ page }) => {
  await open(page, { width: 360, height: 740 }, OBSERVED_FLOW)
  await page.getByRole('tab', { name: 'Flow' }).click()
  await expect(page.getByRole('link', { name: /Input warehouse\.raw\.untracked/ })).toBeVisible()
  await expect(page.getByRole('link', { name: /Input warehouse\.raw\.untracked/ })).toHaveAttribute(
    'title',
    /warehouse\.raw\.untracked/,
  )
  const sizes = await page.evaluate(() => ({
    scrollWidth: document.documentElement.scrollWidth,
    clientWidth: document.documentElement.clientWidth,
  }))
  expect(sizes.scrollWidth).toBeLessThanOrEqual(sizes.clientWidth)
})
