import { test, expect, type Page, type Route } from '@playwright/test'

// A failed task says why on its row (the first error-level `<Type>: <message>` log line) and
// the task table drops its always-empty Tables column; the pipeline page drops its always-empty
// Note column. Every `/api/**` call is stubbed.

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

const RUN_ID = 'scheduled__2026-11-14T10:00:00+00:00'
const NS = 'stardelt'
const NAME = 'shop'
const REASON = 'ValueError: cannot parse the amount'

const ME = {
  user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse',
  is_admin: false, groups: ['analytics', 'finance', 'ops'],
}

const PIPELINE = {
  name: NAME, namespace: NS, ownerGroup: 'finance',
  canRun: true, canEdit: true,
  schedule: '0 2 * * *', paused: false, loaded: true, nextRun: null,
  state: 'failed',
  lastRun: null, runAs: 'svc-pipeline-finance', concurrency: 'Allow',
  createdAt: '2026-11-01T09:00:00Z', runtime: 'airflow', env: [],
  sparkConf: {}, idleStopMinutes: 0,
  tasks: [
    { name: 'load', kind: 'sql' },
    { name: 'transform', kind: 'sql', dependsOn: ['load'] },
    { name: 'publish', kind: 'notebook', dependsOn: ['load'] },
  ],
  runs: [],
  params: {}, retries: null,
}

const RUN = {
  runId: RUN_ID, state: 'failed', type: 'scheduled', logicalDate: null,
  startedAt: '2026-11-14T10:00:00Z', endedAt: '2026-11-14T10:05:00Z',
  durationSeconds: 300, triggeredBy: 'rest_api', note: null,
}

const RUN_DETAIL = {
  run: RUN,
  tasks: [
    {
      taskId: 'load', state: 'success', tryNumber: 1,
      startedAt: '2026-11-14T10:00:10Z', endedAt: '2026-11-14T10:02:00Z',
      durationSeconds: 110, operator: 'SQLExecuteQueryOperator',
    },
    {
      taskId: 'transform', state: 'failed', tryNumber: 1,
      startedAt: '2026-11-14T10:02:05Z', endedAt: '2026-11-14T10:03:05Z',
      durationSeconds: 60, operator: 'SQLExecuteQueryOperator',
    },
    {
      taskId: 'publish', state: 'success', tryNumber: 2,
      startedAt: '2026-11-14T10:03:10Z', endedAt: '2026-11-14T10:04:50Z',
      durationSeconds: 100, operator: 'PythonOperator',
    },
  ],
}

const LOG_PAGE = {
  lines: [
    { timestamp: null, level: 'error', text: REASON },
    { timestamp: null, level: null, text: '  task_runner.py:42 in run' },
  ],
  nextToken: null,
  truncated: false,
}

async function stubApi(
  page: Page,
  opts: {
    pipeline?: Record<string, unknown>
    runDetail?: Record<string, unknown>
    logs?: Record<string, unknown>
    requestedLogs?: string[]
  } = {},
) {
  const pipeline = opts.pipeline ?? PIPELINE
  const runDetail = opts.runDetail ?? RUN_DETAIL
  const runPath = `/api/pipelines/${NS}/${NAME}/runs/${RUN_ID}`
  await page.route('**/api/**', (route) => {
    const url = new URL(route.request().url())
    // The run id is a path segment, so the client percent-encodes it; compare decoded.
    const path = decodeURIComponent(url.pathname)
    if (url.pathname === '/api/me') return json(route, ME)
    if (url.pathname === `/api/pipelines/${NS}/${NAME}`) return json(route, pipeline)
    if (path === runPath) return json(route, runDetail)
    if (path === `${runPath}/queries`) return json(route, { queries: [] })
    const logPrefix = `${runPath}/tasks/`
    if (path.startsWith(logPrefix) && path.endsWith('/logs')) {
      const taskId = decodeURIComponent(path.slice(logPrefix.length, -'/logs'.length))
      opts.requestedLogs?.push(taskId)
      const logs = opts.logs?.[taskId]
      if (logs) return json(route, logs)
      if (taskId === 'transform') return json(route, LOG_PAGE)
      return json(route, { lines: [], nextToken: null, truncated: false })
    }
    return json(route, [])
  })
}

async function openRun(
  page: Page,
  opts: { width?: number; height?: number; pipeline?: Record<string, unknown>; runDetail?: Record<string, unknown>; logs?: Record<string, unknown>; requestedLogs?: string[] } = {},
) {
  await stubApi(page, opts)
  await page.setViewportSize({ width: opts.width ?? 1440, height: opts.height ?? 900 })
  await page.emulateMedia({ colorScheme: 'dark' })
  await page.addInitScript(() => {
    try {
      localStorage.setItem('stardelt-nova:theme', 'dark')
    } catch {
      /* ignore */
    }
  })
  await page.goto(`/pipelines/${NS}/${NAME}/runs/${encodeURIComponent(RUN_ID)}`)
  return page
}

async function openPipeline(page: Page, runs: unknown[]) {
  await stubApi(page, { pipeline: { ...PIPELINE, runs } })
  await page.setViewportSize({ width: 1440, height: 900 })
  await page.emulateMedia({ colorScheme: 'dark' })
  await page.goto(`/pipelines/${NS}/${NAME}`)
  return page
}

test('a failed task shows its reason inline and success rows fetch no log', async ({ page }) => {
  const requestedLogs: string[] = []
  await openRun(page, { requestedLogs })

  const table = page.getByRole('table', { name: 'Task instances of this run.' })
  const transform = table.locator('tbody tr', { hasText: 'transform' })
  await expect(transform.getByText(REASON, { exact: true })).toBeVisible()

  expect(requestedLogs).toEqual(['transform'])
  await expect(table.locator('tbody tr', { hasText: 'load' }).getByText('ValueError', { exact: false })).toHaveCount(0)
  await expect(table.locator('tbody tr', { hasText: 'publish' }).getByText('ValueError', { exact: false })).toHaveCount(0)
})

test('the task table drops the empty Tables column and brings it back for a write', async ({ page }) => {
  await openRun(page)
  await expect(page.getByRole('columnheader', { name: 'Tables' })).toHaveCount(0)

  const writesPipeline = {
    ...PIPELINE,
    tasks: PIPELINE.tasks.map((task) =>
      task.name === 'transform' ? { ...task, writes: ['warehouse.gold.events'] } : task,
    ),
  }
  const second = await page.context().newPage()
  await openRun(second, { pipeline: writesPipeline })
  const tableWithWrites = second.getByRole('table', { name: 'Task instances of this run.' })
  await expect(second.getByRole('columnheader', { name: 'Tables' })).toHaveCount(1)
  const transform = tableWithWrites.locator('tbody tr', { hasText: 'transform' })
  await expect(transform.getByText('warehouse.gold.events', { exact: true })).toBeVisible()
  await second.close()
})

test('a hostile log line is shown as text, never as an element', async ({ page }) => {
  const hostile = 'ValueError: <img src=x onerror=alert(1)>'
  const runDetail = {
    ...RUN_DETAIL,
    tasks: [
      ...RUN_DETAIL.tasks,
      {
        taskId: 'notify', state: 'failed', tryNumber: 1,
        startedAt: '2026-11-14T10:04:55Z', endedAt: '2026-11-14T10:04:58Z',
        durationSeconds: 3, operator: 'PythonOperator',
      },
    ],
  }
  await openRun(page, {
    runDetail,
    logs: {
      notify: {
        lines: [{ timestamp: null, level: 'error', text: hostile }],
        nextToken: null,
        truncated: false,
      },
    },
  })

  await expect(page.getByText(hostile, { exact: true })).toBeVisible()
  const table = page.getByRole('table', { name: 'Task instances of this run.' })
  await expect(table.locator('img')).toHaveCount(0)
})

test('the pipeline Runs table drops the empty Note column and keeps a noted one', async ({ page }) => {
  await openPipeline(page, [RUN])
  const runsTable = page.getByRole('table', { name: `The latest runs of ${NAME}.` })
  await expect(runsTable.getByRole('columnheader', { name: 'Note' })).toHaveCount(0)

  const second = await page.context().newPage()
  await openPipeline(second, [{ ...RUN, note: 'backfill 2026-11' }])
  const notedTable = second.getByRole('table', { name: `The latest runs of ${NAME}.` })
  await expect(notedTable.getByRole('columnheader', { name: 'Note' })).toHaveCount(1)
  await expect(notedTable.getByText('backfill 2026-11', { exact: true })).toBeVisible()
  await second.close()
})

test('the run page does not scroll sideways at 360 px', async ({ page }) => {
  await openRun(page, { width: 360, height: 740 })
  await expect(page.getByText(REASON, { exact: true })).toBeVisible()
  // The navigation rail slides away on a transform; wait for it before measuring.
  await page.waitForTimeout(300)
  const overflow = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth)
  expect(overflow).toBeLessThanOrEqual(0)
})
