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
  onFlow?: (route: Route) => Promise<void> | void,
) {
  const runPath = `/api/pipelines/stardelt/flow-demo/runs/${RUN_ID}`
  const flowPath = '/api/pipelines/stardelt/flow-demo/flow'
  await page.route('**/api/**', async (route) => {
    const url = new URL(route.request().url())
    const path = decodeURIComponent(url.pathname)
    if (url.pathname === '/api/me') return json(route, ME)
    if (url.pathname === '/api/pipelines/stardelt/flow-demo') return json(route, PIPELINE)
    if (path === flowPath) {
      if (onFlow) return onFlow(route)
      return json(route, flow, flowStatus)
    }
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

/** Every drawn node is inside the clipped canvas and big enough to read. */
async function expectReadableNodes(page: Page) {
  await expect
    .poll(async () =>
      page.evaluate(() => document.querySelectorAll('.react-flow__node').length),
    )
    .toBeGreaterThan(0)
  await page.evaluate(
    () => new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))),
  )
  const box = await page.evaluate(() => {
    const canvas = document.querySelector('.react-flow')
    if (!canvas) return null
    const c = canvas.getBoundingClientRect()
    const nodes = [...document.querySelectorAll<HTMLElement>('.react-flow__node')].map((el) => {
      const r = el.getBoundingClientRect()
      return {
        id: el.dataset.id ?? '',
        width: r.width,
        height: r.height,
        left: r.left,
        top: r.top,
        right: r.right,
        bottom: r.bottom,
      }
    })
    return {
      canvas: { left: c.left, top: c.top, right: c.right, bottom: c.bottom },
      nodes,
    }
  })
  expect(box).not.toBeNull()
  expect(box!.nodes.length).toBeGreaterThan(0)
  for (const node of box!.nodes) {
    expect(node.width, `${node.id} rendered width`).toBeGreaterThanOrEqual(130)
    expect(node.height, `${node.id} rendered height`).toBeGreaterThanOrEqual(36)
    expect(node.left, `${node.id} left`).toBeGreaterThanOrEqual(box!.canvas.left - 1)
    expect(node.top, `${node.id} top`).toBeGreaterThanOrEqual(box!.canvas.top - 1)
    expect(node.right, `${node.id} right`).toBeLessThanOrEqual(box!.canvas.right + 1)
    expect(node.bottom, `${node.id} bottom`).toBeLessThanOrEqual(box!.canvas.bottom + 1)
  }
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
  await expect(
    page.getByText('Solid line: task order · Long dashes: declared data flow · Short dashes: observed data flow'),
  ).toBeVisible()
})

test('collapsed summaries and observed edges resolve to drawn nodes', async ({ page }) => {
  const errors: string[] = []
  page.on('pageerror', (error) => errors.push(error.message))
  const manyFlow = {
    namespace: 'stardelt', name: 'flow-demo', days: 30, truncated: false,
    inputs: [
      'warehouse.raw.events',
      'warehouse.raw.source_a',
      'warehouse.silver.untracked',
      ...Array.from({ length: 22 }, (_, i) => `warehouse.raw.extra_${String(i).padStart(2, '0')}`),
    ],
    outputs: [
      'warehouse.bronze.orders',
      'warehouse.silver.orders',
      ...Array.from({ length: 23 }, (_, i) => `warehouse.gold.output_${String(i).padStart(2, '0')}`),
    ],
    tasks: [
      {
        task: 'bronze_load',
        reads: ['warehouse.raw.events', 'warehouse.raw.source_a'],
        writes: [
          'warehouse.bronze.orders',
          'warehouse.bronze.extra_1',
          'warehouse.bronze.extra_2',
          'warehouse.bronze.extra_3',
        ],
        lastSeen: '2026-12-28T08:00:20Z',
      },
      {
        task: 'silver_clean',
        reads: [
          'warehouse.bronze.orders',
          'warehouse.bronze.extra_1',
          'warehouse.bronze.extra_2',
          'warehouse.bronze.extra_3',
          'warehouse.silver.untracked',
        ],
        writes: ['warehouse.silver.orders'],
        lastSeen: '2026-12-28T08:00:30Z',
      },
      {
        task: 'report',
        reads: ['warehouse.silver.orders', 'warehouse.silver.untracked'],
        writes: ['warehouse.gold.report'],
        lastSeen: '2026-12-28T08:00:40Z',
      },
    ],
  }
  await open(page, { width: 1280, height: 800 }, manyFlow)

  await expect(page.getByText('+21 more inputs', { exact: true })).toBeVisible()
  await expect(page.getByText('+25 more tables', { exact: true })).toBeVisible()
  await expect(page.locator('.react-flow__edge')).toHaveCount(16)
  await expect(page.locator('.flow-edge-observed')).toHaveCount(9)
  const dangling = await page.evaluate(() => {
    const nodes = new Set(
      [...document.querySelectorAll<HTMLElement>('.react-flow__node')].map((el) => el.dataset.id),
    )
    return [...document.querySelectorAll<HTMLElement>('.react-flow__edge')]
      .map((el) => el.dataset.id ?? '')
      .filter((id) => {
        const split = id.indexOf('->')
        if (split < 0) return true
        return !nodes.has(id.slice(0, split)) || !nodes.has(id.slice(split + 2))
      })
  })
  expect(dangling).toEqual([])
  expect(errors).toEqual([])
  await expectReadableNodes(page)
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
  await expectReadableNodes(page)
  const sizes = await page.evaluate(() => ({
    scrollWidth: document.documentElement.scrollWidth,
    clientWidth: document.documentElement.clientWidth,
  }))
  expect(sizes.scrollWidth).toBeLessThanOrEqual(sizes.clientWidth)
})

test('an unfinished flow request shows a loading state', async ({ page }) => {
  let release!: () => void
  const gate = new Promise<void>((resolve) => {
    release = resolve
  })
  await open(page, { width: 1280, height: 800 }, EMPTY_FLOW, 200, async (route) => {
    await gate
    await json(route, EMPTY_FLOW)
  })

  await expect(page.getByText('Loading observed flow…', { exact: true })).toBeVisible()
  release()
  await expect(page.getByText('Loading observed flow…', { exact: true })).toHaveCount(0)
  await expect(page.getByText('Observed in the last 30 days.')).toBeVisible()
})

test('a truncated flow response says so and names the period', async ({ page }) => {
  await open(page, { width: 1280, height: 800 }, { ...EMPTY_FLOW, days: 7, truncated: true })

  const status = page.getByRole('note')
  await expect(status).toContainText('Observed in the last 7 days.')
  await expect(status).toContainText('Showing a subset of the observed flow from the last 7 days.')
})

test('many tables collapse into summaries and long identifiers stay intact at 360 px', async ({ page }) => {
  const longIdentifier = `warehouse.raw.${'orders_'.repeat(24)}done`
  const manyFlow = {
    namespace: 'stardelt', name: 'flow-demo', days: 30, truncated: false,
    inputs: [
      longIdentifier,
      'warehouse.raw.events',
      ...Array.from({ length: 23 }, (_, i) => `warehouse.raw.input_${String(i).padStart(2, '0')}`),
    ],
    outputs: [
      'warehouse.bronze.orders',
      'warehouse.silver.orders',
      ...Array.from({ length: 23 }, (_, i) => `warehouse.gold.output_${String(i).padStart(2, '0')}`),
    ],
    tasks: [],
  }
  await open(page, { width: 360, height: 740 }, manyFlow)
  await page.getByRole('tab', { name: 'Flow' }).click()

  const longNode = page.getByLabel(`Input ${longIdentifier}`)
  await expect(longNode).toBeVisible()
  await expect(longNode).toHaveAttribute('title', new RegExp(longIdentifier))
  const moreInputs = page.getByText('+23 more inputs', { exact: true })
  await expect(moreInputs).toBeVisible()
  await expect(moreInputs.locator('..')).toHaveAttribute('title', /warehouse\.raw\.input_22/)
  const moreOutputs = page.getByText('+23 more tables', { exact: true })
  await expect(moreOutputs).toBeVisible()
  await expect(moreOutputs.locator('..')).toHaveAttribute('title', /warehouse\.gold\.output_22/)
  await expectReadableNodes(page)

  const sizes = await page.evaluate(() => ({
    scrollWidth: document.documentElement.scrollWidth,
    clientWidth: document.documentElement.clientWidth,
  }))
  expect(sizes.scrollWidth).toBeLessThanOrEqual(sizes.clientWidth)
})
