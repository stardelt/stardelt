import { expect, test, type Page, type Route } from '@playwright/test'

// The cross-pipeline Dataflow view on `/pipelines` (stardelt/stardelt#4134 slice 3): declared
// triggers and writes joined with the batched observed flow answer, drawn left to right as
// pipeline -> table -> pipeline. Every `/api/**` call is stubbed.

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

const ME = {
  user: 'alice', auth_mode: 'dev', demo: false, warehouse: 'warehouse',
  is_admin: false, groups: ['analytics'],
}

const BRONZE = {
  name: 'bronze', namespace: 'stardelt', ownerGroup: 'analytics',
  description: null, canRun: true, canEdit: true,
  schedule: '0 8 * * *', paused: false, loaded: true, nextRun: null,
  state: 'succeeded', lastRun: null,
  triggers: [{ tablesUpdated: ['warehouse.raw.events'], mode: 'any' }],
  tasks: [{ name: 'load', kind: 'sql', writes: ['warehouse.bronze.orders'] }],
  runAs: null, concurrency: 'Forbid', publish: 'direct',
  deployment: {
    bundle: 'analytics', target: 'dev', revision: 'abcdef1234567890',
    modified: false, deployedAt: null, deployedBy: null,
  },
}

const SILVER = {
  name: 'silver', namespace: 'stardelt', ownerGroup: 'analytics',
  description: null, canRun: true, canEdit: true,
  schedule: '0 9 * * *', paused: false, loaded: true, nextRun: null,
  state: 'running', lastRun: null,
  triggers: [{ tablesUpdated: ['warehouse.bronze.orders'], mode: 'all' }],
  tasks: [{ name: 'clean', kind: 'sql', writes: ['warehouse.silver.orders'] }],
  runAs: null, concurrency: 'Forbid', publish: 'direct',
}

const STANDALONE = {
  name: 'standalone', namespace: 'stardelt', ownerGroup: 'analytics',
  description: 'Runs a notebook on its own.', canRun: true, canEdit: true,
  schedule: null, paused: false, loaded: true, nextRun: null,
  state: 'idle', lastRun: null,
  triggers: [],
  tasks: [{ name: 'report', kind: 'notebook' }],
  runAs: null, concurrency: 'Forbid', publish: 'direct',
}

const FLOW = {
  days: 30,
  pipelines: [
    {
      namespace: 'stardelt', name: 'bronze',
      inputs: ['warehouse.raw.events'],
      outputs: ['warehouse.bronze.orders', 'warehouse.archive.observed'],
    },
    {
      namespace: 'stardelt', name: 'silver',
      inputs: ['warehouse.bronze.orders', 'warehouse.raw.extra'],
      outputs: ['warehouse.silver.orders'],
    },
  ],
}

type OpenOptions = {
  tab?: 'dataflow'
  source?: string
  flow?: unknown
  flowStatus?: number
}

async function open(page: Page, options: OpenOptions = {}) {
  let flowCalls = 0
  await page.route('**/api/**', (route) => {
    const url = new URL(route.request().url())
    const path = url.pathname
    if (path === '/api/me') return json(route, ME)
    if (path === '/api/apps/links') return json(route, [])
    if (path === '/api/service-principals') return json(route, { principals: [] })
    if (path === '/api/pipelines') return json(route, { pipelines: [BRONZE, SILVER, STANDALONE] })
    if (path === '/api/pipelines/flow') {
      flowCalls += 1
      return json(route, options.flow ?? FLOW, options.flowStatus ?? 200)
    }
    return json(route, [])
  })
  const q = new URLSearchParams()
  if (options.source) q.set('source', options.source)
  if (options.tab) q.set('tab', options.tab)
  const query = q.toString()
  await page.goto(`/pipelines${query ? `?${query}` : ''}`)
  return { flowCalls: () => flowCalls }
}

const node = (page: Page, id: string) => page.locator(`.react-flow__node[data-id="${id}"]`)

test('List is the default view and does not request the batch flow', async ({ page }) => {
  const calls = await open(page)

  await expect(page.getByRole('tab', { name: 'List' })).toHaveAttribute('aria-selected', 'true')
  await expect(page.getByRole('tab', { name: 'Dataflow' })).toHaveAttribute('aria-selected', 'false')
  await expect(page.getByRole('link', { name: 'bronze' })).toBeVisible()
  await expect(page.locator('.react-flow')).toHaveCount(0)
  expect(calls.flowCalls()).toBe(0)
})

test('?tab=dataflow persists, survives a reload and keeps ?source=', async ({ page }) => {
  await open(page, { source: 'git' })
  await expect(page.getByRole('tab', { name: 'List' })).toHaveAttribute('aria-selected', 'true')
  await expect(page.getByLabel('Source')).toHaveValue('git')

  await page.getByRole('tab', { name: 'Dataflow' }).click()
  await expect(page.getByRole('tab', { name: 'Dataflow' })).toHaveAttribute('aria-selected', 'true')
  let params = new URL(page.url()).searchParams
  expect(params.get('tab')).toBe('dataflow')
  expect(params.get('source')).toBe('git')
  await expect(node(page, 'pipeline:stardelt/bronze')).toBeVisible()

  await page.reload()
  await expect(page.getByRole('tab', { name: 'Dataflow' })).toHaveAttribute('aria-selected', 'true')
  await expect(node(page, 'pipeline:stardelt/bronze')).toBeVisible()

  await page.getByRole('tab', { name: 'List' }).click()
  await expect(page.getByRole('tab', { name: 'List' })).toHaveAttribute('aria-selected', 'true')
  params = new URL(page.url()).searchParams
  expect(params.get('tab')).toBeNull()
  expect(params.get('source')).toBe('git')
  await expect(page.getByLabel('Source')).toHaveValue('git')
})

test('connects pipeline A to pipeline B through their shared table', async ({ page }) => {
  await open(page, { tab: 'dataflow' })

  await expect(page.getByRole('tab', { name: 'Dataflow' })).toHaveAttribute('aria-selected', 'true')
  await expect(page.getByText('Observed in the last 30 days.')).toBeVisible()

  const bronze = node(page, 'pipeline:stardelt/bronze')
  const silver = node(page, 'pipeline:stardelt/silver')
  const shared = node(page, 'table:warehouse.bronze.orders')
  await expect(bronze).toBeVisible()
  await expect(silver).toBeVisible()
  await expect(shared).toBeVisible()
  await expect(bronze.getByRole('link')).toHaveAttribute('href', '/pipelines/stardelt/bronze')
  await expect(silver.getByRole('link')).toHaveAttribute('href', '/pipelines/stardelt/silver')
  await expect(bronze.getByText('analytics')).toBeVisible()
  await expect(bronze.getByText('Succeeded')).toBeVisible()
  await expect(silver.getByText('Running')).toBeVisible()

  await expect(shared.getByText('warehouse.bronze.orders')).toBeVisible()
  await expect(shared.getByRole('link', { name: 'warehouse.bronze.orders', exact: true })).toHaveAttribute(
    'href',
    '/catalog?catalog=warehouse&ns=bronze&tbl=orders',
  )
  await expect(shared.getByRole('link', { name: 'Lineage for warehouse.bronze.orders' })).toHaveAttribute(
    'href',
    '/lineage?catalog=warehouse&schema=bronze&table=orders',
  )

  // Observed-only tables are dashed and do not need a declared trigger or write.
  await expect(node(page, 'table:warehouse.archive.observed')).toBeVisible()
  await expect(node(page, 'table:warehouse.raw.extra')).toBeVisible()
  await expect(page.locator('.dataflow-edge-declared')).toHaveCount(4)
  await expect(page.locator('.dataflow-edge-observed')).toHaveCount(2)

  await expect
    .poll(async () =>
      page.evaluate(() => document.querySelectorAll('.react-flow__node').length),
    )
    .toBeGreaterThanOrEqual(7)
  const xs = await page.evaluate(() => {
    const out: Record<string, number> = {}
    for (const el of document.querySelectorAll<HTMLElement>('.react-flow__node')) {
      if (el.dataset.id) out[el.dataset.id] = el.getBoundingClientRect().x
    }
    return out
  })
  expect(xs['pipeline:stardelt/bronze']).toBeLessThan(xs['table:warehouse.bronze.orders'])
  expect(xs['table:warehouse.bronze.orders']).toBeLessThan(xs['pipeline:stardelt/silver'])

  // A pipeline with no table connections is listed beneath the graph instead of floating alone.
  await expect(page.getByText('Not connected to tables yet')).toBeVisible()
  await expect(page.getByRole('link', { name: 'standalone' })).toHaveAttribute(
    'href',
    '/pipelines/stardelt/standalone',
  )
})

test('an empty observed answer keeps the declared chain without an error', async ({ page }) => {
  await open(page, { tab: 'dataflow', flow: { days: 30, pipelines: [] } })

  await expect(node(page, 'pipeline:stardelt/bronze')).toBeVisible()
  await expect(node(page, 'table:warehouse.bronze.orders')).toBeVisible()
  await expect(node(page, 'pipeline:stardelt/silver')).toBeVisible()
  await expect(node(page, 'table:warehouse.archive.observed')).toHaveCount(0)
  await expect(page.locator('.dataflow-edge-observed')).toHaveCount(0)
  await expect(page.locator('.dataflow-edge-declared')).toHaveCount(4)
  await expect(page.getByRole('alert')).toHaveCount(0)
  await expect(page.getByText('Not connected to tables yet')).toBeVisible()
})

test('a 503 from the batch flow falls back to the declared graph', async ({ page }) => {
  await open(page, {
    tab: 'dataflow',
    flow: { error: 'the state store is not configured' },
    flowStatus: 503,
  })

  await expect(node(page, 'pipeline:stardelt/bronze')).toBeVisible()
  await expect(node(page, 'table:warehouse.bronze.orders')).toBeVisible()
  await expect(node(page, 'pipeline:stardelt/silver')).toBeVisible()
  await expect(node(page, 'table:warehouse.archive.observed')).toHaveCount(0)
  await expect(page.getByText('Showing declared tables only.')).toBeVisible()
  await expect(page.getByRole('alert')).toBeVisible()
  await expect(page.locator('.dataflow-edge-declared')).toHaveCount(4)
})

test('Dataflow at 360 px stacks the layers without sideways scroll', async ({ page }) => {
  await page.setViewportSize({ width: 360, height: 740 })
  await open(page, { tab: 'dataflow' })

  await expect(page.getByText('Observed in the last 30 days.')).toBeVisible()
  await expect(node(page, 'pipeline:stardelt/bronze')).toBeVisible()
  await expect(node(page, 'table:warehouse.bronze.orders')).toBeVisible()
  const sizes = await page.evaluate(() => ({
    scrollWidth: document.documentElement.scrollWidth,
    clientWidth: document.documentElement.clientWidth,
  }))
  expect(sizes.scrollWidth).toBeLessThanOrEqual(sizes.clientWidth)
})
