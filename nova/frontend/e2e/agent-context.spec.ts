import { test, expect, type Page, type Route } from '@playwright/test'

// The composer `@` context picker (stardelt/stardelt#4217): pin a catalog, table, pipeline,
// notebook or volume as a removable chip, open the same picker by typing `@` at the start of
// a word, send the refs as `context`, and clear the chips after a turn. Every `/api/**` call
// is stubbed, like `agent-page.spec.ts`.

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

const sse = (route: Route, events: Array<{ event: string; data: unknown }>) =>
  route.fulfill({
    status: 200,
    contentType: 'text/event-stream',
    body: events.map(({ event, data }) => `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`).join(''),
  })

const ME = {
  user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse',
  is_admin: false, groups: ['analytics'], agent_writes: true,
}

const ENDPOINT = {
  name: 'lab', model: 'llama-3.3-70b', location: 'on-premise', purposes: ['ask'],
  sendRows: false, agentWrites: true, reachable: true, toolCalling: true, jsonOutput: true,
  contextTokens: 32768, checkedAt: '2026-11-15T09:00:00Z', message: null,
}

const ANSWER = {
  endpoint: 'lab', model: 'llama-3.3-70b', tried: ['lab'], callId: 61, sql: null,
  sentence: 'The pinned asset is gold.shop.sales.',
  tables: [], explain: 'not_run', error: null, mode: 'ask',
  text: 'The pinned asset is **gold.shop.sales**.',
  steps: [],
}

const CATALOGS = {
  catalogs: [
    { name: 'gold', description: 'Curated marts' },
    { name: 'silver', description: 'Cleaned tables' },
  ],
  default: 'gold',
  layers: ['gold', 'silver'],
}

const PIPELINES = {
  pipelines: [
    {
      name: 'daily-sales', namespace: 'default', ownerGroup: 'analytics',
      description: 'Loads the shop sales table', canRun: true, canEdit: true,
      schedule: '0 6 * * *', triggers: [], paused: false, loaded: true,
      nextRun: null, state: 'ready', lastRun: null, tasks: [], runAs: null, concurrency: 'Allow',
    },
  ],
}

const NOTEBOOKS = [
  {
    group: 'analytics', name: 'report.ipynb', objectVersion: '1', size: 128,
    uploadedAt: '2026-11-15T09:00:00Z', uploadedBy: 'alice', viewers: [],
  },
]

const VOLUMES = [
  {
    name: 'data', catalog: 'gold', purpose: 'data',
    verbs: ['read', 'write'], storage: 'managed',
  },
]

/** Every `/api/**` call the shell, page and picker make; `sent` collects asked bodies. */
async function stub(page: Page, options: { sent?: Array<Record<string, unknown>>; fail?: string[] } = {}) {
  await page.route('**/api/**', async (route) => {
    const url = new URL(route.request().url())
    const { pathname } = url
    if (options.fail?.includes(pathname)) {
      return json(route, { error: 'the upstream is unreachable' }, 503)
    }
    if (pathname === '/api/me') return json(route, ME)
    if (pathname === '/api/settings') return json(route, {})
    if (pathname === '/api/apps/links') return json(route, [])
    if (pathname === '/api/catalog/metrics') {
      return json(route, {
        catalogs: [],
        totals: { catalogs: 0, schemas: 0, tables: 0, records: 0, sizeBytes: 0 },
        generatedAt: 0,
      })
    }
    if (pathname === '/api/model-endpoints') return json(route, [ENDPOINT])
    if (pathname === '/api/agent-evals') {
      return json(route, { day: null, results: [], regressions: [] })
    }
    if (pathname === '/api/lineage/read-tables') return json(route, { tables: [] })
    if (pathname === '/api/ask/runs') return json(route, { runs: [] })
    if (/^\/api\/ask\/runs\/[^/]+\/events$/.test(pathname)) {
      return json(route, { error: 'no such Agent run' }, 404)
    }
    if (pathname === '/api/ask/conversations') return json(route, [])
    if (pathname === '/api/ask/stream') {
      options.sent?.push(route.request().postDataJSON() as Record<string, unknown>)
      return sse(route, [{ event: 'answer', data: ANSWER }])
    }
    if (pathname === '/api/catalog/catalogs') return json(route, CATALOGS)
    if (pathname === '/api/catalog/search') {
      const q = (url.searchParams.get('q') ?? '').trim().toLowerCase()
      const catalog = url.searchParams.get('catalog')
      return json(route, {
        query: q,
        matches: catalog === 'gold' && q.includes('sales')
          ? [{ catalog: 'gold', namespace: 'shop', table: 'sales' }]
          : [],
        truncated: false,
      })
    }
    if (pathname === '/api/pipelines') return json(route, PIPELINES)
    if (pathname === '/api/notebooks') return json(route, NOTEBOOKS)
    if (pathname === '/api/volumes') return json(route, VOLUMES)
    if (pathname === '/api/agent-pods' || /^\/api\/agent-pods\/[^/]+$/.test(pathname)) {
      return json(route, [])
    }
    return json(route, [])
  })
  await page.goto('/')
  await expect(page.getByRole('button', { name: 'Agent: ask about your data' })).toBeVisible()
}

const input = (page: Page) => page.getByRole('textbox', { name: 'Ask the agent a question' })
const picker = (page: Page) => page.getByTestId('context-picker')

test('the @ button pins a table; the chip is removable and the request carries context', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { sent })
  await page.goto('/agent')
  await input(page).fill('how much did we sell?')

  await page.getByRole('button', { name: 'Pin context' }).click()
  await expect(picker(page)).toBeVisible()
  await expect(picker(page).getByText('gold')).toBeVisible()
  await expect(picker(page).getByText('default/daily-sales')).toBeVisible()
  await expect(picker(page).getByText('analytics/report.ipynb')).toBeVisible()
  await expect(picker(page).getByRole('option', { name: /^data/ })).toBeVisible()

  await picker(page).getByRole('combobox', { name: 'Search context to pin' }).fill('sales')
  const table = picker(page).getByRole('option', { name: /gold\.shop\.sales/ })
  await expect(table).toBeVisible()
  await table.click()
  await expect(picker(page)).toHaveCount(0)

  const chips = page.getByTestId('context-chips')
  await expect(chips).toContainText('gold.shop.sales')
  await expect(chips.locator('[data-context-kind="table"]')).toHaveCount(1)

  // A chip can be removed before the question is sent.
  await chips.getByRole('button', { name: 'Remove gold.shop.sales' }).click()
  await expect(page.getByTestId('context-chips')).toHaveCount(0)

  // Pin it again and send: the ref is on the request, and the chips clear for the next turn.
  await page.getByRole('button', { name: 'Pin context' }).click()
  await picker(page).getByRole('combobox', { name: 'Search context to pin' }).fill('sales')
  await picker(page).getByRole('option', { name: /gold\.shop\.sales/ }).click()
  await input(page).press('Enter')

  await expect(page.getByTestId('agent-answer')).toBeVisible()
  expect(sent).toHaveLength(1)
  expect(sent[0].question).toBe('how much did we sell?')
  expect(sent[0].context).toEqual([
    { kind: 'table', id: 'gold.shop.sales', label: 'gold.shop.sales' },
  ])
  await expect(page.getByTestId('context-chips')).toHaveCount(0)
})

test('typing @ at the start of a word opens the picker; an email does not', async ({ page }) => {
  await stub(page)
  await page.goto('/agent')

  await input(page).fill('mail a@b')
  await expect(picker(page)).toHaveCount(0)

  await input(page).fill('sales ')
  await input(page).press('@')
  await expect(picker(page)).toBeVisible()
  // The trigger character does not stay in the question.
  await expect(input(page)).toHaveValue('sales ')

  await page.keyboard.press('Escape')
  await expect(picker(page)).toHaveCount(0)
})

test('a pinned catalog, pipeline, notebook and volume each send their kind and id', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { sent })
  await page.goto('/agent')

  await page.getByRole('button', { name: 'Pin context' }).click()
  await picker(page).getByRole('option', { name: /^gold/ }).click()

  await page.getByRole('button', { name: 'Pin context' }).click()
  await picker(page).getByRole('option', { name: /default\/daily-sales/ }).click()

  await page.getByRole('button', { name: 'Pin context' }).click()
  await picker(page).getByRole('option', { name: /analytics\/report\.ipynb/ }).click()

  await page.getByRole('button', { name: 'Pin context' }).click()
  await picker(page).getByRole('option', { name: /^data/ }).click()

  await expect(page.getByTestId('context-chips').locator('[data-context-kind]')).toHaveCount(4)
  await input(page).fill('summarise these')
  await input(page).press('Enter')
  await expect(page.getByTestId('agent-answer')).toBeVisible()

  expect(sent).toHaveLength(1)
  expect(sent[0].context).toEqual([
    { kind: 'catalog', id: 'gold', label: 'gold' },
    { kind: 'pipeline', id: 'default/daily-sales', label: 'default/daily-sales' },
    { kind: 'notebook', id: 'analytics/report.ipynb', label: 'analytics/report.ipynb' },
    { kind: 'volume', id: 'data', label: 'data' },
  ])
})

test('the Ask panel shares the picker and sends context on its stream', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { sent })
  await page.getByRole('button', { name: 'Agent: ask about your data' }).click()
  const panel = page.locator('#ask-panel')
  await expect(panel).toBeVisible()
  await panel.getByRole('textbox', { name: 'Ask the agent a question' }).fill('what does this pipeline load?')

  await panel.getByRole('button', { name: 'Pin context' }).click()
  await picker(page).getByRole('option', { name: /default\/daily-sales/ }).click()
  await expect(panel.getByTestId('context-chips')).toContainText('default/daily-sales')

  await panel.getByRole('textbox', { name: 'Ask the agent a question' }).press('Enter')
  await expect.poll(() => sent.length).toBe(1)
  expect(sent[0].context).toEqual([
    { kind: 'pipeline', id: 'default/daily-sales', label: 'default/daily-sales' },
  ])
  await expect(panel.getByTestId('context-chips')).toHaveCount(0)
})

test('the picker shows an empty state when nothing matches', async ({ page }) => {
  await stub(page)
  await page.goto('/agent')
  await page.getByRole('button', { name: 'Pin context' }).click()
  await picker(page).getByRole('combobox', { name: 'Search context to pin' }).fill('zzzz')
  await expect(picker(page).getByText('Nothing matches “zzzz”.')).toBeVisible()
})

test('the picker shows an error and a way to retry when the lists fail', async ({ page }) => {
  await stub(page, { fail: ['/api/catalog/catalogs', '/api/pipelines', '/api/notebooks', '/api/volumes'] })
  await page.goto('/agent')
  await page.getByRole('button', { name: 'Pin context' }).click()
  await expect(picker(page).getByRole('alert')).toContainText('Could not load assets to pin.')
  await expect(picker(page).getByRole('button', { name: 'Retry' })).toBeVisible()
})

test.describe('at 360 px', () => {
  test.use({ viewport: { width: 360, height: 740 } })

  test('the picker stays inside the viewport without horizontal scroll', async ({ page }) => {
    await stub(page)
    await page.goto('/agent')
    await page.getByRole('button', { name: 'Pin context' }).click()
    const box = await picker(page).boundingBox()
    expect(box).not.toBeNull()
    expect(box!.x).toBeGreaterThanOrEqual(0)
    expect(box!.x + box!.width).toBeLessThanOrEqual(360)
    const overflow = await page.evaluate(
      () => document.documentElement.scrollWidth - document.documentElement.clientWidth,
    )
    expect(overflow).toBeLessThanOrEqual(0)
  })
})
