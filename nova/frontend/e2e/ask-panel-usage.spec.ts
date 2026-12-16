import { test, expect, type Page, type Route } from '@playwright/test'

// The person's own model usage in the Agent panel's menu (stardelt/stardelt#121, #3715).
// Every `/api/**` call is stubbed, so the spec shows what the menu draws for one answer.

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

const ME = {
  user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse',
  is_admin: false, groups: ['analytics'], agent_writes: true,
}

const ENDPOINT = {
  name: 'lab', model: 'llama-3.3-70b', location: 'on-premise', purposes: ['ask'],
  sendRows: false, agentWrites: true, reachable: true, toolCalling: false, jsonOutput: true,
  contextTokens: 32768, checkedAt: '2026-11-15T09:00:00Z', message: null,
}

const METRICS = {
  catalogs: [],
  totals: { catalogs: 0, schemas: 0, tables: 0, records: 0, sizeBytes: 0 },
  generatedAt: 0,
}

const USAGE = {
  month: '2026-12',
  tokensIn: 1234,
  tokensOut: 66,
  calls: 3,
  estimatedCalls: 1,
  recent: [
    {
      atMs: 1_765_000_000_000, sub: 'alice', group: 'analytics', feature: 'ask',
      endpoint: 'lab', model: 'llama-3.3-70b', tokensIn: 1000, tokensOut: 50,
      tokensEstimated: true, latencyMs: 300, outcome: 'ok',
    },
    {
      atMs: 1_764_999_000_000, sub: 'alice', group: 'analytics', feature: 'ask',
      endpoint: 'lab', model: 'llama-3.3-70b', tokensIn: 200, tokensOut: 10,
      tokensEstimated: false, latencyMs: 210, outcome: 'ok',
    },
  ],
}

const EMPTY_USAGE = {
  month: '2026-12',
  tokensIn: 0,
  tokensOut: 0,
  calls: 0,
  estimatedCalls: 0,
  recent: [],
}

async function stub(
  page: Page,
  usage: () => unknown,
  options: { status?: number; asked?: () => void } = {},
) {
  await page.route('**/api/**', (route) => {
    const { pathname } = new URL(route.request().url())
    if (pathname === '/api/me') return json(route, ME)
    if (pathname === '/api/settings') return json(route, {})
    if (pathname === '/api/apps/links') return json(route, [])
    if (pathname === '/api/catalog/metrics') return json(route, METRICS)
    if (pathname === '/api/model-endpoints') return json(route, [ENDPOINT])
    if (pathname === '/api/me/model-usage') {
      options.asked?.()
      return json(route, usage(), options.status ?? 200)
    }
    if (pathname === '/api/lineage/read-tables') return json(route, { tables: [] })
    return json(route, [])
  })
  await page.goto('/')
  await page.getByRole('button', { name: 'Agent: ask about your data' }).click()
  await expect(page.locator('#ask-panel')).toBeVisible()
}

test('the usage menu shows this month and the recent calls, fetched when opened', async ({ page }) => {
  let asked = 0
  let current: unknown = USAGE
  await stub(page, () => current, { asked: () => { asked += 1 } })
  // Opening the panel does not fetch: the menu reads lazily when it opens.
  await page.waitForTimeout(300)
  expect(asked).toBe(0)

  const trigger = page.getByRole('button', { name: 'Your usage' })
  await trigger.click()
  const menu = page.getByRole('menu', { name: 'Your usage' })
  await expect(menu).toBeVisible()
  await expect(menu.getByText('2026-12')).toBeVisible()
  await expect(menu.getByText('1,300')).toBeVisible()
  await expect(menu.getByText('about')).toBeVisible()
  await expect(menu.getByText('3 calls')).toBeVisible()
  await expect(menu.getByText('lab').first()).toBeVisible()
  await expect(menu.getByText('llama-3.3-70b').first()).toBeVisible()
  await expect(menu.getByText('1,050 tokens')).toBeVisible()
  expect(asked).toBe(1)

  // A new call and a reopen read the month again, not the cached answer.
  await trigger.click()
  await expect(menu).toHaveCount(0)
  current = {
    ...USAGE,
    tokensIn: 2000,
    tokensOut: 100,
    calls: 4,
    recent: [
      { ...USAGE.recent[0], tokensIn: 1700, tokensOut: 70 },
      ...USAGE.recent,
    ],
  }
  await trigger.click()
  await expect(menu.getByText('2,100')).toBeVisible()
  await expect(menu.getByText('4 calls')).toBeVisible()
  expect(asked).toBe(2)
})

test('a month with no calls says so', async ({ page }) => {
  await stub(page, () => EMPTY_USAGE)
  await page.getByRole('button', { name: 'Your usage' }).click()
  const menu = page.getByRole('menu', { name: 'Your usage' })
  await expect(menu).toBeVisible()
  await expect(menu.getByText('No model calls yet this month.')).toBeVisible()
})

test('a usage answer that fails shows its sentence', async ({ page }) => {
  await stub(page, () => ({ error: 'the state store failed' }), { status: 503 })
  await page.getByRole('button', { name: 'Your usage' }).click()
  const menu = page.getByRole('menu', { name: 'Your usage' })
  await expect(menu).toBeVisible()
  await expect(menu.getByRole('status')).toHaveText('the state store failed')
})
