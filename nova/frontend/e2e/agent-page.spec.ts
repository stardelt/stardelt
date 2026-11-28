import { test, expect, type Page, type Route } from '@playwright/test'
import { sseEvents } from '../src/sse'

// The Agent page (stardelt/stardelt#2418, D3): a full-screen conversation whose work area
// shows each tool call as it returns and the answer as formatted text. Every `/api/**` call
// is stubbed, so the spec is the evidence until the lab run puts screenshots on the ticket.
//
// `nova/frontend` has no unit-test runner, so the SSE parser's own tests live here too: they
// are plain Node assertions, with no browser.

test.describe('the stream parser', () => {
  test('an event is its name and its data lines, joined', () => {
    const { events, rest } = sseEvents('event: step\ndata: {"tool":"catalog_search"}\n\nevent: answer\ndata: {"a":1}\ndata: {"b":2}\n\n')
    expect(rest).toBe('')
    expect(events).toEqual([
      { event: 'step', data: '{"tool":"catalog_search"}' },
      { event: 'answer', data: '{"a":1}\n{"b":2}' },
    ])
  })

  test('a block that has not ended stays for the next read', () => {
    const first = sseEvents('event: step\ndata: {"tool":"sql_read"}\n\nevent: ans')
    expect(first.events).toHaveLength(1)
    expect(first.rest).toBe('event: ans')
    const second = sseEvents(`${first.rest}wer\ndata: {"text":"done"}\n\n`)
    expect(second.events).toEqual([{ event: 'answer', data: '{"text":"done"}' }])
    expect(second.rest).toBe('')
  })

  test('a keep-alive comment is not an event, and a nameless one is a message', () => {
    const { events } = sseEvents(': keep-alive\n\ndata: hello\n\n')
    expect(events).toEqual([{ event: 'message', data: 'hello' }])
  })

  test('both line endings are read the same way', () => {
    const { events } = sseEvents('event: answer\r\ndata: {"ok":true}\r\n\r\n')
    expect(events).toEqual([{ event: 'answer', data: '{"ok":true}' }])
  })
})

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

/** A stream of events, as the route writes it: each step, then the answer. */
const stream = (route: Route, steps: unknown[], answer: unknown) =>
  route.fulfill({
    status: 200,
    contentType: 'text/event-stream',
    body: steps.map(step => `event: step\ndata: ${JSON.stringify(step)}\n\n`).join('')
      + `event: answer\ndata: ${JSON.stringify(answer)}\n\n`,
  })

const ME = {
  user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse',
  is_admin: false, groups: ['analytics'],
}

/** A ready endpoint: purpose ask, reachable, answers in JSON. */
const ENDPOINT = {
  name: 'lab', model: 'llama-3.3-70b', location: 'on-premise', purposes: ['ask'],
  sendRows: false, reachable: true, toolCalling: true, jsonOutput: true,
  contextTokens: 32768, checkedAt: '2026-11-15T09:00:00Z', message: null,
}

const METRICS = {
  catalogs: [],
  totals: { catalogs: 0, schemas: 0, tables: 0, records: 0, sizeBytes: 0 },
  generatedAt: 0,
}

const ROWS = Array.from({ length: 12 }, (_, i) => [i + 1, `name-${i + 1}`])

const STEPS = [
  {
    tool: 'catalog_search',
    arguments: { query: 'shop' },
    summary: 'catalog_search: shop',
    rows: null,
  },
  {
    tool: 'sql_read',
    arguments: { sql: 'SELECT id, name FROM silver.shop' },
    summary: 'sql_read: 12 rows',
    rows: ROWS,
  },
]

const SQL = 'SELECT count(*) AS n FROM silver.shop'
const ANSWER = {
  endpoint: 'lab', model: 'llama-3.3-70b', tried: ['lab'], callId: 51, sql: SQL,
  sentence: 'Your shop data is in silver.shop.',
  tables: [], explain: 'not_run', error: null, mode: 'agent',
  text: 'Your shop data is in **silver.shop**.\n\n- twelve rows\n- one table',
  steps: STEPS,
}

/** Every call the shell and the page make; `sent` collects the questions asked. */
async function stub(page: Page, options: {
  answer?: unknown
  sent?: Array<Record<string, unknown>>
  /** What `POST /api/ask/actions/{id}/approve` answers; `approved` with one row by default. */
  action?: (route: Route) => void
} = {}) {
  await page.route('**/api/**', (route) => {
    const { pathname } = new URL(route.request().url())
    if (pathname === '/api/me') return json(route, ME)
    if (pathname === '/api/settings') return json(route, {})
    if (pathname === '/api/apps/links') return json(route, [])
    if (pathname === '/api/catalog/metrics') return json(route, METRICS)
    if (pathname === '/api/model-endpoints') return json(route, [ENDPOINT])
    if (pathname === '/api/lineage/read-tables') return json(route, { tables: [] })
    if (pathname === '/api/ask/history') return json(route, [])
    if (pathname === '/api/ask/stream') {
      options.sent?.push(route.request().postDataJSON() as Record<string, unknown>)
      return stream(route, STEPS, options.answer ?? ANSWER)
    }
    if (/^\/api\/ask\/actions\/[^/]+\/(approve|reject)$/.test(pathname)) {
      if (options.action) return options.action(route)
      return json(route, { status: 'approved', result: { row_count: 1, rows: [[5]] } })
    }
    return json(route, [])
  })
  await page.goto('/')
  await expect(page.getByRole('button', { name: 'Agent: ask about your data' })).toBeVisible()
}

async function ask(page: Page, question: string) {
  await page.getByRole('textbox', { name: 'Ask the agent a question' }).fill(question)
  await page.keyboard.press('Enter')
}

test('/agent draws every step with its rows, then the answer as formatted text', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { sent })
  await page.goto('/agent')
  await ask(page, 'where is my shop data?')

  const work = page.getByTestId('agent-work')
  // Each tool call is a row of its own, with the tool and its one-line summary.
  const rows = page.getByTestId('agent-step')
  await expect(rows).toHaveCount(2)
  await expect(rows.nth(0)).toContainText('catalog_search')
  await expect(rows.nth(0)).toContainText('catalog_search: shop')
  await expect(rows.nth(1)).toContainText('sql_read: 12 rows')
  // A `sql_read` keeps the first ten rows and says how many it left out.
  await expect(rows.nth(1).locator('td')).toHaveCount(20)
  await expect(rows.nth(1)).toContainText('and 2 more rows')
  await expect(rows.nth(1)).toContainText('name-10')
  await expect(rows.nth(1)).not.toContainText('name-11')

  // The answer is Markdown as React elements: bold and a list, never the model's HTML.
  const answer = page.getByTestId('agent-answer')
  await expect(answer.locator('strong')).toHaveText('silver.shop')
  await expect(answer.locator('li')).toHaveCount(2)
  await expect(answer).not.toContainText('**')
  await expect(work.getByTestId('agent-working')).toHaveCount(0)

  // The statement the agent ran opens in the editor; it is never run here.
  await expect(page.getByTestId('agent-sql')).toHaveText(SQL)
  await page.getByRole('button', { name: 'Open in SQL editor' }).click()
  await expect(page).toHaveURL(/\/query\?/)
  expect(new URL(page.url()).searchParams.get('sql')).toBe(SQL)

  // The question went as a question, with no thread to begin with.
  expect(sent).toHaveLength(1)
  expect(sent[0].question).toBe('where is my shop data?')
  expect(sent[0].thread).toBeUndefined()
})

test('the work area renders model HTML as text, never as markup', async ({ page }) => {
  await stub(page, {
    answer: {
      ...ANSWER,
      sql: null,
      text: '<img src=x onerror=alert(1)> <b>hi</b>',
    },
  })
  await page.goto('/agent')
  await ask(page, 'which pipelines failed?')
  const answer = page.getByTestId('agent-answer')
  await expect(answer.getByText('<b>hi</b>')).toBeVisible()
  // Not one element the model wrote: no image is fetched, no tag is built.
  await expect(page.getByTestId('agent-answer').locator('img')).toHaveCount(0)
  await expect(answer.locator('b')).toHaveCount(0)
})

test('a second question carries the first answer as the thread', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { sent })
  await page.goto('/agent')
  await ask(page, 'where is my shop data?')
  await expect(page.getByTestId('agent-answer')).toBeVisible()

  await ask(page, 'and how many customers are in it?')
  await expect.poll(() => sent.length).toBe(2)
  expect(sent[1].thread).toEqual([
    {
      question: 'where is my shop data?',
      answer: `Your shop data is in **silver.shop**.\n\n- twelve rows\n- one table\n\nSQL: ${SQL}`,
    },
  ])
})

test('Open full screen carries the panel thread to the page', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { sent })
  await page.keyboard.press('Control+J')
  const panel = page.locator('#ask-panel')
  await expect(panel).toBeVisible()
  await ask(page, 'where is my shop data?')
  await expect(panel.getByTestId('ask-sql')).toHaveText(SQL)

  await panel.getByRole('button', { name: 'Open full screen' }).click()
  await expect(page).toHaveURL(/\/agent$/)
  // The thread the panel began is there, in words, and the next question continues it.
  const thread = page.getByTestId('agent-thread')
  await expect(thread).toContainText('where is my shop data?')
  await expect(thread).toContainText('silver.shop')

  await ask(page, 'and how many customers are in it?')
  await expect.poll(() => sent.length).toBe(2)
  expect(sent[1].thread).toHaveLength(1)
  expect(sent[1].thread?.[0]).toMatchObject({ question: 'where is my shop data?' })
})

test('New question empties the thread the model reads', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { sent })
  await page.goto('/agent')
  await ask(page, 'where is my shop data?')
  await expect(page.getByTestId('agent-answer')).toBeVisible()

  await page.getByRole('button', { name: 'New question' }).click()
  await ask(page, 'which tables may I read?')
  await expect.poll(() => sent.length).toBe(2)
  expect(sent[1].thread).toBeUndefined()
})

test('a proposed data change is decided on the full-screen page too', async ({ page }) => {
  const STATEMENT = "INSERT INTO bronze.shop.customers (id, name) VALUES (1001, 'Ada')"
  await stub(page, {
    answer: {
      ...ANSWER,
      sql: null,
      steps: [],
      text: 'I prepared the change; nothing ran.',
      pendingAction: {
        id: '5c1f1a2e-0000-4000-8000-000000000001',
        statement: STATEMENT,
        reason: 'One new customer, as asked.',
        expiresAt: new Date(Date.now() + 15 * 60_000).toISOString(),
      },
    },
  })
  await page.goto('/agent')
  await ask(page, 'add one customer to bronze.shop.customers')

  const answer = page.getByTestId('agent-answer')
  await expect(answer.getByText('Not run — you decide')).toBeVisible()
  await expect(page.getByTestId('ask-proposal-sql')).toHaveText(STATEMENT)
  await page.getByTestId('ask-proposal-approve').click()
  await expect(page.getByTestId('ask-proposal-outcome')).toHaveText('Approved · 5 rows')
})

test('on a phone the work area stacks under the thread', async ({ page }) => {
  await stub(page)
  await page.setViewportSize({ width: 390, height: 844 })
  await page.goto('/agent')
  await ask(page, 'where is my shop data?')
  await expect(page.getByTestId('agent-answer')).toBeVisible()

  const thread = await page.getByTestId('agent-thread').boundingBox()
  const work = await page.getByTestId('agent-work').boundingBox()
  expect(thread).not.toBeNull()
  expect(work).not.toBeNull()
  // The thread comes first and the work starts below it, not beside it.
  expect(work!.y).toBeGreaterThanOrEqual(thread!.y + thread!.height - 1)
})
