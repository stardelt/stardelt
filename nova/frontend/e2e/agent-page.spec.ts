import { test, expect, type Page, type Route } from '@playwright/test'
import { docShot } from './doc-shot'
import { NO_VALUES_NOTE, ONE_VALUE_NOTE } from '../src/components/AgentComposer'
import { sseEvents } from '../src/sse'
import { conversationParam } from '../src/agentThread'

// The Agent page (stardelt/stardelt#2418, stardelt/stardelt#2467): one conversation column
// beside History. Every turn keeps its whole answer — the words, the steps, the Result and
// the statement — and a running question shows its work, its seconds and **Stop**. Every
// `/api/**` call is stubbed, so the spec is the evidence until the lab run puts screenshots
// on the ticket.
//
// `nova/frontend` has no unit-test runner, so the SSE parser's own tests live here too: they
// are plain Node assertions, with no browser.

test('conversationParam accepts only a positive integer id', () => {
  expect(conversationParam('7')).toBe(7)
  expect(conversationParam(null)).toBeNull()
  expect(conversationParam('')).toBeNull()
  expect(conversationParam('0')).toBeNull()
  expect(conversationParam('-1')).toBeNull()
  expect(conversationParam('07')).toBeNull()
  expect(conversationParam('7x')).toBeNull()
  expect(conversationParam('7/../admin')).toBeNull()
})

test('/agent?conversation=2 opens the stored conversation from the URL', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { sent })
  await page.goto('/agent?conversation=2')

  await expect(page.getByTestId('agent-turn')).toHaveCount(1)
  await expect(page.getByTestId('agent-turn')).toContainText('How many orders came in this week?')
  expect(sent).toHaveLength(0)

  await page.getByRole('button', { name: 'New question' }).click()
  await expect(page.getByText('Ask reads the tables you can see', { exact: false })).toBeVisible()
  expect(page.url()).not.toContain('conversation=')
})

test('/agent?conversation=9 shows the error and no turns when the conversation is refused', async ({ page }) => {
  await stub(page, { conversationError: true })
  await page.goto('/agent?conversation=9')

  await expect(page.getByRole('alert')).toContainText('no such conversation')
  await expect(page.getByTestId('agent-turn')).toHaveCount(0)
})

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
  is_admin: false, groups: ['analytics'], agent_writes: true,
}

/** A ready endpoint: purpose ask, reachable, answers in JSON. */
const ENDPOINT = {
  name: 'lab', model: 'llama-3.3-70b', location: 'on-premise', purposes: ['ask'],
  sendRows: false, agentWrites: true, reachable: true, toolCalling: true, jsonOutput: true,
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

/** Two conversations in History, as `GET /api/ask/conversations` answers them (#2466). */
const CONVERSATIONS = [
  { id: 2, title: 'How many orders came in this week?', turns: 1, updatedAt: '2026-11-15T10:00:00Z', pinned: false },
]

/** One stored conversation with one turn, as `GET /api/ask/conversations/2` answers it. */
const CONVERSATION = {
  id: 2, pinned: false,
  turns: [
    {
      question: 'How many orders came in this week?',
      answer: {
        endpoint: 'lab', model: 'llama-3.3-70b', callId: 43,
        sql: 'SELECT count(*) AS orders FROM lakehouse.staging.orders',
        sentence: 'Orders placed in the last seven days.',
        explain: 'passed', error: null, mode: 'sql', text: null, steps: [], draftSql: null,
      },
    },
  ],
}

/** Every call the shell and the page make; `sent` collects the questions asked. */
async function stub(page: Page, options: {
  answer?: unknown
  /** One answer per streamed question, in order; the last one repeats. */
  answers?: unknown[]
  /** The steps the stream sends; [`STEPS`] by default. */
  steps?: unknown[]
  sent?: Array<Record<string, unknown>>
  /** A route that never answers: the question stays running (the **Stop** case). */
  hang?: boolean
  conversations?: unknown
  conversation?: unknown
  /** `GET /api/ask/conversations/{id}` answers 404 for any id. */
  conversationError?: boolean
  /** What `POST /api/ask/actions/{id}/approve` answers; `approved` with one row by default. */
  action?: (route: Route) => void
  /** The managed agent pod: `GET`/`POST /api/agent-pods`, `DELETE /api/agent-pods/{name}`. */
  pod?: (route: Route, method: string) => void
  /** The questions asked of the pod (`POST /api/agent-pods/{name}/ask`), in order. */
  podSent?: Array<Record<string, unknown>>
  /** The jobs started on the pod (`POST /api/agent-pods/{name}/jobs`), in order. */
  podJobSent?: Array<Record<string, unknown>>
  /** What `POST /api/agent-pods/{name}/jobs` answers; a running job by default. */
  podJobs?: (route: Route) => void
  /** What the pod's stream answers with; `{ text }` by default. */
  podAnswer?: unknown
  /** The checked plan the pod's stream carries as one `pending` event, if any. */
  podPending?: unknown
  /** What `GET /api/me` answers; `ME` (a member) by default. */
  me?: unknown
  /** What `/api/model-endpoints` answers; one ready row by default. */
  endpoints?: unknown[]
  /** What `GET /api/ask/runs` answers; no running runs, by default. */
  runs?: (route: Route) => void
  /** What `GET /api/ask/runs/{id}/events` streams; a 404 by default. */
  attach?: (route: Route) => void
} = {}) {
  let streamed = 0
  await page.route('**/api/**', async (route) => {
    const { pathname } = new URL(route.request().url())
    if (pathname === '/api/me') return json(route, options.me ?? ME)
    if (pathname === '/api/settings') return json(route, {})
    if (pathname === '/api/apps/links') return json(route, [])
    if (pathname === '/api/catalog/metrics') return json(route, METRICS)
    if (pathname === '/api/model-endpoints') return json(route, options.endpoints ?? [ENDPOINT])
    if (pathname === '/api/agent-evals') return json(route, { day: null, results: [], regressions: [] })
    if (pathname === '/api/lineage/read-tables') return json(route, { tables: [] })
    if (pathname === '/api/ask/runs') {
      return options.runs ? options.runs(route) : json(route, { runs: [] })
    }
    if (/^\/api\/ask\/runs\/[^/]+\/events$/.test(pathname)) {
      return options.attach
        ? options.attach(route)
        : json(route, { error: 'no such Agent run' }, 404)
    }
    if (pathname === '/api/ask/conversations') return json(route, options.conversations ?? CONVERSATIONS)
    if (/^\/api\/ask\/conversations\/\d+$/.test(pathname)) {
      if (options.conversationError) return json(route, { error: 'no such conversation' }, 404)
      return json(route, options.conversation ?? CONVERSATION)
    }
    if (pathname === '/api/ask/stream') {
      options.sent?.push(route.request().postDataJSON() as Record<string, unknown>)
      if (options.hang) {
        // A stream that never settles: the person can only stop it.
        await new Promise(resolve => setTimeout(resolve, 20_000))
        await route.fulfill({ status: 204 }).catch(() => {})
        return
      }
      const answer = options.answers
        ? options.answers[Math.min(streamed++, options.answers.length - 1)]
        : options.answer ?? ANSWER
      return stream(route, options.steps ?? STEPS, answer)
    }
    if (/^\/api\/ask\/actions\/[^/]+\/(approve|reject)$/.test(pathname)) {
      if (options.action) return options.action(route)
      return json(route, { status: 'approved', result: { row_count: 1, rows: [[5]] } })
    }
    if (/^\/api\/agent-pods\/[^/]+\/ask$/.test(pathname)) {
      options.podSent?.push(route.request().postDataJSON() as Record<string, unknown>)
      const podBody =
        (options.podPending
          ? `event: pending\ndata: ${JSON.stringify(options.podPending)}\n\n`
          : '')
        + (options.steps ?? STEPS).map(step => `event: step\ndata: ${JSON.stringify(step)}\n\n`).join('')
        + `event: answer\ndata: ${JSON.stringify(options.podAnswer ?? { text: 'Your pod ran the job.' })}\n\n`
      return route.fulfill({
        status: 200,
        contentType: 'text/event-stream',
        body: podBody,
      })
    }
    if (/^\/api\/agent-pods\/[^/]+\/jobs$/.test(pathname)) {
      options.podJobSent?.push(route.request().postDataJSON() as Record<string, unknown>)
      if (options.podJobs) return options.podJobs(route)
      return json(route, { id: 'job-1', state: 'running' }, 202)
    }
    if (pathname === '/api/agent-pods' || /^\/api\/agent-pods\/[^/]+$/.test(pathname)) {
      if (options.pod) return options.pod(route, route.request().method())
      return json(route, [])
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

test('/agent draws one answer: the words, Worked, the Result and the SQL', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { sent })
  await page.goto('/agent')
  await ask(page, 'where is my shop data?')

  // The answer is Markdown as React elements: bold and a list, never the model's HTML.
  const answer = page.getByTestId('agent-answer')
  await expect(answer.locator('strong')).toHaveText('silver.shop')
  await expect(answer.locator('ul li')).toHaveCount(2)
  await expect(answer).not.toContainText('**')
  await expect(answer.getByTestId('agent-working')).toHaveCount(0)

  // The steps are one muted count (D1); opening it shows a row per tool call (D2), each
  // summary without the tool name it would repeat.
  const workedToggle = answer.getByTestId('agent-worked-toggle')
  await expect(workedToggle).toHaveText('Worked · 2 steps')
  await workedToggle.click()
  const steps = answer.getByTestId('agent-step')
  await expect(steps).toHaveCount(2)
  await expect(steps.nth(0)).toContainText('catalog_search')
  await expect(steps.nth(0)).toContainText('shop')
  await expect(steps.nth(0)).not.toContainText('catalog_search:')
  await expect(steps.nth(1)).toContainText('12 rows')

  // A step's rows are its own closed table: the first ten, and how many it left out.
  const stepRows = steps.nth(1).getByTestId('agent-step-rows')
  await expect(stepRows.locator('table')).toBeHidden()
  await stepRows.locator('summary').click()
  await expect(stepRows.locator('table')).toBeVisible()
  await expect(steps.nth(1).locator('td')).toHaveCount(20)
  await expect(steps.nth(1)).toContainText('name-10')
  await expect(steps.nth(1)).not.toContainText('name-11')
  await expect(steps.nth(1)).toContainText('and 2 more rows')

  // The Result (D1): the last `sql_read` rows, ten of twelve at first, all of them on demand.
  const result = answer.getByTestId('agent-result')
  await expect(result).toBeVisible()
  await expect(result.getByTestId('agent-result-table').locator('th')).toHaveCount(0)
  await expect(result.getByTestId('agent-result-table').locator('tr')).toHaveCount(10)
  await expect(result).toContainText('name-10')
  await expect(result).not.toContainText('name-11')
  await expect(result).toContainText('12 rows')
  await result.getByRole('button', { name: 'Show all' }).click()
  await expect(result.getByTestId('agent-result-table').locator('tr')).toHaveCount(12)
  await expect(result).toContainText('name-12')

  // The statement is a closed disclosure, and it opens in the editor, never runs here.
  await expect(answer.getByTestId('ask-sql')).toHaveText(SQL)
  await answer.getByTestId('ask-sql-toggle').click()
  await expect(answer.getByTestId('ask-sql')).toBeVisible()
  await page.getByRole('button', { name: 'Open in SQL editor' }).click()
  await expect(page).toHaveURL(/\/query\?/)
  expect(new URL(page.url()).searchParams.get('sql')).toBe(SQL)

  // The question went as a question, with no thread to begin with.
  expect(sent).toHaveLength(1)
  expect(sent[0].question).toBe('where is my shop data?')
  expect(sent[0].thread).toBeUndefined()
})

test('the Result table names its columns', async ({ page }) => {
  const COUNTED = [
    {
      tool: 'sql_read',
      arguments: { sql: 'SELECT country, count(*) AS n FROM silver.users GROUP BY country' },
      summary: 'sql_read: 2 rows',
      rows: [['US', 412], ['GB', 120]],
      columns: ['country', 'n'],
    },
  ]
  await stub(page, {
    steps: COUNTED,
    answer: { ...ANSWER, sql: null, steps: COUNTED, tables: [] },
  })
  await page.goto('/agent')
  await ask(page, 'how many users per country?')

  // The Result names its columns from the step's `columns` (#2515 D3), and says how many rows.
  const answer = page.getByTestId('agent-answer')
  const result = answer.getByTestId('agent-result')
  const table = result.getByTestId('agent-result-table')
  await expect(table.locator('th')).toHaveText(['country', 'n'])
  await expect(table.locator('tbody tr')).toHaveCount(2)
  await expect(result).toContainText('412')
  await expect(result).toContainText('120')
  await expect(result).toContainText('2 rows')

  // A step's own rows under Worked carry the same header.
  await answer.getByTestId('agent-worked-toggle').click()
  const stepRows = answer.getByTestId('agent-step-rows')
  await stepRows.locator('summary').click()
  await expect(stepRows.locator('th')).toHaveText(['country', 'n'])
})

test('the answer renders model HTML as text, never as markup', async ({ page }) => {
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
  await expect(answer.locator('img')).toHaveCount(0)
  await expect(answer.locator('b')).toHaveCount(0)
})

test('a second question keeps the first answer', async ({ page }) => {
  await stub(page, {
    answers: [
      ANSWER,
      { ...ANSWER, sql: null, steps: [], text: 'The orders live in **silver.orders**.' },
    ],
  })
  await page.goto('/agent')
  await ask(page, 'where is my shop data?')
  await expect(page.getByTestId('agent-answer')).toHaveCount(1)
  await expect(page.getByTestId('agent-working')).toHaveCount(0)

  await ask(page, 'and where are the orders?')
  const answers = page.getByTestId('agent-answer')
  await expect(answers).toHaveCount(2)
  // Both answers stay, each drawn as Markdown.
  await expect(answers.nth(0).locator('strong')).toHaveText('silver.shop')
  await expect(answers.nth(1).locator('strong')).toHaveText('silver.orders')
  await expect(page.getByTestId('agent-turn')).toHaveCount(2)

  // The screenshots of #2467: two answers, at 1440 and 390 px.
  await page.setViewportSize({ width: 1440, height: 900 })
  await page.getByTestId('agent-turns').evaluate(el => { el.scrollTop = 0 })
  await docShot(page, '2467/agent-two-answers-1440.png')
  await page.setViewportSize({ width: 390, height: 844 })
  // Let the shell's nav finish its slide, then show the end of the conversation.
  await page.waitForTimeout(500)
  await page.getByTestId('agent-turns').evaluate(el => { el.scrollTop = el.scrollHeight })
  await expect(answers.nth(1)).toBeVisible()
  await docShot(page, '2467/agent-two-answers-390.png')
})

test('the thread shows no raw Markdown', async ({ page }) => {
  await stub(page)
  await page.goto('/agent')
  await ask(page, 'where is my shop data?')
  await expect(page.getByTestId('agent-answer')).toBeVisible()
  // The marks became elements; the text a reader sees carries no `**`.
  await expect(page.locator('body')).not.toContainText('**')
  await expect(page.getByTestId('agent-answer').locator('strong')).toHaveText('silver.shop')
})

test('Stop ends the running turn as Stopped', async ({ page }) => {
  await stub(page, { hang: true })
  await page.setViewportSize({ width: 1440, height: 900 })
  await page.goto('/agent')
  await ask(page, 'where is my shop data?')

  const working = page.getByTestId('agent-working')
  await expect(working).toBeVisible()
  await expect(working).toContainText('working…')
  await expect(page.getByRole('button', { name: 'Stop' })).toBeVisible()
  // The screenshot of #2467: a running turn with Stop, at 1440 px.
  await docShot(page, '2467/agent-running-1440.png')

  await page.setViewportSize({ width: 390, height: 844 })
  await page.reload()
  await ask(page, 'where is my shop data?')
  await expect(working).toBeVisible()
  await expect(page.getByRole('button', { name: 'Stop' })).toBeVisible()
  // The screenshot of #2467: the same, at 390 px.
  await docShot(page, '2467/agent-running-390.png')

  await page.getByRole('button', { name: 'Stop' }).click()
  await expect(page.getByTestId('agent-stopped')).toHaveText('Stopped')
  await expect(page.getByTestId('agent-working')).toHaveCount(0)
})

test('Shift+Enter adds a line and Enter sends', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { sent })
  await page.goto('/agent')

  const box = page.getByRole('textbox', { name: 'Ask the agent a question' })
  await box.fill('where is my shop data?')
  await page.keyboard.press('Shift+Enter')
  await page.keyboard.type('and how many rows?')
  await expect(box).toHaveValue('where is my shop data?\nand how many rows?')

  await page.keyboard.press('Enter')
  await expect.poll(() => sent.length).toBe(1)
  expect(sent[0].question).toBe('where is my shop data?\nand how many rows?')
  await expect(box).toHaveValue('')
})

test('a second question carries the first answer as the thread', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { sent })
  await page.goto('/agent')
  await ask(page, 'where is my shop data?')
  await expect(page.getByTestId('agent-answer')).toBeVisible()
  await expect(page.getByTestId('agent-working')).toHaveCount(0)

  await ask(page, 'and how many customers are in it?')
  await expect.poll(() => sent.length).toBe(2)
  expect(sent[1].thread).toEqual([
    {
      question: 'where is my shop data?',
      answer: `Your shop data is in **silver.shop**.\n\n- twelve rows\n- one table\n\nSQL: ${SQL}`,
    },
  ])
})

test('Open full screen carries the panel turns to the page', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { sent })
  await page.keyboard.press('Control+J')
  const panel = page.locator('#ask-panel')
  await expect(panel).toBeVisible()
  // Ask for an Agent answer: the page continues the conversation in this mode (#2875).
  await panel.getByRole('group', { name: 'Mode' }).getByRole('button', { name: 'Agent', exact: true }).click()
  await ask(page, 'where is my shop data?')
  await expect(panel.getByTestId('ask-sql')).toHaveText(SQL)

  await panel.getByRole('button', { name: 'Open full screen' }).click()
  await expect(page).toHaveURL(/\/agent$/)
  // The turns the panel began are there, with their answers (D6).
  await expect(page.getByTestId('agent-turn')).toHaveCount(1)
  await expect(page.getByTestId('agent-answer').locator('strong')).toHaveText('silver.shop')
  await expect(
    page.getByRole('group', { name: 'Mode' }).getByRole('button', { name: 'Agent', exact: true }),
  ).toHaveAttribute('aria-pressed', 'true')

  await ask(page, 'and how many customers are in it?')
  await expect.poll(() => sent.length).toBe(2)
  expect(sent[1].mode).toBe('agent')
  expect(sent[1].thread).toHaveLength(1)
  expect(sent[1].thread?.[0]).toMatchObject({ question: 'where is my shop data?' })
})

test('Open full screen stops a running question and offers to ask it again', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { sent, hang: true })
  // The shell attaches its keydown listener once an endpoint can answer (Shell.tsx), and
  // `stub` already waits for the Agent button that implies it.
  await page.keyboard.press('Control+J')
  const panel = page.locator('#ask-panel')
  await expect(panel).toBeVisible()

  await panel.getByRole('textbox', { name: 'Ask the agent a question' }).fill('where is my shop data?')
  await page.keyboard.press('Enter')
  await expect(panel.getByTestId('agent-working')).toBeVisible()

  await panel.getByRole('button', { name: 'Open full screen' }).click()
  await expect(page).toHaveURL(/\/agent$/)
  // One conversation, the question kept, the turn marked stopped, nothing still working.
  await expect(page.getByTestId('agent-turn')).toHaveCount(1)
  await expect(page.getByTestId('agent-stopped')).toHaveText('Stopped')
  await expect(page.getByTestId('agent-working')).toHaveCount(0)
  await expect(page.getByTestId('agent-turn')).toContainText('where is my shop data?')

  // The page offers the same question again, and it is the same conversation.
  await page.getByRole('button', { name: 'Ask again' }).click()
  await expect.poll(() => sent.length).toBe(2)
  expect(sent[1].question).toBe('where is my shop data?')
  await expect(page.getByTestId('agent-turn')).toHaveCount(2)
  await expect(page.getByTestId('agent-working')).toBeVisible()
})

test('the panel offers Ask again after Stop, like the page', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { sent, hang: true })
  await page.keyboard.press('Control+J')
  const panel = page.locator('#ask-panel')
  await expect(panel).toBeVisible()
  await ask(page, 'where is my shop data?')
  await expect(panel.getByTestId('agent-working')).toBeVisible()
  await panel.getByRole('button', { name: 'Stop' }).click()
  await expect(panel.getByTestId('ask-stopped')).toHaveText('Stopped')
  await panel.getByRole('button', { name: 'Ask again' }).click()
  await expect.poll(() => sent.length).toBe(2)
  expect(sent[1].question).toBe('where is my shop data?')
  await expect(panel.getByTestId('agent-working')).toBeVisible()
})

test('on the page, ↑ in the empty field recalls the last question', async ({ page }) => {
  await stub(page)
  await page.goto('/agent')
  await ask(page, 'where is my shop data?')
  await expect(page.getByTestId('agent-answer')).toBeVisible()
  await expect(page.getByTestId('agent-working')).toHaveCount(0)
  const box = page.getByRole('textbox', { name: 'Ask the agent a question' })
  await box.focus()
  await expect(box).toHaveValue('')
  await page.keyboard.press('ArrowUp')
  await expect(box).toHaveValue('where is my shop data?')
})

test('New question empties the thread the model reads', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { sent })
  await page.goto('/agent')
  await ask(page, 'where is my shop data?')
  await expect(page.getByTestId('agent-answer')).toBeVisible()
  await expect(page.getByTestId('agent-working')).toHaveCount(0)

  await page.getByRole('button', { name: 'New question' }).click()
  await expect(page.getByTestId('agent-turn')).toHaveCount(0)
  await ask(page, 'which tables may I read?')
  await expect.poll(() => sent.length).toBe(2)
  expect(sent[1].thread).toBeUndefined()
})

test('the composer starts in Ask and sends mode ask', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { answer: { ...ANSWER, mode: 'ask' }, sent })
  await page.goto('/agent')

  // Ask is the default (#2875): it reads only, and it changes nothing.
  const modes = page.getByRole('group', { name: 'Mode' })
  await expect(modes.getByRole('button', { name: 'Ask', exact: true })).toHaveAttribute('aria-pressed', 'true')
  await expect(modes.getByRole('button', { name: 'Agent', exact: true })).toHaveAttribute('aria-pressed', 'false')
  await expect(page.getByRole('textbox', { name: 'Ask the agent a question' }))
    .toHaveAttribute('placeholder', 'Ask about your data…')

  await ask(page, 'where is my shop data?')
  await expect.poll(() => sent.length).toBe(1)
  expect(sent[0].mode).toBe('ask')
  await expect(page.getByTestId('agent-answer').getByTestId('agent-mode-badge')).toHaveText('Ask')
})

test('Agent is sent after switching, and New question resets it', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { sent })
  await page.goto('/agent')

  const modes = page.getByRole('group', { name: 'Mode' })
  const field = page.getByRole('textbox', { name: 'Ask the agent a question' })
  // Alt+M switches without leaving the question (#2875).
  await field.focus()
  await page.keyboard.press('Alt+m')
  await expect(modes.getByRole('button', { name: 'Agent', exact: true })).toHaveAttribute('aria-pressed', 'true')
  await expect(field).toHaveAttribute('placeholder', 'Tell the agent what to do…')

  await ask(page, 'add one customer to bronze.shop.customers')
  await expect.poll(() => sent.length).toBe(1)
  expect(sent[0].mode).toBe('agent')
  await expect(page.getByTestId('agent-answer').getByTestId('agent-mode-badge')).toHaveText('Agent')

  // A new question starts in Ask, whatever the last one ran in.
  await page.getByRole('button', { name: 'New question' }).click()
  await expect(modes.getByRole('button', { name: 'Ask', exact: true })).toHaveAttribute('aria-pressed', 'true')
  await ask(page, 'where is my shop data?')
  await expect.poll(() => sent.length).toBe(2)
  expect(sent[1].mode).toBe('ask')
})

test('Agent is disabled outside the agent groups, and the switch says why', async ({ page }) => {
  // The same group rule as the panel (#2879), on the page's own composer.
  await stub(page, { me: { ...ME, agent_writes: false } })
  await page.goto('/agent')

  const agent = page.getByRole('group', { name: 'Mode' }).getByRole('button', { name: 'Agent', exact: true })
  await expect(agent).toBeDisabled()
  await agent.hover()
  await expect(page.locator('[data-slot=tooltip-content]'))
    .toHaveText('agent mode is limited to the groups an administrator named (agentWriteGroups)')

  // Neither a click nor Alt+M chooses it: the question stays in Ask.
  await agent.click({ force: true })
  await expect(agent).toHaveAttribute('aria-pressed', 'false')
  await page.getByRole('textbox', { name: 'Ask the agent a question' }).focus()
  await page.keyboard.press('Alt+m')
  await expect(agent).toHaveAttribute('aria-pressed', 'false')
})

test('the page says the model does not see values', async ({ page }) => {
  // The fixture endpoint keeps `sendRows: false`: the same note as the panel (#3112).
  await stub(page)
  await page.goto('/agent')
  await expect(page.getByTestId('agent-values-note')).toHaveText(NO_VALUES_NOTE)

  // A one-row, one-column result still reaches the model: the note names single numbers.
  await page.unrouteAll()
  await stub(page, { endpoints: [{ ...ENDPOINT, sendAggregates: true }] })
  await page.goto('/agent')
  await expect(page.getByTestId('agent-values-note')).toHaveText(ONE_VALUE_NOTE)
})

test('an Ask answer never shows Approve', async ({ page }) => {
  const STATEMENT = "INSERT INTO bronze.shop.customers (id, name) VALUES (1001, 'Ada')"
  await stub(page, {
    answer: {
      ...ANSWER,
      mode: 'ask',
      sql: null,
      steps: [],
      text: 'I prepared the change; nothing ran.',
      // A proposal an Ask turn must never draw a card for (#2875): the server never offers
      // the tool in Ask, and a stored Ask turn never brings one back.
      pendingAction: {
        id: '5c1f1a2e-0000-4000-8000-000000000002',
        statement: STATEMENT,
        reason: 'One new customer, as asked.',
        expiresAt: new Date(Date.now() + 15 * 60_000).toISOString(),
      },
    },
  })
  await page.goto('/agent')
  await ask(page, 'add one customer to bronze.shop.customers')

  const answer = page.getByTestId('agent-answer')
  await expect(answer).toBeVisible()
  await expect(answer.getByTestId('agent-mode-badge')).toHaveText('Ask')
  await expect(answer.getByTestId('ask-proposal')).toHaveCount(0)
  await expect(answer.getByRole('button', { name: 'Approve' })).toHaveCount(0)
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

test('a plan card shows three steps and their outcomes', async ({ page }) => {
  const SQL_STEP = "INSERT INTO bronze.shop.customers (id, name) VALUES (1001, 'Ada')"
  await stub(page, {
    answer: {
      ...ANSWER,
      sql: null,
      steps: [],
      text: 'I prepared the plan; nothing ran.',
      pendingAction: {
        id: '5c1f1a2e-0000-4000-8000-000000000003',
        statement: '',
        reason: 'One row, then two runs.',
        expiresAt: new Date(Date.now() + 15 * 60_000).toISOString(),
        steps: [
          {
            kind: 'sql', sql: SQL_STEP, tool: null, arguments: null,
            class: 'data', target: 'bronze', argumentsSha256: 'aaa',
          },
          {
            kind: 'tool', sql: null, tool: 'pipeline_start',
            arguments: { pipeline: 'demo/shop-1-bronze' },
            class: 'data', target: 'pipeline demo/shop-1-bronze', argumentsSha256: 'bbb',
          },
          {
            kind: 'tool', sql: null, tool: 'pipeline_start',
            arguments: { pipeline: 'demo/shop-1-silver' },
            class: 'data', target: 'pipeline demo/shop-1-silver', argumentsSha256: 'ccc',
          },
        ],
      },
    },
    action: (route) => json(route, {
      status: 'approved',
      result: {
        steps: [
          { status: 'ran', detail: { row_count: 1, rows: [[1000]] } },
          { status: 'ran', detail: { runId: 'run-bronze-1', state: 'queued', type: 'manual' } },
          { status: 'ran', detail: { runId: 'run-silver-1', state: 'queued', type: 'manual' } },
        ],
      },
    }),
  })
  await page.goto('/agent')
  await ask(page, 'insert one row into bronze.shop.customers and then run shop-1-bronze and shop-1-silver')

  const proposal = page.getByTestId('ask-proposal')
  await expect(proposal).toBeVisible()
  await expect(page.getByTestId('ask-proposal-step')).toHaveCount(3)
  await expect(page.getByTestId('ask-proposal-step-class')).toHaveText(['data', 'data', 'data'])
  await expect(page.getByTestId('ask-proposal-sql')).toHaveText(SQL_STEP)
  await expect(proposal).toContainText('pipeline demo/shop-1-bronze')
  await expect(proposal).toContainText('pipeline demo/shop-1-silver')
  await expect(page.getByTestId('ask-proposal-pipelines-note'))
    .toHaveText('Pipeline starts begin together; their schedule chains them')

  await page.getByTestId('ask-proposal-approve').click()
  await expect(page.getByTestId('ask-proposal-outcome')).toHaveText('Approved')
  const outcomes = page.getByTestId('ask-proposal-step-outcome')
  await expect(outcomes).toHaveCount(3)
  await expect(outcomes.nth(0)).toHaveText('Ran as you · 1000 rows')
  await expect(outcomes.nth(1)).toContainText('Started run shop-1-bronze/run-bronze-1')
  await expect(outcomes.nth(2)).toContainText('Started run shop-1-silver/run-silver-1')
  await expect(page.getByTestId('ask-proposal-step-run-link').first())
    .toHaveAttribute('href', '/pipelines/demo/shop-1-bronze/runs/run-bronze-1')
})

test('at 1440 px History is a sidebar beside the conversation', async ({ page }) => {
  await stub(page)
  await page.setViewportSize({ width: 1440, height: 900 })
  await page.goto('/agent')
  const history = page.getByTestId('agent-history')
  await expect(history).toBeVisible()
  await expect(history.getByRole('button', { name: 'New conversation' })).toBeVisible()
  await expect(history.locator('[data-testid=history-open]')).toHaveCount(1)
  // The conversation is the column beside it, and the composer is pinned at its foot.
  const column = await page.getByTestId('agent-conversation').boundingBox()
  const sidebar = await history.boundingBox()
  expect(column!.x).toBeGreaterThan(sidebar!.x + sidebar!.width - 1)
  await expect(page.getByTestId('agent-conversation').getByRole('button', { name: 'Send the question' })).toBeVisible()
})

test('on a phone History opens as a drawer', async ({ page }) => {
  await stub(page)
  await page.setViewportSize({ width: 390, height: 844 })
  await page.goto('/agent')
  await expect(page.getByTestId('agent-history')).toBeHidden()

  await page.getByRole('button', { name: 'History', exact: true }).click()
  const drawer = page.getByRole('dialog', { name: 'Conversations' })
  await expect(drawer).toBeVisible()
  await drawer.locator('[data-testid=history-open]').first().click()
  await expect(drawer).toHaveCount(0)
  // The stored conversation comes back on the page, every turn with its answer.
  await expect(page.getByTestId('agent-answer')).toContainText('Orders placed in the last seven days.')
  // Its last turn is a `sql` one, so the next question asks in Ask (#2875).
  await expect(
    page.getByRole('group', { name: 'Mode' }).getByRole('button', { name: 'Ask', exact: true }),
  ).toHaveAttribute('aria-pressed', 'true')
})

test('the Agent page starts and stops your managed pod', async ({ page }) => {
  let pod: unknown = null
  const sent: Array<Record<string, unknown>> = []
  await stub(page, {
    pod: (route, method) => {
      if (method === 'GET') return json(route, pod ? [pod] : [])
      if (method === 'POST') {
        sent.push(route.request().postDataJSON() as Record<string, unknown>)
        pod = { name: 'agent-pod', podName: 'ab12cd34ef56ab78', phase: 'Pending', idleStopMinutes: 60, modelEndpoint: 'lab' }
        return json(route, pod)
      }
      if (method === 'DELETE') {
        pod = null
        return route.fulfill({ status: 204 })
      }
      return json(route, [])
    },
  })
  await page.goto('/agent')
  const card = page.getByTestId('agent-pod')
  await expect(card).toContainText('not running')
  await page.getByRole('button', { name: 'Start' }).click()
  await expect(page.getByTestId('agent-pod-phase')).toHaveText('Pending')
  await expect(card).toContainText('ab12cd34ef56ab78')
  expect(sent).toEqual([{ modelEndpoint: 'auto' }])
  await page.getByRole('button', { name: 'Stop' }).click()
  await expect(page.getByTestId('agent-pod-phase')).toHaveText('not running')
})

test('an install without managed pods shows an admin the sentence and no button', async ({ page }) => {
  await stub(page, {
    me: { ...ME, is_admin: true },
    pod: route =>
      json(route, { error: 'managed agent pods are not configured on this platform: set NOVA_AGENT_IMAGE' }, 503),
  })
  await page.goto('/agent')
  await expect(page.getByTestId('agent-pod-note')).toContainText('managed agent pods are not configured')
  await expect(page.getByRole('button', { name: 'Start' })).toHaveCount(0)
})

test('an install without managed pods shows a member nothing', async ({ page }) => {
  await stub(page, {
    pod: route =>
      json(route, { error: 'managed agent pods are not configured on this platform: set NOVA_AGENT_IMAGE' }, 503),
  })
  await page.goto('/agent')
  await expect(page.getByTestId('agent-pod-note')).toHaveCount(0)
  await expect(page.getByRole('button', { name: 'Start' })).toHaveCount(0)
  await expect(page.getByTestId('agent-pod')).toHaveCount(0)
})

test('/agent asks the managed pod while it is Running, and says so', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  const podSent: Array<Record<string, unknown>> = []
  await stub(page, {
    sent,
    podSent,
    pod: route => json(route, [{
      name: 'alice-pod', phase: 'Running', podName: 'agent-alice-pod',
      idleStopMinutes: 60, modelEndpoint: 'lab',
    }]),
  })
  await page.goto('/agent')
  await ask(page, 'run the dbt job')

  const answer = page.getByTestId('agent-answer')
  await expect(answer).toContainText('Your pod ran the job.')
  await expect(answer).toContainText('answered by your managed pod')
  await expect(answer.getByTestId('agent-worked-toggle')).toHaveText('Worked · 2 steps')
  await expect(page.getByTestId('agent-pod-history-note')).toBeVisible()
  expect(podSent).toEqual([{ question: 'run the dbt job', thread: [], mode: 'ask' }])
  expect(sent).toEqual([])
})

test('/agent asks Nova when no managed pod is running', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { sent, pod: route => json(route, [{ name: 'alice-pod', phase: 'Stopped', idleStopMinutes: 60, modelEndpoint: 'lab' }]) })
  await page.goto('/agent')
  await ask(page, 'where is my shop data?')
  await expect(page.getByTestId('agent-answer')).toContainText('silver.shop')
  expect(sent).toHaveLength(1)
})

test('/agent in Agent mode shows the pod-proposed plan as an approval card', async ({ page }) => {
  const podSent: Array<Record<string, unknown>> = []
  const STATEMENT = "INSERT INTO bronze.shop.customers (id, name) VALUES (1001, 'Ada')"
  await stub(page, {
    podSent,
    pod: route => json(route, [{
      name: 'alice-pod', phase: 'Running', podName: 'agent-alice-pod',
      idleStopMinutes: 60, modelEndpoint: 'lab',
    }]),
    podPending: {
      id: '5c1f1a2e-0000-4000-8000-000000000004',
      statement: STATEMENT,
      reason: 'One new customer, as asked.',
      expiresAt: new Date(Date.now() + 15 * 60_000).toISOString(),
    },
    podAnswer: { text: 'I proposed a plan; approve or reject it in the Agent panel.' },
  })
  await page.goto('/agent')
  await page.getByRole('group', { name: 'Mode' }).getByRole('button', { name: 'Agent', exact: true }).click()
  await ask(page, 'add one customer to bronze.shop.customers')

  const answer = page.getByTestId('agent-answer')
  await expect(answer.getByTestId('ask-proposal')).toBeVisible()
  await expect(page.getByTestId('ask-proposal-sql')).toHaveText(STATEMENT)
  expect(podSent).toEqual([{
    question: 'add one customer to bronze.shop.customers', thread: [], mode: 'agent',
  }])
})

test('/agent continues an inline budget-exhausted answer in the managed pod', async ({ page }) => {
  const podJobSent: Array<Record<string, unknown>> = []
  const startedPods: Array<Record<string, unknown>> = []
  let pod: unknown = null
  const STEP = {
    tool: 'sql_read',
    arguments: { sql: 'SELECT count(*) FROM silver.shop' },
    summary: 'sql_read: 1 row',
    rows: null,
  }
  const EXHAUSTED = {
    ...ANSWER,
    text: 'I stopped after 24 tool calls, so this answer may be incomplete.',
    budget: {
      limits: { maxModelCalls: 16, maxToolCalls: 24, maxProposals: 3, maxMinutes: 10 },
      used: { modelCalls: 16, toolCalls: 24, proposals: 0, elapsedSeconds: 120 },
    },
  }
  await stub(page, {
    me: { ...ME, agent_pods: true },
    answers: [EXHAUSTED],
    podJobSent,
    pod: (route, method) => {
      if (method === 'GET') return json(route, pod ? [pod] : [])
      if (method === 'POST') {
        startedPods.push(route.request().postDataJSON() as Record<string, unknown>)
        pod = {
          name: 'alice-pod', podName: 'agent-alice-pod', phase: 'Running',
          idleStopMinutes: 60, modelEndpoint: 'lab',
        }
        return json(route, pod)
      }
      return route.fulfill({ status: 204 })
    },
    podJobs: route => json(route, { id: 'job-1', state: 'running' }, 202),
    attach: route => route.fulfill({
      status: 200,
      contentType: 'text/event-stream',
      body: `event: step\ndata: ${JSON.stringify(STEP)}\n\n`
        + `event: answer\ndata: ${JSON.stringify({ text: 'The pod finished the task.' })}\n\n`,
    }),
  })
  await page.goto('/agent')
  await page.getByRole('group', { name: 'Mode' }).getByRole('button', { name: 'Agent', exact: true }).click()
  await ask(page, 'summarize every table in the catalog')

  await expect(page.getByTestId('agent-budget')).toContainText('Model 16/16')
  const button = page.getByRole('button', { name: 'Continue in my workspace' })
  await expect(button).toBeVisible()
  await button.click()

  await expect.poll(() => podJobSent.length).toBe(1)
  expect(startedPods).toEqual([{ modelEndpoint: 'auto' }])
  expect(podJobSent).toEqual([{ question: 'summarize every table in the catalog' }])
  const answers = page.getByTestId('agent-answer')
  await expect(answers).toHaveCount(2)
  await expect(answers.last()).toContainText('The pod finished the task.')
  await expect(answers.last().getByTestId('agent-worked-toggle')).toHaveText('Worked · 1 step')
})

test('continue in my workspace waits for the started pod to be Running', async ({ page }) => {
  const podJobSent: Array<Record<string, unknown>> = []
  const startedPods: Array<Record<string, unknown>> = []
  let started = false
  let pollGets = 0
  let pollGetsWhenJobPosted = 0
  const STEP = {
    tool: 'sql_read',
    arguments: { sql: 'SELECT count(*) FROM silver.shop' },
    summary: 'sql_read: 1 row',
    rows: null,
  }
  const EXHAUSTED = {
    ...ANSWER,
    text: 'I stopped after 24 tool calls, so this answer may be incomplete.',
    budget: {
      limits: { maxModelCalls: 16, maxToolCalls: 24, maxProposals: 3, maxMinutes: 10 },
      used: { modelCalls: 16, toolCalls: 24, proposals: 0, elapsedSeconds: 120 },
    },
  }
  const POD = {
    name: 'alice-pod', podName: 'agent-alice-pod',
    idleStopMinutes: 60, modelEndpoint: 'lab',
  }
  await stub(page, {
    me: { ...ME, agent_pods: true },
    answers: [EXHAUSTED],
    podJobSent,
    pod: (route, method) => {
      if (method === 'GET') {
        if (!started) return json(route, [])
        pollGets += 1
        return json(route, [{ ...POD, phase: pollGets >= 2 ? 'Running' : 'Pending' }])
      }
      if (method === 'POST') {
        startedPods.push(route.request().postDataJSON() as Record<string, unknown>)
        started = true
        return json(route, { ...POD, phase: 'Pending' })
      }
      return route.fulfill({ status: 204 })
    },
    podJobs: route => {
      pollGetsWhenJobPosted = pollGets
      return json(route, { id: 'job-1', state: 'running' }, 202)
    },
    attach: route => route.fulfill({
      status: 200,
      contentType: 'text/event-stream',
      body: `event: step\ndata: ${JSON.stringify(STEP)}\n\n`
        + `event: answer\ndata: ${JSON.stringify({ text: 'The pod finished the task.' })}\n\n`,
    }),
  })
  await page.goto('/agent')
  await page.getByRole('group', { name: 'Mode' }).getByRole('button', { name: 'Agent', exact: true }).click()
  await ask(page, 'summarize every table in the catalog')

  await expect(page.getByTestId('agent-budget')).toContainText('Model 16/16')
  const button = page.getByRole('button', { name: 'Continue in my workspace' })
  await expect(button).toBeVisible()
  await button.click()

  // The started pod is Pending at first: the button is disabled and says what it waits for.
  await expect.poll(() => pollGets).toBe(1)
  const continuing = page.getByRole('button', { name: 'Continuing…' })
  await expect(continuing).toBeDisabled()
  expect(podJobSent).toEqual([])

  await expect.poll(() => podJobSent.length).toBe(1)
  expect(startedPods).toEqual([{ modelEndpoint: 'auto' }])
  expect(pollGetsWhenJobPosted).toBeGreaterThanOrEqual(2)
  expect(podJobSent).toEqual([{ question: 'summarize every table in the catalog' }])
  const answers = page.getByTestId('agent-answer')
  await expect(answers).toHaveCount(2)
  await expect(answers.last()).toContainText('The pod finished the task.')
  await expect(answers.last().getByTestId('agent-worked-toggle')).toHaveText('Worked · 1 step')
})

test('Continue in my workspace is hidden when managed pods are off', async ({ page }) => {
  const EXHAUSTED = {
    ...ANSWER,
    budget: {
      limits: { maxModelCalls: 1, maxToolCalls: 24, maxProposals: 3, maxMinutes: 10 },
      used: { modelCalls: 1, toolCalls: 2, proposals: 0, elapsedSeconds: 30 },
    },
  }
  await stub(page, {
    me: { ...ME, agent_pods: false },
    answers: [EXHAUSTED],
  })
  await page.goto('/agent')
  await page.getByRole('group', { name: 'Mode' }).getByRole('button', { name: 'Agent', exact: true }).click()
  await ask(page, 'summarize every table in the catalog')
  await expect(page.getByTestId('agent-answer')).toContainText('silver.shop')
  await expect(page.getByRole('button', { name: 'Continue in my workspace' })).toHaveCount(0)
})

test('opening a conversation with a running run attaches and shows its step and answer', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  let attached = false
  const STEP = {
    tool: 'sql_read',
    arguments: { sql: 'SELECT count(*) FROM lakehouse.staging.orders' },
    summary: 'sql_read: 1 row',
    rows: null,
  }
  const ATTACHED = { ...ANSWER, sql: null, steps: [STEP], conversationId: 2 }
  await stub(page, {
    sent,
    runs: (route) => json(route, {
      runs: attached ? [] : [{
        id: 'run-1', conversation: 2, question: 'Which customer bought the most?',
        state: 'running', startedAt: '2026-12-17T10:00:00Z', endedAt: null, stepCount: 1,
      }],
    }),
    attach: (route) => {
      attached = true
      return route.fulfill({
        status: 200,
        contentType: 'text/event-stream',
        body: `event: step\ndata: ${JSON.stringify(STEP)}\n\n`
          + `event: answer\ndata: ${JSON.stringify(ATTACHED)}\n\n`,
      })
    },
  })
  await page.goto('/agent')
  await page.getByTestId('agent-history').locator('[data-testid=history-open]').first().click()

  // The running turn is attached without asking again: its step and answer arrive.
  await expect(page.getByTestId('agent-turn')).toHaveCount(2)
  await expect(page.getByText('Which customer bought the most?')).toBeVisible()
  await expect(page.getByTestId('agent-answer').last()).toContainText('silver.shop')
  await expect(page.getByTestId('agent-worked-toggle')).toHaveText('Worked · 1 step')
  expect(sent).toHaveLength(0)
})

test('a running run shows the shell indicator and the History row while the conversation attaches', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  let attached = false
  const STEP = {
    tool: 'sql_read',
    arguments: { sql: 'SELECT count(*) FROM lakehouse.staging.orders' },
    summary: 'sql_read: 1 row',
    rows: null,
  }
  const ATTACHED = { ...ANSWER, sql: null, steps: [STEP], conversationId: 2 }
  await stub(page, {
    sent,
    runs: (route) => json(route, {
      runs: [{
        id: 'run-1', conversation: 2, question: 'Which customer bought the most?',
        state: 'running', startedAt: '2026-12-17T10:00:00Z', endedAt: null, stepCount: 2,
      }],
    }),
    attach: (route) => {
      attached = true
      return route.fulfill({
        status: 200,
        contentType: 'text/event-stream',
        body: `event: step\ndata: ${JSON.stringify(STEP)}\n\n`
          + `event: answer\ndata: ${JSON.stringify(ATTACHED)}\n\n`,
      })
    },
  })
  await page.goto('/agent')

  const indicator = page.getByTestId('agent-working-indicator')
  await expect(indicator).toBeVisible()
  await expect(indicator).toHaveAttribute('href', '/agent')
  const row = page.getByTestId('agent-history').locator('[data-testid=history-row]').first()
  await expect(row.getByTestId('history-running')).toHaveText('Running · 2 steps')

  await row.locator('[data-testid=history-open]').click()
  // The queued run attaches: its step and answer arrive in the open conversation.
  await expect(page.getByTestId('agent-turn')).toHaveCount(2)
  await expect(page.getByText('Which customer bought the most?')).toBeVisible()
  await expect(page.getByTestId('agent-answer').last()).toContainText('silver.shop')
  await expect(page.getByTestId('agent-worked-toggle')).toHaveText('Worked · 1 step')
  expect(attached).toBe(true)
  expect(sent).toHaveLength(0)
  await expect(page.getByTestId('agent-history').getByTestId('history-running').first()).toBeVisible()
})

test('the empty Agent page says changes run only when approved', async ({ page }) => {
  await stub(page)
  await page.goto('/agent')
  await expect(page.locator('body')).toContainText('Each one runs as you, only after you approve it')
  await expect(page.locator('body')).not.toContainText('never runs a change')
})
