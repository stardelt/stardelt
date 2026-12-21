import { test, expect, type Locator, type Page, type Route } from '@playwright/test'
import { docShot } from './doc-shot'
import { NO_VALUES_NOTE } from '../src/components/AgentComposer'

// Ask — the panel (stardelt-nova#1012, design nova#891 slice b): a question in, the
// checked SQL card out, with its sources and a vote. Every `/api/**` call is stubbed, so
// the spec shows exactly what the panel draws for one answer — the panel is the evidence
// until a lab endpoint is Ready.

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

/** The same answer as the panel reads it (stardelt/stardelt#2418): one `answer` event. */
const sse = (route: Route, body: unknown) =>
  route.fulfill({
    status: 200,
    contentType: 'text/event-stream',
    body: `event: answer\ndata: ${JSON.stringify(body)}\n\n`,
  })

const ME = {
  user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse',
  is_admin: false, groups: ['analytics'], agent_writes: true,
}

/** A ready endpoint: purpose ask, reachable, answers in JSON. */
const ENDPOINT = {
  name: 'lab', model: 'llama-3.3-70b', location: 'on-premise', purposes: ['ask'],
  sendRows: false, agentWrites: true, reachable: true, toolCalling: false, jsonOutput: true,
  contextTokens: 32768, checkedAt: '2026-11-15T09:00:00Z', message: null,
}

const READ_TABLES = {
  tables: [
    { namespace: 'gold.shop', name: 'customer_ltv', queries: 12, lastRead: '2026-11-14T09:00:00Z' },
    { namespace: 'lakehouse.staging', name: 'orders', queries: 9, lastRead: '2026-11-14T08:00:00Z' },
    { namespace: 'lakehouse.staging', name: 'trips_clean', queries: 5, lastRead: '2026-11-13T08:00:00Z' },
  ],
}

const EMPTY =
  'Ask the agent about the tables you can see. stardelt writes SQL, checks it as you, and never runs it without you.'

const SQL = "SELECT count(*) AS rows\nFROM gold.shop.customer_ltv\nWHERE read_at >= current_date - INTERVAL '1' DAY"

const PASSED = {
  endpoint: 'lab', model: 'llama-3.3-70b', callId: 42, sql: SQL,
  sentence: 'How many customer rows the shop read yesterday.',
  tables: [{ catalog: 'gold', namespace: 'shop', table: 'customer_ltv' }],
  explain: 'passed', error: null,
}

const FAILED = {
  ...PASSED,
  explain: 'failed',
  error: 'Table gold.shop.customer_ltv does not exist',
}

/**
 * An agent answer (stardelt/stardelt#2365): the model used the read-only tools, answered in
 * words, and the answer carries the steps it took and the last statement it ran.
 */
const AGENT_SQL = 'SELECT count(*) AS n\nFROM bronze.public_db.rnacentral_sequences'
const AGENT = {
  endpoint: 'lab', model: 'llama-3.3-70b', tried: ['lab'], callId: 44, sql: AGENT_SQL,
  sentence: 'That table holds RNA sequences.',
  tables: [], explain: 'not_run', error: null, mode: 'agent',
  text: 'That table holds RNA sequences.\nIt held 12 rows when I looked.',
  steps: [
    {
      tool: 'table_documentation',
      arguments: { namespace: 'bronze.public_db', table: 'rnacentral_sequences' },
      summary: 'table_documentation: bronze.public_db.rnacentral_sequences',
      rows: null,
    },
    {
      tool: 'sql_read',
      arguments: { sql: AGENT_SQL },
      summary: 'sql_read: 2 rows',
      rows: [['id', 'name'], [1, 'URS00001'], [2, 'URS00002']],
    },
  ],
}

const HISTORY_SQL = "SELECT count(*) AS orders\nFROM lakehouse.staging.orders\nWHERE ordered_at >= current_date - INTERVAL '7' DAY"

/**
 * Two stored conversations, as `GET /api/ask/conversations` answers them (stardelt/stardelt#2466):
 * pinned first, then by their last turn, newest first.
 */
const CONVERSATIONS = [
  {
    id: 2, title: 'How many orders came in this week?', turns: 2,
    updatedAt: '2026-11-15T10:00:00Z', pinned: false,
  },
  {
    id: 1, title: 'What did the shop read yesterday?', turns: 1,
    updatedAt: '2026-11-14T10:00:00Z', pinned: false,
  },
]

/** One stored conversation with every turn, as `GET /api/ask/conversations/2` answers it. */
const CONVERSATION = {
  id: 2, pinned: false,
  turns: [
    {
      question: 'How many orders came in this week?',
      answer: {
        endpoint: 'lab', model: 'llama-3.3-70b', callId: 43, sql: HISTORY_SQL,
        sentence: 'Orders placed in the last seven days.',
        explain: 'passed', error: null, mode: 'sql', text: null, steps: [], draftSql: null,
      },
    },
    {
      question: 'Which customer bought the most?',
      answer: {
        endpoint: 'lab', model: 'llama-3.3-70b', callId: 44, sql: null,
        sentence: '', explain: 'not_run', error: null, mode: 'agent',
        text: '**Marta Ruiz** bought the most: 12 orders.',
        steps: [
          { tool: 'sql_read', arguments: { sql: 'SELECT 1' }, summary: 'sql_read: 2 rows', rows: null },
        ],
        draftSql: null,
      },
    },
  ],
}

type Options = {
  /** What `/api/model-endpoints` answers; one ready row by default. */
  endpoints?: unknown[]
  /** What `/api/agent-evals` answers; an empty day by default. */
  agentEvals?: unknown
  /** What `/api/ask/stream` answers; the passed answer by default. */
  ask?: unknown
  /** The status the stream's route answers with; `200` unless a refusal is under test. */
  askStatus?: number
  /** Every body the panel sent, in order, so a test can read the thread it carried. */
  sent?: Array<Record<string, unknown>>
  /** What `/api/ask/feedback` answers; a 204 by default. */
  feedback?: (route: Route) => void
  /** What `/api/ask/conversations` answers; two stored conversations, newest first, by default. */
  conversations?: (route: Route) => void
  /** What `GET /api/ask/conversations/{id}` answers; two turns, by default. */
  opened?: (route: Route) => void
  /** What `GET /api/ask/runs` answers; no running runs, by default. */
  runs?: (route: Route) => void
  /** What `GET /api/ask/runs/{id}/events` streams; a 404 by default. */
  attach?: (route: Route) => void
  /** What `PUT /api/ask/conversations/{id}/pin` answers; the conversation, pinned, by default. */
  pin?: (route: Route) => void
  /** What `DELETE /api/ask/conversations/{id}` answers; a 204 by default. */
  remove?: (route: Route) => void
  /** What `POST …/verified-queries` answers; a stored row by default. */
  verified?: (route: Route) => void
  /** What `POST /api/ask/actions/{id}/approve` and `/reject` answer; `approved` by default. */
  action?: (route: Route) => void
  /** What `POST /api/query` answers — a statement run in place from an answer (#2469). */
  query?: (route: Route) => void
  /** Whether the shell is expected to show the Agent button (it is, unless no endpoint is ready). */
  ready?: boolean
  /** What `/api/me` answers; a member who may use Agent mode by default. */
  me?: unknown
}

const METRICS = {
  catalogs: [],
  totals: { catalogs: 0, schemas: 0, tables: 0, records: 0, sizeBytes: 0 },
  generatedAt: 0,
}

/** Every `/api/**` call the shell and the panel make. */
async function stub(page: Page, options: Options = {}) {
  await page.route('**/api/**', (route) => {
    const { pathname } = new URL(route.request().url())
    if (pathname === '/api/me') return json(route, options.me ?? ME)
    if (pathname === '/api/settings') return json(route, {})
    if (pathname === '/api/apps/links') return json(route, [])
    if (pathname === '/api/catalog/metrics') return json(route, METRICS)
    if (pathname === '/api/model-endpoints') return json(route, options.endpoints ?? [ENDPOINT])
    if (pathname === '/api/agent-evals') {
      return json(route, options.agentEvals ?? { day: null, results: [], regressions: [] })
    }
    if (pathname === '/api/lineage/read-tables') return json(route, READ_TABLES)
    if (pathname === '/api/ask' || pathname === '/api/ask/stream') {
      const sent = route.request().postDataJSON() as Record<string, unknown>
      options.sent?.push(sent)
      const status = options.askStatus ?? 200
      if (status !== 200) return json(route, options.ask ?? PASSED, status)
      // The panel reads the streaming route (#2418); the JSON route stays for the CLI.
      if (pathname === '/api/ask') return json(route, options.ask ?? PASSED)
      return sse(route, options.ask ?? PASSED)
    }
    if (pathname === '/api/ask/runs') {
      return options.runs ? options.runs(route) : json(route, { runs: [] })
    }
    if (/^\/api\/ask\/runs\/[^/]+\/events$/.test(pathname)) {
      return options.attach
        ? options.attach(route)
        : json(route, { error: 'no such Agent run' }, 404)
    }
    if (pathname === '/api/ask/conversations') {
      return options.conversations ? options.conversations(route) : json(route, CONVERSATIONS)
    }
    if (/^\/api\/ask\/conversations\/\d+\/pin$/.test(pathname)) {
      return options.pin ? options.pin(route) : json(route, { ...CONVERSATION, pinned: true })
    }
    if (/^\/api\/ask\/conversations\/\d+$/.test(pathname)) {
      if (route.request().method() === 'GET') {
        return options.opened ? options.opened(route) : json(route, CONVERSATION)
      }
      return options.remove ? options.remove(route) : route.fulfill({ status: 204 })
    }
    if (pathname === '/api/query') {
      if (options.query) return options.query(route)
      return json(route, { columns: [], rows: [], row_count: 0, truncated: false })
    }
    if (pathname === '/api/ask/feedback') {
      if (options.feedback) return options.feedback(route)
      return route.fulfill({ status: 204 })
    }
    if (/^\/api\/ask\/actions\/[^/]+\/(approve|reject)$/.test(pathname)) {
      if (options.action) return options.action(route)
      const status = pathname.endsWith('/approve') ? 'approved' : 'rejected'
      return json(route, { status, result: status === 'approved' ? { row_count: 1, rows: [[1]] } : null })
    }
    if (pathname.endsWith('/verified-queries') && route.request().method() === 'POST') {
      if (options.verified) return options.verified(route)
      return json(route, { id: 7 }, 201)
    }
    return json(route, [])
  })
  await page.goto('/')
  if (options.ready !== false) {
    await expect(page.getByRole('button', { name: 'Agent: ask about your data' })).toBeVisible()
  }
}

/** One theme, one width: the panel drawn the way the screenshots show it. */
async function view(page: Page, theme: 'dark' | 'light', width: number, height: number) {
  await page.setViewportSize({ width, height })
  await page.emulateMedia({ colorScheme: theme })
  await page.evaluate((value) => localStorage.setItem('stardelt-nova:theme', value), theme)
  await page.reload()
  // The endpoint list arrives after the first paint; the shortcut's keydown listener is an
  // effect that can trail the button by a frame (the 12:08Z main run lost that race). Open the
  // panel the way a person does — the shortcut has its own test, `⌘J opens the panel …`.
  await page.getByRole('button', { name: 'Agent: ask about your data' }).click()
  await expect(page.locator('#ask-panel')).toBeVisible()
}

async function ask(page: Page, question: string) {
  await page.getByRole('textbox', { name: 'Ask the agent a question' }).fill(question)
  await page.keyboard.press('Enter')
}

test('no ready endpoint, no Agent button', async ({ page }) => {
  await stub(page, { endpoints: [], ready: false })
  await expect(page.getByRole('button', { name: 'Agent: ask about your data' })).toHaveCount(0)
  await expect(page.locator('#ask-panel')).toHaveCount(0)
})

test('⌘J opens the panel on the promise and three examples, Escape closes it', async ({ page }) => {
  await stub(page)
  const panel = page.locator('#ask-panel')
  await expect(panel).toHaveCount(0)
  await page.keyboard.press('Control+J')
  await expect(panel).toBeVisible()
  await expect(panel.getByText(EMPTY)).toBeVisible()
  await expect(panel.getByRole('button', { name: /^How many rows did / })).toHaveCount(3)
  await expect(
    panel.getByRole('button', { name: 'How many rows did gold.shop.customer_ltv get yesterday?' }),
  ).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(panel).toHaveCount(0)
})

test('the Agent panel close control shows its tooltip on keyboard focus', async ({ page }) => {
  await stub(page)
  await page.getByRole('button', { name: 'Agent: ask about your data' }).click()
  const tooltip = page.locator('[data-slot=tooltip-content]')
  await expect(tooltip).toHaveCount(0)
  // Keyboard navigation, not `locator.focus()`: Base UI opens on focus only while the trigger
  // matches `:focus-visible` (useFocus), and a programmatic focus does not. History sits
  // two controls before Close Agent in the panel header (the usage menu is between them), so
  // two Tabs land on the trigger.
  await page.getByRole('button', { name: 'History' }).focus()
  await page.keyboard.press('Tab')
  await page.keyboard.press('Tab')
  await expect(page.getByRole('button', { name: 'Close Agent' })).toBeFocused()
  await expect(tooltip).toHaveText('Close Agent')
  await page.keyboard.press('Tab')
  await expect(tooltip).toHaveCount(0)
})

test('the panel header is five icon buttons with names, and no Wider button', async ({ page }) => {
  await stub(page)
  await view(page, 'dark', 1440, 900)
  const header = page.getByTestId('ask-header')
  await expect(header.getByRole('button', { name: 'Wider' })).toHaveCount(0)
  await expect(header.getByRole('button', { name: 'New question' })).toHaveCount(0)
  for (const name of ['Open full screen', 'History', 'Your usage', 'Close Agent']) {
    const button = header.getByRole('button', { name })
    await expect(button).toBeVisible()
    // An icon, not a word: the name is the aria-label and the tooltip.
    await expect(button).toHaveText('')
  }
  await ask(page, 'How many orders came in this week?')
  await expect(header.getByRole('button', { name: 'New question' })).toBeVisible()
  await expect(page.locator('#ask-panel form').getByRole('button', { name: 'New question' })).toHaveCount(0)
})

test('the model picker opens and chooses with the keyboard alone', async ({ page }) => {
  const cloud = { ...ENDPOINT, name: 'cloud', model: 'frontier-1', location: 'cloud' }
  await stub(page, { endpoints: [ENDPOINT, cloud] })
  await page.goto('/')
  await expect(page).toHaveTitle('Overview · stardelt Nova')
  // The shortcut's keydown listener is an effect that can trail the button by a frame
  // (visual.spec.ts's `ask-panel` screen); wait for the endpoint list to arrive first.
  await expect(page.getByRole('button', { name: 'Agent: ask about your data' })).toBeVisible()
  await page.keyboard.press('Control+J')

  const panel = page.locator('#ask-panel')
  const trigger = panel.getByRole('combobox', { name: 'Model' })
  await expect(trigger).toBeVisible()
  // The 11px row's trigger is 20px, not the generated default's 36px (#2866).
  await expect(trigger).toHaveCSS('height', '20px')
  await trigger.focus()
  await page.keyboard.press('Enter')
  // Auto → cloud → lab; `ENDPOINT` is the on-premise one, and the endpoints are name-sorted.
  await page.keyboard.press('ArrowDown')
  await page.keyboard.press('ArrowDown')
  await page.keyboard.press('Enter')

  await expect(trigger).toHaveText(/llama-3.3-70b · on-premise/)
  await expect(panel.getByText('on-premise · prompts stay here')).toBeVisible()
  expect(await page.evaluate(() => localStorage.getItem('stardelt.ask.endpoint'))).toBe('lab')
})

test('the model picker marks an endpoint under 4 of 6 as not recommended for Agent mode', async ({ page }) => {
  await stub(page, {
    endpoints: [ENDPOINT, { ...ENDPOINT, name: 'weak', model: 'small-1' }],
    agentEvals: {
      day: '2026-12-16',
      results: [
        { endpoint: 'lab', model: 'llama-3.3-70b', passed: 5, total: 6, tasks: [] },
        { endpoint: 'weak', model: 'small-1', passed: 3, total: 6, tasks: [] },
      ],
      regressions: [],
    },
  })
  await page.goto('/')
  await expect(page.getByRole('button', { name: 'Agent: ask about your data' })).toBeVisible()
  await page.keyboard.press('Control+J')
  const panel = page.locator('#ask-panel')
  const trigger = panel.getByRole('combobox', { name: 'Model' })
  await expect(trigger).toBeVisible()
  await trigger.focus()
  await page.keyboard.press('Enter')
  const weak = page.getByRole('option', { name: /small-1/ })
  await expect(weak).toContainText('not recommended for Agent mode')
  await expect(page.getByRole('option', { name: /llama-3\.3-70b/ })).not.toContainText('not recommended for Agent mode')
})

test('an answer renders its statement, its check line and its sources', async ({ page }) => {
  await stub(page)
  await view(page, 'dark', 1440, 900)
  await ask(page, 'How many customer rows did the shop read yesterday?')

  await expect(page.getByTestId('ask-sql')).toHaveText(SQL)
  await expect(page.getByText('✓ Checked: EXPLAIN passed as you')).toBeVisible()
  await expect(page.locator('#ask-panel').getByRole('link', { name: 'gold.shop.customer_ltv' }))
    .toHaveAttribute('href', /\/catalog\?catalog=gold&ns=shop&tbl=customer_ltv$/)
  await expect(page.getByText('How many customer rows the shop read yesterday.')).toBeVisible()
  await docShot(page, '1012/ask-panel-1440-dark.png')

  await view(page, 'light', 1440, 900)
  await ask(page, 'How many customer rows did the shop read yesterday?')
  await expect(page.getByTestId('ask-sql')).toHaveText(SQL)
  await docShot(page, '1012/ask-panel-1440-light.png')

  await view(page, 'dark', 390, 844)
  await ask(page, 'How many customer rows did the shop read yesterday?')
  await expect(page.getByTestId('ask-sql')).toHaveText(SQL)
  await docShot(page, '1012/ask-panel-390-dark.png')

  // The statement is the person's to run, in the editor, with the editor's own Run.
  await page.getByTestId('ask-sql-toggle').click()
  await page.getByRole('button', { name: 'Open in SQL editor' }).click()
  await expect(page).toHaveURL(/\/query\?/)
  expect(new URL(page.url()).searchParams.get('sql')).toBe(SQL)
})

test('an agent answer shows its words, its steps and its statement', async ({ page }) => {
  await stub(page, { ask: AGENT })
  await view(page, 'dark', 1440, 900)
  await ask(page, 'What is in bronze.public_db.rnacentral_sequences?')
  const panel = page.locator('#ask-panel')

  await expect(panel.getByText('It held 12 rows when I looked.')).toBeVisible()
  await expect(panel.getByText('SQL only: this model cannot use tools.')).toHaveCount(0)
  // The steps are one muted count; opening it shows the tool, its line without the tool
  // name repeated, and its rows as a closed table of their own (#2467, D1 and D2).
  const worked = panel.getByTestId('agent-worked')
  const workedToggle = panel.getByTestId('agent-worked-toggle')
  await expect(workedToggle).toHaveText('Worked · 2 steps')
  await expect(panel.getByText('2 rows', { exact: true })).toBeHidden()
  await workedToggle.click()
  await expect(panel.getByTestId('agent-worked').getByText('bronze.public_db.rnacentral_sequences')).toBeVisible()
  await expect(panel.getByText('2 rows', { exact: true })).toBeVisible()
  const stepRows = panel.getByTestId('agent-step-rows')
  await expect(stepRows.locator('table')).toBeHidden()
  await stepRows.locator('summary').click()
  await expect(stepRows.locator('table')).toBeVisible()
  await expect(stepRows.getByText('URS00002')).toBeVisible()

  // The last statement the agent ran still opens in the editor.
  await expect(page.getByTestId('ask-sql')).toHaveText(AGENT_SQL)
  await panel.getByTestId('ask-sql-toggle').click()
  await panel.getByRole('button', { name: 'Open in SQL editor' }).click()
  await expect(page).toHaveURL(/\/query\?/)
  expect(new URL(page.url()).searchParams.get('sql')).toBe(AGENT_SQL)
})

test('the result table shows the last sql_read rows under Result', async ({ page }) => {
  const EARLIER = {
    tool: 'sql_read',
    arguments: { sql: 'SELECT 1' },
    summary: 'sql_read: 1 row',
    rows: [['old-value']],
  }
  await stub(page, { ask: { ...AGENT, steps: [EARLIER, AGENT.steps[1]] } })
  await view(page, 'dark', 1440, 900)
  await ask(page, 'What is in bronze.public_db.rnacentral_sequences?')
  const panel = page.locator('#ask-panel')

  const result = panel.getByTestId('agent-result')
  await expect(result).toBeVisible()
  // The last `sql_read` step's rows, not the earlier one's.
  await expect(result).toContainText('URS00002')
  await expect(result).not.toContainText('old-value')
  await expect(result.getByTestId('agent-result-table').locator('tr')).toHaveCount(3)
  await expect(result).toContainText('3 rows')

  // The screenshots of #2467: the panel's answer with its Result, at 1440 and 390 px.
  await docShot(page, '2467/ask-panel-1440.png')
  await page.setViewportSize({ width: 390, height: 844 })
  await expect(result).toBeVisible()
  await docShot(page, '2467/ask-panel-390.png')
})

test('Sources is hidden without tables', async ({ page }) => {
  await stub(page, { ask: AGENT })
  await page.keyboard.press('Control+J')
  await ask(page, 'What is in bronze.public_db.rnacentral_sequences?')
  const panel = page.locator('#ask-panel')
  await expect(panel.getByTestId('agent-answer')).toBeVisible()
  await expect(panel.getByText('Sources', { exact: true })).toHaveCount(0)
})

test('a drafted insert shows Not run and opens in the SQL editor', async ({ page }) => {
  const DRAFT = "INSERT INTO bronze.shop.customers VALUES (1,'a','DE','retail',DATE '2026-01-01')"
  await stub(page, {
    ask: {
      ...AGENT,
      sql: null,
      draftSql: DRAFT,
      text: 'I cannot change data, but here is the statement. It was not run; review it and run it in the SQL editor.',
    },
  })
  await view(page, 'dark', 1440, 900)
  await ask(page, 'Add 100 new customers to bronze.shop.customers')

  const panel = page.locator('#ask-panel')
  await expect(panel.getByText('Not run — review it, then run it yourself')).toBeVisible()
  await expect(panel.getByTestId('ask-draft-sql')).toHaveText(DRAFT)
  await panel.getByTestId('ask-draft-open').click()
  await expect(page).toHaveURL(/\/query\?/)
  expect(new URL(page.url()).searchParams.get('sql')).toBe(DRAFT)
})

test('the composer starts in Ask and sends mode ask', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { ask: { ...AGENT, mode: 'ask' }, sent })
  await view(page, 'dark', 1440, 900)

  // Ask is the default (#2875): it reads only, and it changes nothing.
  const panel = page.locator('#ask-panel')
  const modes = panel.getByRole('group', { name: 'Mode' })
  await expect(modes.getByRole('button', { name: 'Ask', exact: true })).toHaveAttribute('aria-pressed', 'true')
  await expect(modes.getByRole('button', { name: 'Agent', exact: true })).toHaveAttribute('aria-pressed', 'false')
  await expect(panel.getByRole('textbox', { name: 'Ask the agent a question' }))
    .toHaveAttribute('placeholder', 'Ask about your data…')

  await ask(page, 'What is in bronze.public_db.rnacentral_sequences?')
  await expect.poll(() => sent.length).toBe(1)
  expect(sent[0].mode).toBe('ask')
  await expect(panel.getByTestId('agent-answer').getByTestId('agent-mode-badge')).toHaveText('Ask')
})

test('Agent is sent after switching, and New question resets it', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { ask: AGENT, sent })
  await view(page, 'dark', 1440, 900)

  const panel = page.locator('#ask-panel')
  const modes = panel.getByRole('group', { name: 'Mode' })
  const field = panel.getByRole('textbox', { name: 'Ask the agent a question' })
  // Alt+M switches without leaving the question (#2875).
  await field.focus()
  await page.keyboard.press('Alt+m')
  await expect(modes.getByRole('button', { name: 'Agent', exact: true })).toHaveAttribute('aria-pressed', 'true')
  await expect(field).toHaveAttribute('placeholder', 'Tell the agent what to do…')

  await ask(page, 'What is in bronze.public_db.rnacentral_sequences?')
  await expect.poll(() => sent.length).toBe(1)
  expect(sent[0].mode).toBe('agent')
  await expect(panel.getByTestId('agent-answer').getByTestId('agent-mode-badge')).toHaveText('Agent')

  // A new question starts in Ask, whatever the last one ran in.
  await panel.getByRole('button', { name: 'New question' }).click()
  await expect(modes.getByRole('button', { name: 'Ask', exact: true })).toHaveAttribute('aria-pressed', 'true')
  await ask(page, 'How many rows did gold.shop.customer_ltv get yesterday?')
  await expect.poll(() => sent.length).toBe(2)
  expect(sent[1].mode).toBe('ask')
})

test('Agent is disabled outside the agent groups, and the switch says why', async ({ page }) => {
  // The group rule (#2879): `/api/me` says this person is in none of the named groups.
  await stub(page, { me: { ...ME, agent_writes: false } })
  await view(page, 'dark', 1440, 900)

  const panel = page.locator('#ask-panel')
  const agent = panel.getByRole('group', { name: 'Mode' }).getByRole('button', { name: 'Agent', exact: true })
  await expect(agent).toBeDisabled()
  await agent.hover()
  await expect(page.locator('[data-slot=tooltip-content]'))
    .toHaveText('agent mode is limited to the groups an administrator named (agentWriteGroups)')

  // Neither a click nor Alt+M chooses it: the question stays in Ask.
  await agent.click({ force: true })
  await expect(agent).toHaveAttribute('aria-pressed', 'false')
  const field = panel.getByRole('textbox', { name: 'Ask the agent a question' })
  await field.focus()
  await page.keyboard.press('Alt+m')
  await expect(agent).toHaveAttribute('aria-pressed', 'false')
  await expect(field).toHaveAttribute('placeholder', 'Ask about your data…')
})

test('Agent is disabled when no endpoint may act, and the switch says why', async ({ page }) => {
  // The endpoint rule (#2879): Auto has no ready endpoint left once the ones without
  // `agentWrites` are skipped, so the switch refuses before the ask does.
  await stub(page, { endpoints: [{ ...ENDPOINT, agentWrites: false }] })
  await view(page, 'dark', 1440, 900)

  const panel = page.locator('#ask-panel')
  const agent = panel
    .getByRole('group', { name: 'Mode' }).getByRole('button', { name: 'Agent', exact: true })
  await expect(agent).toBeDisabled()
  await agent.hover()
  await expect(page.locator('[data-slot=tooltip-content]'))
    .toHaveText('this model may not act; an administrator allows it with spec.agentWrites, or use Ask')

  // Neither a click nor Alt+M chooses it: the question stays in Ask.
  await agent.click({ force: true })
  await expect(agent).toHaveAttribute('aria-pressed', 'false')
  const field = panel.getByRole('textbox', { name: 'Ask the agent a question' })
  await field.focus()
  await page.keyboard.press('Alt+m')
  await expect(agent).toHaveAttribute('aria-pressed', 'false')
})

test('the panel says the model does not see values', async ({ page }) => {
  // The fixture endpoint keeps `sendRows: false`: the note belongs before the question (#3112).
  await stub(page)
  await view(page, 'dark', 1440, 900)
  await expect(page.locator('#ask-panel').getByTestId('agent-values-note')).toHaveText(NO_VALUES_NOTE)
})

test('the panel hides the note when the model sees rows', async ({ page }) => {
  await stub(page, { endpoints: [{ ...ENDPOINT, sendRows: true }] })
  await view(page, 'dark', 1440, 900)
  await expect(page.locator('#ask-panel').getByTestId('agent-values-note')).toHaveCount(0)
})

/** One proposed data change, as `POST /api/ask` answers it (stardelt/stardelt#2417). */
const PROPOSED_SQL = "INSERT INTO bronze.shop.customers (id, name) VALUES (1001, 'Ada'), (1002, 'Bo')"
const pendingAction = {
  id: '5c1f1a2e-0000-4000-8000-000000000001',
  statement: PROPOSED_SQL,
  reason: 'Two new customers, as asked.',
}
/** The answer, with `expiresAt` fifteen minutes from the request — the card says `15 min`. */
const proposal = () => ({
  ...AGENT,
  sql: null,
  steps: [],
  text: 'I prepared the change; nothing ran.',
  pendingAction: { ...pendingAction, expiresAt: new Date(Date.now() + 15 * 60_000).toISOString() },
})

/** A plan with one change step and one destructive step (#3823). */
const destructivePlan = () => ({
  ...AGENT,
  sql: null,
  steps: [],
  text: 'I prepared the plan; nothing ran.',
  pendingAction: {
    ...pendingAction,
    expiresAt: new Date(Date.now() + 15 * 60_000).toISOString(),
    steps: [
      {
        kind: 'sql', sql: PROPOSED_SQL, tool: null, arguments: null,
        class: 'change', target: 'bronze', object: 'bronze.shop.customers',
        argumentsSha256: 'a'.repeat(64),
      },
      {
        kind: 'sql', sql: 'DROP TABLE bronze.shop.customers', tool: null, arguments: null,
        class: 'destructive', target: 'bronze', object: 'bronze.shop.customers',
        argumentsSha256: 'b'.repeat(64),
      },
    ],
  },
})

test('a destructive plan step renders red and needs the object name typed before Approve', async ({ page }) => {
  let asked = ''
  await stub(page, {
    ask: destructivePlan(),
    action: (route) => {
      asked = new URL(route.request().url()).pathname
      return json(route, {
        status: 'approved',
        result: { steps: [{ status: 'ran', detail: { row_count: 1 } }, { status: 'ran', detail: {} }] },
      })
    },
  })
  await view(page, 'dark', 1440, 900)
  await ask(page, 'drop the customers table')
  const panel = page.locator('#ask-panel')
  const steps = panel.getByTestId('ask-proposal-step')
  await expect(steps).toHaveCount(2)
  await expect(steps.nth(0)).toHaveAttribute('data-class', 'change')
  const destructive = steps.nth(1)
  await expect(destructive).toHaveAttribute('data-class', 'destructive')
  await expect(destructive).toHaveClass(/border-bad/)
  await expect(panel.getByTestId('ask-proposal-step-confirm')).toHaveCount(1)
  await expect(destructive.getByTestId('ask-proposal-step-confirm')).toHaveCount(1)
  await expect(steps.nth(0).getByTestId('ask-proposal-step-confirm')).toHaveCount(0)

  const approve = panel.getByTestId('ask-proposal-approve')
  await expect(approve).toBeDisabled()
  const input = destructive.locator('input')
  await input.fill('wrong')
  await expect(approve).toBeDisabled()
  await input.fill('bronze.shop.customers')
  await expect(approve).toBeEnabled()
  await approve.click()
  await expect(panel.getByTestId('ask-proposal-outcome')).toHaveText('Approved')
  expect(asked).toBe(`/api/ask/actions/${pendingAction.id}/approve`)
})

test('a running task shows its budget live, and the line is gone after the answer', async ({ page }) => {
  // A controllable stream so the live block can be read before the answer arrives: budget
  // and step first, then the answer (#3820).
  await page.addInitScript(() => {
    type Control = { push: (chunk: string) => void; end: () => void }
    const w = window as unknown as { __askStream?: Control }
    const encoder = new TextEncoder()
    let controller: ReadableStreamDefaultController<Uint8Array> | null = null
    w.__askStream = {
      push: (chunk) => controller?.enqueue(encoder.encode(chunk)),
      end: () => controller?.close(),
    }
    const original = window.fetch.bind(window)
    window.fetch = (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.pathname : input.url
      if (url.startsWith('/api/ask/stream')) {
        const body = new ReadableStream<Uint8Array>({ start(c) { controller = c } })
        return Promise.resolve(new Response(body, {
          status: 200,
          headers: { 'content-type': 'text/event-stream' },
        }))
      }
      return original(input, init)
    }
  })
  await stub(page)
  await view(page, 'dark', 1440, 900)
  const panel = page.locator('#ask-panel')
  await ask(page, 'How many customer rows did the shop read yesterday?')
  await expect(panel.getByTestId('agent-live')).toBeVisible()

  const push = (text: string) => page.evaluate((chunk) => {
    (window as unknown as { __askStream: { push: (c: string) => void } }).__askStream.push(chunk)
  }, text)
  await push(
    `event: budget\ndata: ${JSON.stringify({
      limits: { maxModelCalls: 16, maxToolCalls: 24, maxProposals: 3, maxMinutes: 10 },
      used: { modelCalls: 1, toolCalls: 1, proposals: 0, elapsedSeconds: 0 },
    })}\n\n`
    + `event: step\ndata: ${JSON.stringify({
      tool: 'sql_read', arguments: { sql: SQL }, summary: 'sql_read: 2 rows', rows: null,
    })}\n\n`,
  )
  await expect(panel.getByTestId('agent-budget')).toHaveText(
    'Model 1/16 · tools 1/24 · plans 0/3 · 10 min left',
  )
  await expect(panel.getByTestId('agent-live')).toContainText('sql_read')

  await push(`event: answer\ndata: ${JSON.stringify(PASSED)}\n\n`)
  await page.evaluate(() => {
    (window as unknown as { __askStream: { end: () => void } }).__askStream.end()
  })
  await expect(panel.getByTestId('agent-answer')).toContainText('How many customer rows the shop read yesterday.')
  await expect(panel.getByTestId('agent-budget')).toHaveCount(0)
  await expect(panel.getByTestId('agent-live')).toHaveCount(0)
})

test('approving a plan attaches to the continuation and shows its read-back in the same turn', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  let approved = false
  let attached = false
  const approvedAction = {
    ...pendingAction,
    expiresAt: new Date(Date.now() + 15 * 60_000).toISOString(),
  }
  const READ_BACK = {
    tool: 'sql_read',
    arguments: { sql: 'SELECT count(*) AS n FROM bronze.shop.customers WHERE id >= 1001' },
    summary: 'sql_read: 1 row',
    rows: [['n'], [2]],
  }
  const outcome = {
    status: 'approved',
    result: { steps: [{ status: 'ran', detail: { row_count: 1 } }] },
  }
  const continued = {
    ...AGENT,
    sql: null,
    steps: [READ_BACK],
    text: 'The two customers are inserted; the read-back counted 2 rows.',
    pendingAction: approvedAction,
    actionOutcome: outcome,
    conversationId: 2,
  }
  await stub(page, {
    sent,
    ask: { ...proposal(), conversationId: 2 },
    action: (route) => {
      approved = true
      return json(route, outcome)
    },
    runs: (route) => json(route, {
      runs: approved && !attached ? [{
        id: 'run-cont', conversation: 2, question: 'insert two new customers into bronze.shop.customers',
        state: 'running', startedAt: '2026-12-21T10:00:00Z', endedAt: null, stepCount: 1,
      }] : [],
    }),
    attach: (route) => {
      attached = true
      return route.fulfill({
        status: 200,
        contentType: 'text/event-stream',
        body: `event: step\ndata: ${JSON.stringify(READ_BACK)}\n\n`
          + `event: answer\ndata: ${JSON.stringify(continued)}\n\n`,
      })
    },
  })
  await view(page, 'dark', 1440, 900)
  await ask(page, 'insert two new customers into bronze.shop.customers')
  const panel = page.locator('#ask-panel')
  await panel.getByTestId('ask-proposal-approve').click()

  await expect(panel.getByText('The two customers are inserted; the read-back counted 2 rows.')).toBeVisible()
  await expect(panel.getByTestId('ask-proposal')).toHaveAttribute('data-state', 'approved')
  await expect(panel.getByTestId('ask-proposal').getByText('Ran as you', { exact: true })).toBeVisible()
  await expect(panel.getByTestId('ask-proposal-outcome')).toHaveText('Approved')
  await expect(panel.getByTestId('agent-worked-toggle')).toHaveText('Worked · 1 step')
  await expect(panel.getByTestId('agent-live')).toHaveCount(0)
  expect(sent).toHaveLength(1)
  await expect(panel.getByText('insert two new customers into bronze.shop.customers')).toHaveCount(1)
})

test('an Ask answer never shows Approve', async ({ page }) => {
  await stub(page, { ask: { ...proposal(), mode: 'ask' } })
  await view(page, 'dark', 1440, 900)
  await ask(page, 'insert two new customers into bronze.shop.customers')

  const panel = page.locator('#ask-panel')
  const answer = panel.getByTestId('agent-answer')
  await expect(answer).toBeVisible()
  await expect(answer.getByTestId('agent-mode-badge')).toHaveText('Ask')
  await expect(panel.getByTestId('ask-proposal')).toHaveCount(0)
  await expect(panel.getByRole('button', { name: 'Approve' })).toHaveCount(0)
})

test('a proposed data change waits for the person, and Approve runs it as them', async ({ page }) => {
  await stub(page, {
    ask: proposal(),
    action: (route) => json(route, { status: 'approved', result: { row_count: 1, rows: [[2]] } }),
  })
  await view(page, 'dark', 1440, 900)
  await ask(page, 'insert two new customers into bronze.shop.customers')

  const panel = page.locator('#ask-panel')
  await expect(panel.getByText('Not run — you decide')).toBeVisible()
  await expect(panel.getByTestId('ask-proposal-sql')).toHaveText(PROPOSED_SQL)
  await expect(panel.getByText('Two new customers, as asked.')).toBeVisible()
  await expect(panel.getByText('expires in 15 min')).toBeVisible()
  // A proposal is not a draft: there is no "Open in SQL editor" card.
  await expect(panel.getByTestId('ask-draft')).toHaveCount(0)

  await panel.getByTestId('ask-proposal-approve').click()
  await expect(panel.getByTestId('ask-proposal-outcome')).toHaveText('Approved · 2 rows')
  await expect(panel.getByTestId('ask-proposal-approve')).toHaveCount(0)
  // The header follows the outcome (#2494, D1): no "Not run — you decide" above "Approved".
  await expect(panel.getByText('Ran as you')).toBeVisible()
  await expect(panel.getByText('Not run — you decide')).toHaveCount(0)
  await expect(panel.getByTestId('ask-proposal')).toHaveAttribute('data-state', 'approved')
})

test('a rejected proposal runs nothing', async ({ page }) => {
  let asked = ''
  await stub(page, {
    ask: proposal(),
    action: (route) => {
      asked = new URL(route.request().url()).pathname
      return json(route, { status: 'rejected', result: null })
    },
  })
  await view(page, 'dark', 1440, 900)
  await ask(page, 'insert two new customers into bronze.shop.customers')

  const panel = page.locator('#ask-panel')
  await panel.getByTestId('ask-proposal-reject').click()
  await expect(panel.getByTestId('ask-proposal-outcome')).toHaveText('Rejected')
  await expect(panel.getByText('Rejected — nothing ran')).toBeVisible()
  expect(asked).toBe(`/api/ask/actions/${pendingAction.id}/reject`)
})

test('an instant second answer opens in view', async ({ page }) => {
  // D5 (#2434) says an answer opens where the person can see it. A mocked stream answers at
  // once, so the panel's own scroll of the new question is still in flight when the answer
  // renders: that scroll is not the person scrolling up (#2494, D2).
  // 600 px high, not 900: at 900 these two answers fit the list whole (scrollHeight 711 =
  // clientHeight 711), so nothing scrolls and the assertion can never fail. At 600 the list
  // scrolls (411 tall, 672 of content) and the second answer's Approve is out of view
  // without D2 — measured, `viewport ratio 0`.
  await stub(page, { ask: proposal() })
  await view(page, 'dark', 1440, 600)
  const panel = page.locator('#ask-panel')

  await ask(page, 'where is my shop data?')
  await expect(panel.getByTestId('ask-proposal')).toHaveCount(1)

  await ask(page, 'add 100 customers')
  await expect(panel.getByTestId('ask-proposal')).toHaveCount(2)
  await expect(panel.getByTestId('ask-proposal-approve').last()).toBeInViewport()
})

test('a proposal the engine refuses shows the engine\'s own sentence', async ({ page }) => {
  await stub(page, {
    ask: proposal(),
    action: (route) => json(route, {
      status: 'failed',
      result: { error: 'Access Denied: Cannot insert into table bronze.shop.customers' },
    }),
  })
  await view(page, 'dark', 1440, 900)
  await ask(page, 'insert two new customers into bronze.shop.customers')

  const panel = page.locator('#ask-panel')
  await panel.getByTestId('ask-proposal-approve').click()
  await expect(panel.getByTestId('ask-proposal-outcome')).toContainText(
    'Access Denied: Cannot insert into table bronze.shop.customers',
  )
})

test('an expired proposal cannot be decided, and the card says why', async ({ page }) => {
  await stub(page, {
    ask: proposal(),
    action: (route) => json(route, { error: 'this proposal has expired; ask again' }, 410),
  })
  await view(page, 'dark', 1440, 900)
  await ask(page, 'insert two new customers into bronze.shop.customers')

  const panel = page.locator('#ask-panel')
  await panel.getByTestId('ask-proposal-approve').click()
  await expect(panel.getByTestId('ask-proposal-error')).toHaveText('this proposal has expired; ask again')
  // A refusal the API would repeat: neither button stays.
  await expect(panel.getByTestId('ask-proposal-approve')).toHaveCount(0)
  await expect(panel.getByTestId('ask-proposal-reject')).toHaveCount(0)
})

test('a SQL-only answer says why it used no tools', async ({ page }) => {
  await stub(page, { ask: { ...PASSED, mode: 'sql' } })
  await page.keyboard.press('Control+J')
  await ask(page, 'How many customer rows did the shop read yesterday?')
  const panel = page.locator('#ask-panel')
  await expect(panel.getByText('SQL only: this model cannot use tools.')).toBeVisible()
  await expect(panel.getByTestId('ask-sql')).toHaveText(SQL)
})

test('a failed check is honest, and the statement still opens in the editor', async ({ page }) => {
  await stub(page, { ask: FAILED })
  await view(page, 'dark', 1440, 900)
  await ask(page, 'How many customer rows did the shop read yesterday?')
  await expect(
    page.getByText('✕ Not runnable: Table gold.shop.customer_ltv does not exist. The model tried twice.'),
  ).toBeVisible()
  await expect(page.getByText('✓ Checked: EXPLAIN passed as you')).toHaveCount(0)
  await page.getByTestId('ask-sql-toggle').click()
  await expect(page.getByRole('button', { name: 'Open in SQL editor' })).toBeVisible()
  await docShot(page, '1012/ask-panel-not-runnable-1440-dark.png')
})

test('a vote reaches the row the answer wrote', async ({ page }) => {
  let resolveVote: (body: unknown) => void = () => {}
  const voted = new Promise<unknown>((resolve) => { resolveVote = resolve })
  await stub(page, {
    feedback: async (route) => {
      resolveVote(route.request().postDataJSON())
      await route.fulfill({ status: 204 })
    },
  })
  await page.keyboard.press('Control+J')
  await ask(page, 'How many customer rows did the shop read yesterday?')
  await expect(page.getByTestId('agent-answer')).toBeVisible()
  await page.getByRole('button', { name: 'This answer helped' }).click()
  expect(await voted).toEqual({ callId: 42, vote: 'up' })
  await expect(page.getByRole('button', { name: 'This answer helped' })).toBeDisabled()
  await expect(page.getByRole('button', { name: 'This answer was wrong' })).toBeDisabled()
})

test('a spent budget is a calm notice, not an error', async ({ page }) => {
  await stub(page, {
    ask: { error: 'Your group used its 2 M tokens for November' },
    askStatus: 429,
  })
  await page.keyboard.press('Control+J')
  await ask(page, 'How many customer rows did the shop read yesterday?')
  const panel = page.locator('#ask-panel')
  await expect(panel.getByText('Your group used its 2 M tokens for November')).toBeVisible()
  await expect(panel.locator('[role="alert"]')).toHaveCount(0)
  await expect(panel.locator('[role="status"]')).toHaveCount(1)
})

test('History lists conversations, pinned first, with title-only rows', async ({ page }) => {
  await stub(page)
  await page.keyboard.press('Control+J')
  const panel = page.locator('#ask-panel')
  await panel.getByRole('button', { name: 'History' }).click()
  const rows = panel.locator('#ask-history [data-testid=history-open]')
  await expect(rows).toHaveCount(2)
  await expect(rows.nth(0)).toHaveText('How many orders came in this week?')
  await expect(rows.nth(0)).toHaveAttribute('title', /^How many orders came in this week\? — 2 turns, /)
  await expect(rows.nth(1)).toHaveText('What did the shop read yesterday?')
  await expect(rows.nth(1)).toHaveAttribute('title', /^What did the shop read yesterday\? — 1 turn, /)
  // The row is the title only; turns and when it changed are the tooltip (#3610).
  await expect(panel.locator('#ask-history [data-testid=history-row]').nth(0)).not.toContainText('turns')
})

test('history lists conversations and opening one restores every turn', async ({ page }) => {
  const sent: Array<Record<string, unknown>> = []
  await stub(page, { ask: PASSED, sent })
  await page.keyboard.press('Control+J')
  const panel = page.locator('#ask-panel')
  await panel.getByRole('button', { name: 'History' }).click()
  await panel.locator('#ask-history [data-testid=history-open]').first().click()

  // Every turn comes back, not only one question and one sentence.
  await expect(panel.getByText('How many orders came in this week?').first()).toBeVisible()
  await expect(panel.getByText('Which customer bought the most?')).toBeVisible()
  // The second answer's Markdown is rendered.
  await expect(panel.locator('strong', { hasText: 'Marta Ruiz' })).toHaveText('Marta Ruiz')
  // The first turn's statement and sentence are restored, and its check line with them.
  await expect(panel.getByTestId('ask-sql')).toHaveText(HISTORY_SQL)
  await expect(panel.getByText('Orders placed in the last seven days.')).toBeVisible()
  await expect(panel.getByText('✓ Checked: EXPLAIN passed as you')).toBeVisible()
  expect(sent).toHaveLength(0)
  // Opening a stored conversation sends no question: the model is never asked again.
  await expect(panel.locator('#ask-history')).toHaveCount(0)
  // The conversation continues in the mode its last turn ran in (#2875).
  await expect(
    panel.getByRole('group', { name: 'Mode' }).getByRole('button', { name: 'Agent', exact: true }),
  ).toHaveAttribute('aria-pressed', 'true')

  // The screenshots of #2466: History, then the restored conversation, at 1440 and 390 px.
  await view(page, 'dark', 1440, 900)
  const wide = page.locator('#ask-panel')
  // As wide as the window allows (a double click at 420 px), so a conversation's title reads whole (#2468).
  await wide.getByRole('separator', { name: 'Resize the Agent panel' }).dblclick()
  await wide.getByRole('button', { name: 'History' }).click()
  await expect(wide.locator('#ask-history [data-testid=history-open]')).toHaveCount(2)
  await docShot(page, '2466/history-1440-dark.png')
  await wide.locator('#ask-history [data-testid=history-open]').first().click()
  await expect(wide.locator('strong', { hasText: 'Marta Ruiz' })).toBeVisible()
  await docShot(page, '2466/conversation-1440-dark.png')

  await view(page, 'dark', 390, 900)
  const phone = page.locator('#ask-panel')
  await phone.getByRole('button', { name: 'History' }).click()
  await expect(phone.locator('#ask-history [data-testid=history-open]')).toHaveCount(2)
  await docShot(page, '2466/history-390-dark.png')
  await phone.locator('#ask-history [data-testid=history-open]').first().click()
  await expect(phone.locator('strong', { hasText: 'Marta Ruiz' })).toBeVisible()
  await docShot(page, '2466/conversation-390-dark.png')
})

/** One stored turn whose answer proposed a data change, as History restores it (#2511). */
const storedProposal = (action: Record<string, unknown>) => ({
  id: 2,
  pinned: false,
  turns: [
    {
      question: 'insert two new customers into bronze.shop.customers',
      answer: {
        endpoint: 'lab', model: 'llama-3.3-70b', callId: 45, sql: null, sentence: '',
        explain: 'not_run', error: null, mode: 'agent',
        text: 'I prepared the change; nothing ran.', steps: [], draftSql: null,
        action,
      },
    },
  ],
})

/** Open the first conversation from History, as the person does. */
async function reopenFirst(page: Page): Promise<Locator> {
  await page.keyboard.press('Control+J')
  const panel = page.locator('#ask-panel')
  await panel.getByRole('button', { name: 'History' }).click()
  await panel.locator('#ask-history [data-testid=history-open]').first().click()
  return panel
}

test('a reopened conversation shows an approved proposal as approved', async ({ page }) => {
  await stub(page, {
    opened: (route) => json(route, storedProposal({
      id: pendingAction.id,
      statement: PROPOSED_SQL,
      reason: 'Two new customers, as asked.',
      expiresAt: new Date(Date.now() - 60_000).toISOString(),
      status: 'approved',
      result: { row_count: 1, rows: [[3]] },
    })),
  })
  const panel = await reopenFirst(page)

  // The card comes back in the state the person left it: the outcome, and nothing to decide.
  await expect(panel.getByTestId('ask-proposal-outcome')).toHaveText('Approved · 3 rows')
  await expect(panel.getByText('Ran as you')).toBeVisible()
  await expect(panel.getByTestId('ask-proposal')).toHaveAttribute('data-state', 'approved')
  await expect(panel.getByTestId('ask-proposal-sql')).toHaveText(PROPOSED_SQL)
  await expect(panel.getByTestId('ask-proposal-approve')).toHaveCount(0)
})

test('a reopened pending proposal can still be approved', async ({ page }) => {
  await stub(page, {
    opened: (route) => json(route, storedProposal({
      id: pendingAction.id,
      statement: PROPOSED_SQL,
      reason: 'Two new customers, as asked.',
      expiresAt: new Date(Date.now() + 10 * 60_000).toISOString(),
      status: 'pending',
      result: null,
    })),
    action: (route) => json(route, { status: 'approved', result: { row_count: 1, rows: [[2]] } }),
  })
  const panel = await reopenFirst(page)

  await expect(panel.getByText('Not run — you decide')).toBeVisible()
  await panel.getByTestId('ask-proposal-approve').click()
  await expect(panel.getByTestId('ask-proposal-outcome')).toHaveText('Approved · 2 rows')
  await expect(panel.getByTestId('ask-proposal-approve')).toHaveCount(0)
})

test('a reopened expired proposal says so', async ({ page }) => {
  await stub(page, {
    opened: (route) => json(route, storedProposal({
      id: pendingAction.id,
      statement: PROPOSED_SQL,
      reason: 'Two new customers, as asked.',
      expiresAt: new Date(Date.now() - 60_000).toISOString(),
      status: 'pending',
      result: null,
    })),
  })
  const panel = await reopenFirst(page)

  await expect(panel.getByTestId('ask-proposal-outcome')).toHaveText('It lasted 15 minutes. Ask again for a new one.')
  await expect(panel.getByTestId('ask-proposal')).toHaveAttribute('data-state', 'expired')
  await expect(panel.getByText('Not run — you decide')).toHaveCount(0)
  await expect(panel.getByTestId('ask-proposal-approve')).toHaveCount(0)
  await expect(panel.getByTestId('ask-proposal-reject')).toHaveCount(0)
})

test('an open proposal expires without a click', async ({ page }) => {
  await stub(page, {
    ask: {
      ...proposal(),
      pendingAction: { ...pendingAction, expiresAt: new Date(Date.now() + 2_000).toISOString() },
    },
  })
  await view(page, 'dark', 1440, 900)
  await ask(page, 'insert two new customers into bronze.shop.customers')

  await expect(page.getByTestId('ask-proposal-approve')).toBeVisible()
  await expect(page.getByTestId('ask-proposal-approve')).toHaveCount(0, { timeout: 5_000 })
  await expect(page.getByTestId('ask-proposal')).toHaveAttribute('data-state', 'expired')
})

test('a question after opening a conversation sends its id', async ({ page }) => {
  const bodies: Array<Record<string, unknown>> = []
  await stub(page, { ask: PASSED, sent: bodies })
  await page.keyboard.press('Control+J')
  const panel = page.locator('#ask-panel')
  await panel.getByRole('button', { name: 'History' }).click()
  await panel.locator('#ask-history [data-testid=history-open]').first().click()
  await expect(panel.getByTestId('ask-sql')).toHaveText(HISTORY_SQL)

  await ask(page, 'and last month?')
  await expect.poll(() => bodies.length).toBe(1)
  expect(bodies[0].conversation).toBe(2)
  // The restored turns are the thread the model reads.
  expect(bodies[0].thread).toEqual([
    {
      question: 'How many orders came in this week?',
      answer: `Orders placed in the last seven days.\n\n${HISTORY_SQL}`,
    },
    {
      question: 'Which customer bought the most?',
      answer: '**Marta Ruiz** bought the most: 12 orders.',
    },
  ])
})

test('a person pins a conversation and deletes one, after one inline question', async ({ page }) => {
  let pinned: { path: string; body: unknown } | null = null
  let deleted = ''
  await stub(page, {
    pin: (route) => {
      const url = new URL(route.request().url())
      pinned = { path: url.pathname, body: route.request().postDataJSON() }
      return json(route, { ...CONVERSATION, pinned: true })
    },
    remove: (route) => {
      deleted = new URL(route.request().url()).pathname
      return route.fulfill({ status: 204 })
    },
  })
  await page.keyboard.press('Control+J')
  const panel = page.locator('#ask-panel')
  await panel.getByRole('button', { name: 'History' }).click()
  const rows = panel.locator('#ask-history [data-testid=history-row]')
  await expect(rows).toHaveCount(2)

  // The pin is behind the row's menu: it pins, it does not open the conversation.
  await rows.nth(0).getByRole('button', { name: 'Conversation actions' }).click()
  await page.getByRole('menuitem', { name: 'Pin' }).click()
  await expect.poll(() => pinned).toEqual({ path: '/api/ask/conversations/2/pin', body: { pinned: true } })
  await expect(panel.locator('#ask-history')).toBeVisible()

  // Delete asks once in the row; Cancel deletes nothing.
  const second = rows.nth(1)
  await second.getByRole('button', { name: 'Conversation actions' }).click()
  await page.getByRole('menuitem', { name: 'Delete' }).click()
  await expect(panel.getByText('Delete this conversation?')).toBeVisible()
  await panel.getByRole('button', { name: 'Cancel' }).click()
  await expect(panel.getByText('Delete this conversation?')).toHaveCount(0)
  expect(deleted).toBe('')

  await second.getByRole('button', { name: 'Conversation actions' }).click()
  await page.getByRole('menuitem', { name: 'Delete' }).click()
  await panel.getByRole('button', { name: 'Delete', exact: true }).click()
  await expect.poll(() => deleted).toBe('/api/ask/conversations/1')
})

test('history groups conversations by day and marks the open one', async ({ page }) => {
  const daysAgo = (days: number) => {
    const day = new Date()
    day.setDate(day.getDate() - days)
    return day.toISOString()
  }
  const conversations = [
    { id: 4, title: 'Pinned question', turns: 1, updatedAt: daysAgo(20), pinned: true },
    { id: 2, title: 'Today question', turns: 2, updatedAt: daysAgo(0), pinned: false },
    { id: 3, title: 'Yesterday question', turns: 1, updatedAt: daysAgo(1), pinned: false },
    { id: 5, title: 'Ten days ago question', turns: 1, updatedAt: daysAgo(10), pinned: false },
  ]
  await stub(page, { conversations: route => json(route, conversations) })
  await page.keyboard.press('Control+J')
  const panel = page.locator('#ask-panel')
  await panel.getByRole('button', { name: 'History' }).click()
  await expect(panel.locator('#ask-history h3')).toHaveText([
    'Pinned', 'Today', 'Yesterday', 'Previous 30 days',
  ])
  await expect(panel.locator('#ask-history h3').filter({ hasText: 'Previous 7 days' })).toHaveCount(0)

  // Open the Today row: the panel closes History, and opening it again marks that row.
  await panel.locator('#ask-history [data-testid=history-open]')
    .filter({ hasText: 'Today question' }).click()
  await expect(panel.locator('#ask-history')).toHaveCount(0)
  await panel.getByRole('button', { name: 'History' }).click()
  await expect(
    panel.locator('#ask-history [data-testid=history-open]').filter({ hasText: 'Today question' }),
  ).toHaveAttribute('aria-current', 'true')
})

test('history filter appears past eight conversations', async ({ page }) => {
  const make = (count: number) => Array.from({ length: count }, (_, i) => ({
    id: i + 1,
    title: i < 2 ? `Revenue question ${i + 1}` : `Question ${i + 1}`,
    turns: 1,
    updatedAt: new Date().toISOString(),
    pinned: false,
  }))
  let conversations = make(9)
  await stub(page, { conversations: route => json(route, conversations) })
  await page.keyboard.press('Control+J')
  const panel = page.locator('#ask-panel')
  await panel.getByRole('button', { name: 'History' }).click()
  const rows = panel.locator('#ask-history [data-testid=history-row]')
  const titles = panel.locator('#ask-history [data-testid=history-open]')
  await expect(rows).toHaveCount(9)
  const filter = panel.getByRole('textbox', { name: 'Filter conversations' })
  await expect(filter).toBeVisible()
  await expect(filter).toHaveAttribute('placeholder', 'Filter')
  await filter.fill('REVENUE')
  await expect(rows).toHaveCount(2)
  await expect(titles.nth(0)).toHaveText('Revenue question 1')
  await expect(titles.nth(1)).toHaveText('Revenue question 2')
  await filter.fill('no such conversation')
  await expect(rows).toHaveCount(0)
  await expect(panel.getByText('No conversation matches.')).toBeVisible()

  conversations = make(8)
  await page.reload()
  await page.getByRole('button', { name: 'Agent: ask about your data' }).click()
  await expect(panel).toBeVisible()
  await panel.getByRole('button', { name: 'History' }).click()
  await expect(panel.locator('#ask-history [data-testid=history-row]')).toHaveCount(8)
  await expect(panel.getByRole('textbox', { name: 'Filter conversations' })).toHaveCount(0)
})

test('a person with no history is told so', async ({ page }) => {
  await stub(page, { conversations: (route) => json(route, []) })
  await page.keyboard.press('Control+J')
  const panel = page.locator('#ask-panel')
  await panel.getByRole('button', { name: 'History' }).click()
  await expect(panel.locator('#ask-history').getByText('No questions yet.')).toBeVisible()
})

test('a history that cannot be read shows the API sentence, never an empty list', async ({ page }) => {
  await stub(page, { conversations: (route) => json(route, { error: 'the history was not read' }, 503) })
  await page.keyboard.press('Control+J')
  const panel = page.locator('#ask-panel')
  await panel.getByRole('button', { name: 'History' }).click()
  await expect(panel.getByRole('status').filter({ hasText: 'the history was not read' })).toBeVisible()
  await expect(panel.locator('#ask-history').getByText('No questions yet.')).toHaveCount(0)
})

test('a long History title is cut, not drawn under the actions menu', async ({ page }) => {
  // A 120-character title: wider than the row at any width the panel allows (#2514).
  const title = ('Which pipelines failed last night? ' + 'Their steps and what they reported. '.repeat(3)).slice(0, 120)
  await stub(page, {
    conversations: (route) =>
      json(route, [{ id: 2, title, turns: 2, updatedAt: '2026-11-15T10:00:00Z', pinned: false }]),
  })
  await view(page, 'dark', 1440, 900)
  const panel = page.locator('#ask-panel')
  await panel.getByRole('button', { name: 'History' }).click()
  const row = panel.locator('#ask-history [data-testid=history-row]').first()
  const open = row.locator('[data-testid=history-open]')
  const cut = await open.boundingBox()
  const actions = await row.getByRole('button', { name: 'Conversation actions' }).boundingBox()
  expect(cut).not.toBeNull()
  expect(actions).not.toBeNull()
  // The title is cut inside the row, not drawn under the actions menu.
  expect(cut!.x + cut!.width).toBeLessThanOrEqual(actions!.x)
  // The whole title is still there, as the tooltip, with its turns and when it changed.
  const tooltip = await open.getAttribute('title')
  expect(tooltip?.startsWith(`${title} — 2 turns, `)).toBe(true)
})

test('an answer is marked as verified on one of its sources', async ({ page }) => {
  let posted: { url: string; body: unknown } | null = null
  await stub(page, {
    verified: async (route) => {
      const url = new URL(route.request().url())
      posted = { url: url.pathname + url.search, body: route.request().postDataJSON() }
      await route.fulfill({ status: 201, contentType: 'application/json', body: '{}' })
    },
  })
  await view(page, 'dark', 1440, 900)
  await ask(page, 'How many customer rows did the shop read yesterday?')

  await page.getByRole('button', { name: 'More actions' }).click()
  await page.getByRole('menuitem', { name: 'Mark as verified' }).click()
  // `exact` because the dashboard underneath draws "Tables at risk" (a section label
  // Playwright's substring match accepts) and the panel's own box is "Ask the agent a question".
  await expect(page.getByLabel('Table', { exact: true })).toHaveValue('gold.shop.customer_ltv')
  await expect(page.getByLabel('Question', { exact: true })).toHaveValue(
    'How many customer rows did the shop read yesterday?',
  )
  await page.getByRole('button', { name: 'Save verified query' }).click()

  await expect.poll(() => posted).toEqual({
    url: '/api/catalog/tables/shop/customer_ltv/verified-queries?catalog=gold',
    body: {
      question: 'How many customer rows did the shop read yesterday?',
      sql: SQL,
    },
  })
  await expect(page.getByText('Verified on gold.shop.customer_ltv')).toBeVisible()
  await expect(page.getByRole('button', { name: 'Mark as verified' })).toHaveCount(0)
})

/** An agent answer: words in Markdown, no statement. */
const agentAnswer = (text: string) => ({
  endpoint: 'lab', model: 'llama-3.3-70b', tried: ['lab'], callId: 42,
  sql: null, sentence: '', tables: [], explain: 'not_run', error: null,
  mode: 'agent', text,
})

test('an agent answer renders bold, lists and tables', async ({ page }) => {
  await stub(page, {
    ask: agentAnswer('**shop-3-gold** failed\n\n- one\n- two\n\n| a | b |\n|---|---|\n| 1 | 2 |\n\n[the docs](https://example.com/guide)'),
  })
  await page.keyboard.press('Control+J')
  const panel = page.locator('#ask-panel')
  await ask(page, 'Which shop pipelines failed?')

  await expect(panel.locator('strong', { hasText: 'shop-3-gold' })).toHaveText('shop-3-gold')
  await expect(panel.locator('li')).toHaveCount(2)
  await expect(panel.locator('table')).toHaveCount(1)
  // A web link is drawn as a link, and it opens in a new tab without a handle on this page.
  const link = panel.getByRole('link', { name: 'the docs' })
  await expect(link).toHaveAttribute('href', 'https://example.com/guide')
  await expect(link).toHaveAttribute('target', '_blank')
  await expect(link).toHaveAttribute('rel', /noopener/)
  await expect(link).toHaveAttribute('rel', /noreferrer/)
  await expect(panel).not.toContainText('**')
})

test('model HTML is shown as text', async ({ page }) => {
  await stub(page, { ask: agentAnswer('<img src=x onerror=alert(1)> <b>hi</b>') })
  await page.keyboard.press('Control+J')
  const panel = page.locator('#ask-panel')
  await ask(page, 'Which shop pipelines failed?')

  await expect(panel.getByText('<b>hi</b>')).toBeVisible()
  await expect(panel.locator('img')).toHaveCount(0)
  await expect(panel.locator('b')).toHaveCount(0)
})

test('a javascript link is not a link', async ({ page }) => {
  await stub(page, {
    ask: agentAnswer('[x](javascript:alert(1))\n\n[p](//evil.example)\n\n[q](/\\evil.example)'),
  })
  await page.keyboard.press('Control+J')
  const panel = page.locator('#ask-panel')
  await ask(page, 'Which shop pipelines failed?')

  // Every unsafe target keeps its text; none of them becomes a link.
  await expect(panel.getByText('x', { exact: true })).toBeVisible()
  await expect(panel.getByText('p', { exact: true })).toBeVisible()
  await expect(panel.getByText('q', { exact: true })).toBeVisible()
  await expect(panel.locator('a')).toHaveCount(0)
})

test('a follow-up sends the earlier agent answer as thread', async ({ page }) => {
  // The lab's report (stardelt/stardelt#2434): an agent answer in words has `sql: null`, so
  // `previous` never carried it; the thread is the conversation the model reads.
  const bodies: Array<Record<string, unknown>> = []
  const WORDS = 'Your shop data is in silver.shop.'
  const WORDS_ANSWER = {
    endpoint: 'lab', model: 'llama-3.3-70b', tried: ['lab'], callId: 45, sql: null,
    sentence: WORDS, tables: [], explain: 'not_run', error: null, mode: 'agent',
    text: WORDS, steps: [],
  }
  await stub(page, { ask: WORDS_ANSWER, sent: bodies })
  await page.keyboard.press('Control+J')
  await ask(page, 'where is my shop data?')
  const panel = page.locator('#ask-panel')
  await expect(panel.getByText(WORDS)).toBeVisible()

  await ask(page, 'and how many customers are in it?')
  await expect.poll(() => bodies.length).toBe(2)
  expect(bodies[0].thread).toBeUndefined()
  expect(bodies[1].thread).toEqual([
    { question: 'where is my shop data?', answer: WORDS },
  ])
})

test('New question empties the thread', async ({ page }) => {
  const bodies: Array<Record<string, unknown>> = []
  await stub(page, { ask: PASSED, sent: bodies })
  await page.keyboard.press('Control+J')
  await ask(page, 'How many customer rows did the shop read yesterday?')
  const panel = page.locator('#ask-panel')
  await expect(panel.getByRole('button', { name: 'New question' })).toBeVisible()
  await panel.getByRole('button', { name: 'New question' }).click()

  await ask(page, 'Which tables may I read?')
  await expect.poll(() => bodies.length).toBe(2)
  expect(bodies[1].thread).toBeUndefined()
  expect(bodies[1].previous).toBeUndefined()
})

/** The panel's width as the browser laid it out, rounded to whole CSS pixels. */
async function panelWidth(page: Page): Promise<number> {
  const box = await page.locator('#ask-panel').boundingBox()
  return Math.round(box?.width ?? 0)
}

/** Drag the width handle by `dx` px: a negative number widens the panel on the right. */
async function dragHandle(page: Page, dx: number) {
  const handle = page.getByRole('separator', { name: 'Resize the Agent panel' })
  const box = await handle.boundingBox()
  if (!box) throw new Error('the width handle is not on screen')
  const x = box.x + box.width / 2
  const y = box.y + box.height / 2
  await page.mouse.move(x, y)
  await page.mouse.down()
  await page.mouse.move(x + dx, y, { steps: 10 })
  await page.mouse.up()
}

/** 1600 px: the navigation takes 250 px and the page keeps 600, so the panel stops at 750 — under 960. */
const WIDE_WINDOW = { width: 1600, height: 900 }

test('dragging the handle widens the panel and the width is kept after a reload', async ({ page }) => {
  await stub(page)
  await view(page, 'dark', WIDE_WINDOW.width, WIDE_WINDOW.height)
  expect(await panelWidth(page)).toBe(420)

  await dragHandle(page, -200)
  expect(Math.abs((await panelWidth(page)) - 620)).toBeLessThanOrEqual(4)

  // The width is the browser's, not this visit's (#2468, D3).
  await page.reload()
  await page.getByRole('button', { name: 'Agent: ask about your data' }).click()
  await expect(page.locator('#ask-panel')).toBeVisible()
  expect(Math.abs((await panelWidth(page)) - 620)).toBeLessThanOrEqual(4)
})

test('the width stays within 360 and what the page leaves', async ({ page }) => {
  await stub(page)
  await view(page, 'dark', WIDE_WINDOW.width, WIDE_WINDOW.height)
  const handle = page.getByRole('separator', { name: 'Resize the Agent panel' })
  await expect(handle).toHaveAttribute('aria-valuemin', '360')
  // 1600 − 250 (navigation) − 600 (the page) = 750, under the panel's own 960 (#2479).
  await expect(handle).toHaveAttribute('aria-valuemax', '750')
  await expect(handle).toHaveAttribute('aria-orientation', 'vertical')

  // Far past the maximum, then far past the minimum: both stop at the edge.
  await dragHandle(page, -600)
  expect(await panelWidth(page)).toBe(750)
  await dragHandle(page, 700)
  expect(await panelWidth(page)).toBe(360)
})

test('the page beside the panel keeps 600 px', async ({ page }) => {
  await stub(page)
  await view(page, 'dark', 1440, 900)
  // 1440 − 250 (navigation) − 600 (the page) = 590 (#2479, D1).
  await dragHandle(page, -600)
  expect(await panelWidth(page)).toBe(590)
  const room = await page.locator('#main').evaluate(el => el.getBoundingClientRect().width)
  expect(room).toBeGreaterThanOrEqual(600)
})

test('double click resets to 420, and at 420 widens as far as the window allows', async ({ page }) => {
  await stub(page)
  await view(page, 'dark', WIDE_WINDOW.width, WIDE_WINDOW.height)
  await dragHandle(page, -300)
  expect(await panelWidth(page)).toBe(720)

  // The handle is a separator a keyboard can reach: → narrows it by 40 px, ← widens it.
  const handle = page.getByRole('separator', { name: 'Resize the Agent panel' })
  await handle.focus()
  await page.keyboard.press('ArrowRight')
  expect(await panelWidth(page)).toBe(680)
  await page.keyboard.press('ArrowLeft')
  expect(await panelWidth(page)).toBe(720)

  await handle.dblclick()
  expect(await panelWidth(page)).toBe(420)
  // 1600 − 250 (navigation) − 600 (the page) = 750: the second double click widens (#3111).
  await handle.dblclick()
  expect(await panelWidth(page)).toBe(750)
})

/*
 * Running a reading statement in place (stardelt/stardelt#2469): a ```sql block in an answer
 * gets **Run** beside **Copy**, the result appears under it, and a statement that changes
 * data never gets the button.
 */

/** An agent answer whose words carry fences, and nothing it ran itself. */
const withBlocks = (text: string) => ({
  ...AGENT,
  sql: null,
  steps: [],
  text,
})

const fenced = (...blocks: string[]) => blocks.map(body => '```sql\n' + body + '\n```').join('\n\n')

const SELECTED = {
  columns: [{ name: 'n', type: 'bigint' }],
  rows: [[1], [2], [3]],
  row_count: 3,
  truncated: false,
}

test('Run shows the result under a select block', async ({ page }) => {
  const bodies: Array<Record<string, unknown>> = []
  await stub(page, {
    ask: withBlocks(`Here is the statement.\n\n${fenced('select 1 as n')}`),
    sent: bodies,
    query: (route) => json(route, SELECTED),
  })
  await view(page, 'dark', 1440, 900)
  await ask(page, 'How many rows are there?')
  const panel = page.locator('#ask-panel')
  const block = panel.getByTestId('sql-run-block')

  // The statement runs in place, as the person, through the existing route.
  await expect(block.getByTestId('sql-run')).toHaveText('Run')
  await block.getByTestId('sql-run').click()

  const result = block.getByTestId('sql-run-result')
  await expect(result).toBeVisible()
  await expect(result.getByTestId('sql-run-table').locator('tbody tr')).toHaveCount(3)
  await expect(result.getByTestId('sql-run-stats')).toContainText('3 rows')
  await expect(result.getByTestId('sql-run-stats')).toContainText('ms')
  // Run becomes Run again, and the block still opens in the editor.
  await expect(block.getByTestId('sql-run')).toHaveText('Run again')
  await expect(block.getByRole('button', { name: 'Open in SQL editor' })).toBeVisible()

  // D4: the result stayed on the page — no second question was sent to the model.
  expect(bodies.length).toBe(1)

  await docShot(page, '2469/ask-run-1440.png')
})

test('an insert block has no Run', async ({ page }) => {
  await stub(page, {
    ask: withBlocks(fenced("insert into bronze.shop.customers values (1, 'Ada')")),
  })
  await view(page, 'dark', 1440, 900)
  await ask(page, 'Add a customer.')
  const block = page.locator('#ask-panel').getByTestId('sql-run-block')

  await expect(block).toBeVisible()
  await expect(block.getByTestId('sql-run')).toHaveCount(0)
  // Copy and the editor are still there: a person may run it in the editor and decide there.
  await expect(block.getByRole('button', { name: 'Copy' })).toBeVisible()
  await expect(block.getByRole('button', { name: 'Open in SQL editor' })).toBeVisible()
})

test('an engine error shows its sentence', async ({ page }) => {
  const SENTENCE = 'Table bronze.public_db.gone does not exist'
  await stub(page, {
    ask: withBlocks(fenced('select * from bronze.public_db.gone')),
    query: (route) => json(route, { error: SENTENCE }, 502),
  })
  await view(page, 'dark', 1440, 900)
  await ask(page, 'What is in that table?')
  const block = page.locator('#ask-panel').getByTestId('sql-run-block')

  await block.getByTestId('sql-run').click()
  await expect(block.getByTestId('sql-run-error')).toHaveText(SENTENCE)
  await expect(block.getByTestId('sql-run-result')).toHaveCount(0)
  await expect(block.getByTestId('sql-run')).toHaveText('Run again')
})

test('only a reading statement gets Run', async ({ page }) => {
  await stub(page, {
    ask: withBlocks(fenced(
      'select 1',
      '-- c\nWITH x AS (SELECT 1 AS n) SELECT n FROM x',
      'explain analyze select 1',
      'select 1; drop table t',
      'insert into t values (1)',
    )),
  })
  await view(page, 'dark', 1440, 900)
  await ask(page, 'Show me the statements.')
  const blocks = page.locator('#ask-panel').getByTestId('sql-run-block')
  await expect(blocks).toHaveCount(5)

  // A read, and a read behind a comment, get the button.
  await expect(blocks.nth(0).getByTestId('sql-run')).toHaveCount(1)
  await expect(blocks.nth(1).getByTestId('sql-run')).toHaveCount(1)
  // EXPLAIN ANALYZE runs what it explains, a second statement rides behind the first, and
  // an INSERT changes data: none of them is a read.
  await expect(blocks.nth(2).getByTestId('sql-run')).toHaveCount(0)
  await expect(blocks.nth(3).getByTestId('sql-run')).toHaveCount(0)
  await expect(blocks.nth(4).getByTestId('sql-run')).toHaveCount(0)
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
  const ATTACHED = {
    ...AGENT,
    sql: null,
    text: '**Marta Ruiz** bought the most: 12 orders.',
    steps: [STEP],
    conversationId: 2,
  }
  await stub(page, {
    sent,
    opened: (route) => json(route, { ...CONVERSATION, turns: CONVERSATION.turns.slice(0, 1) }),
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
  await page.keyboard.press('Control+J')
  const panel = page.locator('#ask-panel')
  await panel.getByRole('button', { name: 'History' }).click()
  await panel.locator('#ask-history [data-testid=history-open]').first().click()

  // The running turn is attached without asking again: its step and answer arrive.
  await expect(panel.getByText('Which customer bought the most?')).toBeVisible()
  await expect(panel.locator('strong', { hasText: 'Marta Ruiz' })).toHaveText('Marta Ruiz')
  await expect(panel.getByTestId('agent-worked-toggle')).toHaveText('Worked · 1 step')
  expect(sent).toHaveLength(0)
})

/** One stored conversation and the run it is waiting on (#3723 slice 3). */
const RUNNING_CONVERSATION = {
  id: 6, title: 'Which pipelines failed last night?', turns: 3,
  updatedAt: '2026-12-21T10:00:00Z', pinned: false,
}
const RUNNING_RUN = {
  id: 'run-6', conversation: 6, question: 'Which pipelines failed last night?',
  state: 'running', startedAt: '2026-12-21T10:00:00Z', endedAt: null, stepCount: 2,
}

test('History shows a conversation with a running run as Running · n steps', async ({ page }) => {
  await stub(page, {
    conversations: route => json(route, [RUNNING_CONVERSATION]),
    runs: route => json(route, { runs: [RUNNING_RUN] }),
  })
  await page.keyboard.press('Control+J')
  const panel = page.locator('#ask-panel')
  await panel.getByRole('button', { name: 'History' }).click()
  const row = panel.locator('#ask-history [data-testid=history-row]').first()
  await expect(row.getByTestId('history-running')).toHaveText('Running · 2 steps')
  // The title button and its tooltip stay as they were.
  await expect(row.locator('[data-testid=history-open]')).toHaveText(RUNNING_CONVERSATION.title)
})

test('a run-started message from another tab shows the indicator and History line at once', async ({ page }) => {
  let started = false
  await stub(page, {
    conversations: route => json(route, [RUNNING_CONVERSATION]),
    runs: route => json(route, { runs: started ? [RUNNING_RUN] : [] }),
  })
  // Nothing is running yet, and the polls are 30 s away in the shell.
  await expect(page.getByTestId('agent-working-indicator')).toHaveCount(0)
  started = true
  await page.evaluate(() => {
    const channel = new BroadcastChannel('nova-agent-runs')
    channel.postMessage({
      type: 'run-started', id: 'run-6', conversation: 6, startedAt: '2026-12-21T10:00:00Z',
    })
    channel.close()
  })
  const indicator = page.getByTestId('agent-working-indicator')
  await expect(indicator).toBeVisible()
  await expect(indicator).toHaveAttribute('href', '/agent')
  await page.keyboard.press('Control+J')
  const panel = page.locator('#ask-panel')
  await panel.getByRole('button', { name: 'History' }).click()
  await expect(panel.locator('#ask-history [data-testid=history-running]')).toHaveText('Running · 2 steps')
})

test('the answer\'s SQL disclosure runs a read in place too', async ({ page }) => {
  await stub(page, { ask: PASSED, query: (route) => json(route, SELECTED) })
  await view(page, 'dark', 1440, 900)
  await ask(page, 'How many customer rows did the shop read yesterday?')
  const panel = page.locator('#ask-panel')
  await panel.getByTestId('ask-sql-toggle').click()

  const disclosure = panel.getByTestId('ask-sql-details').getByTestId('sql-run-block')
  await expect(panel.getByTestId('ask-sql')).toHaveText(SQL)
  await disclosure.getByTestId('sql-run').click()
  await expect(disclosure.getByTestId('sql-run-stats')).toContainText('3 rows')
})
