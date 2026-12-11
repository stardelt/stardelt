import { test, expect, type Page, type Route } from '@playwright/test'

// `/agent` when managed pods are off (stardelt/stardelt#3477): `/api/me` carries
// `agent_pods: false`, so the browser never requests `/api/agent-pods` — no 503 to
// catch — and an admin sees the static note. Without the flag the request fires as
// today (default-enabled). The stub shape is copied from `agent-page.spec.ts` (its
// `stub()` helper proves `/agent` renders with everything stubbed); not imported,
// so that file's tests do not register here.

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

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

/** Every call the shell and the page make; `podRequests` records each agent-pods request. */
async function stub(page: Page, options: { me?: unknown; podRequests: string[] }) {
  // The shell fetches `/api/me` first: `/agent` mounts its gated queries only after the
  // flag is cached, so a disabled query never fires its one initial request.
  const meResponse = page.waitForResponse('**/api/me')
  await page.route('**/api/**', async (route) => {
    const { pathname } = new URL(route.request().url())
    if (pathname === '/api/me') return json(route, options.me ?? ME)
    if (pathname === '/api/settings') return json(route, {})
    if (pathname === '/api/apps/links') return json(route, [])
    if (pathname === '/api/catalog/metrics') return json(route, METRICS)
    if (pathname === '/api/model-endpoints') return json(route, [ENDPOINT])
    if (pathname === '/api/lineage/read-tables') return json(route, { tables: [] })
    if (pathname === '/api/ask/conversations') return json(route, CONVERSATIONS)
    if (/^\/api\/ask\/conversations\/\d+$/.test(pathname)) return json(route, CONVERSATION)
    if (pathname.startsWith('/api/agent-pods')) {
      options.podRequests.push(`${route.request().method()} ${pathname}`)
      return json(route, [])
    }
    return json(route, [])
  })
  await page.goto('/')
  await expect(page.getByRole('button', { name: 'Agent: ask about your data' })).toBeVisible()
  await meResponse
}

test('agent_pods: false issues no agent-pods request and shows an admin the static note', async ({ page }) => {
  const podRequests: string[] = []
  await stub(page, { me: { ...ME, is_admin: true, agent_pods: false }, podRequests })
  // In-app navigation: the shell already holds `/api/me`, so the gated queries start disabled.
  await page.locator('nav').getByRole('link', { name: 'Agent' }).click()
  await expect(page).toHaveURL(/\/agent$/)
  await expect(page.getByTestId('agent-pod-note')).toContainText(
    'Managed agent pods are not switched on for this platform (NOVA_AGENT_IMAGE)',
  )
  await expect(page.getByTestId('agent-pod')).toHaveCount(0)
  await expect(page.getByRole('button', { name: 'Start' })).toHaveCount(0)
  expect(podRequests).toEqual([])
})

test('an ME without the flag still requests agent-pods', async ({ page }) => {
  const podRequests: string[] = []
  await stub(page, { podRequests })
  await page.locator('nav').getByRole('link', { name: 'Agent' }).click()
  await expect(page).toHaveURL(/\/agent$/)
  await expect(page.getByTestId('agent-pod')).toContainText('not running')
  expect(podRequests).toContain('GET /api/agent-pods')
})
