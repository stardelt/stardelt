import { test, expect, type Locator, type Page, type Route } from '@playwright/test'

// The shadcn migration's visual baselines (stardelt/stardelt#2614 phase 0a): fourteen screens,
// four themes. Every later slice of #2614 must show its pixel change here, in its own PR.
const THEMES = ['dark', 'graphite', 'light', 'silver'] as const

// Fixed zone and clock: the run header and the "N d ago" cells are printed text. Without both,
// a baseline recorded on one day fails the next (and on CI, which runs UTC).
test.use({ viewport: { width: 1280, height: 800 }, timezoneId: 'UTC' })

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

const ME = { user: 'e2e', auth_mode: 'static-dev', demo: false, warehouse: 'warehouse' }

/** A ready ask endpoint: without one the shell never offers the Agent button or Ctrl+J. */
const ENDPOINT = {
  name: 'lab', model: 'llama-3.3-70b', location: 'on-premise', purposes: ['ask'],
  sendRows: false, agentWrites: true, reachable: true, toolCalling: false, jsonOutput: true,
  contextTokens: 32768, checkedAt: '2026-11-15T09:00:00Z', message: null,
}

/** The Overview reads `catalogs.some(…)`; an empty list is the no-data state, not `{}`. */
const METRICS = {
  catalogs: [],
  totals: { catalogs: 0, schemas: 0, tables: 0, records: 0, sizeBytes: 0 },
  generatedAt: 0,
}

/** Every `/api/**` call the shell and the nine plain pages make. */
async function stubShell(page: Page) {
  await page.route('**/api/**', (route) => {
    const path = new URL(route.request().url()).pathname
    if (path === '/api/me') return json(route, ME)
    if (path === '/api/settings') return json(route, {})
    if (path === '/api/model-endpoints') return json(route, [ENDPOINT])
    if (path === '/api/catalog/metrics') return json(route, METRICS)
    if (path === '/api/catalog/catalogs')
      return json(route, { catalogs: [{ name: 'warehouse', id: '1', canWrite: false, grants: [] }], default: 'warehouse' })
    if (path === '/api/catalog/health') return json(route, { checked: 0, tables: [] })
    if (path === '/api/catalog/namespaces') return json(route, { namespaces: [['sales']] })
    // The pulse reads these two as page objects (`items`, `runs`); the list fallback below
    // leaves its two charts in their loading skeleton, then in an error after the retries.
    if (path === '/api/query-log') return json(route, { items: [], nextCursor: null })
    if (path === '/api/runs') return json(route, { runs: [], groups: [] })
    if (path === '/api/catalog/namespaces/sales/tables')
      return json(route, { identifiers: [{ namespace: ['sales'], name: 'orders' }] })
    // A list is what a collection endpoint answers, and what a `.filter`/`.length` screen tolerates.
    return json(route, [])
  })
}

/** A conversation in every History group, as the fixed clock reads on 2026-11-14T12:00:00Z. */
const HISTORY = [
  { id: 1, title: 'Compare sales across regions', turns: 2, updatedAt: '2026-11-01T09:00:00Z', pinned: true },
  { id: 6, title: 'Which pipelines failed last night?', turns: 3, updatedAt: '2026-11-14T11:30:00Z', pinned: false },
  { id: 5, title: 'How many orders came in this week?', turns: 2, updatedAt: '2026-11-13T18:00:00Z', pinned: false },
  { id: 4, title: 'What did the shop read yesterday?', turns: 1, updatedAt: '2026-11-10T09:00:00Z', pinned: false },
  { id: 3, title: 'Top customers by revenue', turns: 4, updatedAt: '2026-10-30T09:00:00Z', pinned: false },
  { id: 2, title: 'Monthly stock movements', turns: 1, updatedAt: '2026-09-20T09:00:00Z', pinned: false },
]

/** The shell with a History list in every date group (#3610). */
async function stubHistory(page: Page) {
  await stubShell(page)
  await page.route('**/api/ask/conversations', (route) => json(route, HISTORY))
}

/** One running Agent run for conversation 6, so the shell indicator and its History row show (#3723). */
async function stubAgentWorking(page: Page) {
  await stubHistory(page)
  await page.route('**/api/ask/runs', (route) => json(route, {
    runs: [{
      id: 'run-6', conversation: 6, question: 'Which pipelines failed last night?',
      state: 'running', startedAt: '2026-11-14T11:55:00Z', endedAt: null, stepCount: 2,
    }],
  }))
}

/** The Agent page with a running conversation, at one theme. */
async function openAgentWorking(page: Page, theme: string) {
  await page.clock.setFixedTime(new Date('2026-11-14T12:00:00Z'))
  await page.emulateMedia({ reducedMotion: 'reduce' })
  await page.addInitScript((t) => {
    try { localStorage.setItem('stardelt-nova:theme', t) } catch { /* ignore */ }
  }, theme)
  await stubAgentWorking(page)
  await page.goto('/agent')
  await expect(page.getByTestId('agent-working-indicator')).toBeVisible()
  await expect(page.getByTestId('history-row')).toHaveCount(HISTORY.length)
  await expect(page.getByTestId('history-running')).toHaveCount(1)
  await page.evaluate(() => new Promise<void>((r) => requestAnimationFrame(() => requestAnimationFrame(() => r()))))
}

/** One owner-editable catalog, so the `Edit access` entry point and dialog are visible. */
async function stubOwnerCatalog(page: Page) {
  await stubShell(page)
  await page.route('**/api/catalog/catalogs', (route) =>
    json(route, {
      catalogs: [{
        name: 'finance', id: '1', source: 'internal', canWrite: false, managedAccess: false,
        canEditGrants: true, adminGroup: 'stardelt-admins', resourceVersion: '4211',
        owner: 'stardelt-finops', description: 'The finance lakehouse.',
        grants: [
          { group: 'stardelt-finops', verb: 'browse' },
          { group: 'stardelt-admins', verb: 'browse' },
          { group: 'data-eng', verb: 'write' },
          { group: 'analytics', verb: 'select' },
        ],
        tags: [], generation: 8, observedGeneration: 7, conditions: [],
      }],
      default: 'finance',
      layers: [],
    }))
}

/** Two catalogs, so `/products` renders the switcher (`CatalogSelect` needs two or more). */
async function stubProducts(page: Page) {
  await stubShell(page)
  await page.route('**/api/catalog/catalogs', (route) =>
    json(route, {
      catalogs: [
        { name: 'warehouse', id: '1', canWrite: false, grants: [] },
        { name: 'bronze', id: '2', canWrite: false, grants: [], layer: 'bronze' },
      ],
      default: 'warehouse',
      layers: ['bronze', 'silver', 'gold'],
    }))
}

const TABLE_UPDATED = Date.parse('2026-11-14T10:00:00Z')

// The table page's stub, from e2e/catalog-table-actions.spec.ts with a fixed `updatedMs`.
const FIELDS = [
  { id: 1, name: 'id', required: true, type: 'long' },
  { id: 2, name: 'note', required: false, type: 'string' },
]

async function stubTable(page: Page, updatedMs: number) {
  await page.route('**/api/**', (r) => {
    const path = new URL(r.request().url()).pathname

    if (path === '/api/me') {
      return json(r, { user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse', is_admin: false, groups: ['analytics'] })
    }
    if (path === '/api/catalog/catalogs') {
      return json(r, { catalogs: [{ name: 'warehouse', id: '1', canWrite: false, grants: [] }], default: 'warehouse' })
    }
    if (path === '/api/catalog/namespaces') return json(r, { namespaces: [['sales']] })
    if (path === '/api/catalog/namespaces/sales/tables') {
      return json(r, { identifiers: [{ namespace: ['sales'], name: 'orders' }] })
    }
    if (path.startsWith('/api/catalog/tables/')) {
      if (path.endsWith('/documentation')) {
        return json(r, { description: null, tags: [], owner: 'analytics', domain: null, columns: [], canEdit: false, editRule: '', canRollback: false, rollbackRule: '' })
      }
      if (path.endsWith('/history')) return json(r, { snapshots: [], columns: [], rows: [] })
      return json(r, {
        'metadata-location': '',
        metadata: {
          'table-uuid': 'u',
          location: 's3://warehouse/sales/orders',
          'last-updated-ms': updatedMs,
          'current-schema-id': 0,
          schemas: [{ 'schema-id': 0, type: 'struct', fields: FIELDS }],
          'partition-specs': [],
        },
      })
    }
    if (path === '/api/query') return json(r, { columns: [], rows: [], row_count: 0 })
    if (path === '/api/lineage') return json(r, { nodes: [], edges: [], jobs: [], impact: { downstream: 0, upstream: 0, downstreamJobs: 0 } })
    return json(r, {})
  })
}

// The run page's constants, from e2e/run-detail.spec.ts.
const RUN_ID = 'scheduled__2026-11-14T10:00:00+00:00'
const NS = 'stardelt'
const NAME = 'shop'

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

/** The pipeline Flow page: declared triggers and tasks plus an observed flow answer. */
async function stubPipelineFlow(page: Page) {
  const pipeline = {
    ...PIPELINE,
    triggers: [{ tablesUpdated: ['warehouse.raw.events'], mode: 'any' }],
  }
  const flow = {
    namespace: NS,
    name: NAME,
    days: 30,
    truncated: false,
    inputs: ['warehouse.raw.events', 'warehouse.raw.untracked'],
    outputs: ['warehouse.archive.done'],
    tasks: [
      {
        task: 'load', reads: ['warehouse.raw.events'],
        writes: ['warehouse.bronze.orders'], lastSeen: '2026-11-14T10:02:00Z',
      },
      {
        task: 'transform', reads: ['warehouse.bronze.orders'],
        writes: ['warehouse.gold.orders'], lastSeen: '2026-11-14T10:03:05Z',
      },
    ],
  }
  await page.route('**/api/**', (route) => {
    const url = new URL(route.request().url())
    const path = decodeURIComponent(url.pathname)
    if (url.pathname === '/api/me') return json(route, ME)
    if (url.pathname === `/api/pipelines/${NS}/${NAME}`) return json(route, pipeline)
    if (path === `/api/pipelines/${NS}/${NAME}/flow`) return json(route, flow)
    return json(route, [])
  })
}

/** The run page's API: the pipeline, the run, its tasks and an empty query log. */
async function stubRun(page: Page) {
  const runPath = `/api/pipelines/${NS}/${NAME}/runs/${RUN_ID}`
  await page.route('**/api/**', (route) => {
    const url = new URL(route.request().url())
    // The run id is a path segment, so the client percent-encodes it; compare decoded.
    const path = decodeURIComponent(url.pathname)
    if (url.pathname === '/api/me') return json(route, ME)
    if (url.pathname === `/api/pipelines/${NS}/${NAME}`) return json(route, PIPELINE)
    if (path === runPath) return json(route, RUN_DETAIL)
    if (path === `${runPath}/queries`) return json(route, { queries: [] })
    return json(route, [])
  })
}

/** One volume with a folder and a file, so the volume files page and its row actions paint. */
async function stubVolumeFiles(page: Page) {
  await stubShell(page)
  await page.route('**/api/me', (route) => json(route, { ...ME, groups: ['visitors'] }))
  await page.route('**/api/volumes', (route) =>
    json(route, [{ name: 'landing', catalog: 'playground', purpose: 'data', verbs: ['read', 'write'] }]))
  await page.route('**/api/volumes/landing/list*', (route) =>
    json(route, {
      prefix: '',
      folders: ['raw/'],
      files: [{ path: 'sample-orders.csv', size: 412, lastModified: '2026-12-03T11:12:00.000Z' }],
      nextCursor: null,
    }))
}

type Screen = {
  name: string
  stub?: (page: Page) => Promise<void>
  open: (page: Page) => Promise<void>
  /** The element to shoot: an overlay's own box, not the whole page behind it. */
  target?: (page: Page) => Locator
}

const SCREENS: Screen[] = [
  { name: 'overview', open: async (p) => { await p.goto('/') } },
  { name: 'catalog-tree', open: async (p) => { await p.goto('/catalog') } },
  { name: 'catalog-select', stub: stubProducts, target: (p) => p.getByRole('listbox'), open: async (p) => {
      await p.goto('/products')
      await p.getByRole('combobox', { name: 'Catalog' }).click()
      await expect(p.getByRole('listbox')).toBeVisible()
    } },
  { name: 'table-page', stub: (p) => stubTable(p, TABLE_UPDATED), open: async (p) => {
      await p.goto('/catalog?catalog=warehouse&ns=sales&tbl=orders')
    } },
  { name: 'sql-editor', open: async (p) => { await p.goto('/query') } },
  { name: 'pipelines', open: async (p) => { await p.goto('/pipelines') } },
  { name: 'run-page', stub: stubRun, open: async (p) => {
      await p.goto(`/pipelines/${NS}/${NAME}/runs/${encodeURIComponent(RUN_ID)}`)
    } },
  { name: 'pipeline-flow', stub: stubPipelineFlow, open: async (p) => {
      await p.goto(`/pipelines/${NS}/${NAME}`)
      await expect(p.getByRole('tab', { name: 'Flow' })).toHaveAttribute('aria-selected', 'true')
      await expect(p.getByText('Observed in the last 30 days.')).toBeVisible()
    } },
  { name: 'agent-page', stub: stubHistory, open: async (p) => {
      await p.goto('/agent')
      await expect(p.getByTestId('agent-history').locator('[data-testid=history-row]')).toHaveCount(HISTORY.length)
    } },
  { name: 'preferences', open: async (p) => { await p.goto('/preferences') } },
  { name: 'volume-files', stub: stubVolumeFiles, open: async (p) => {
      await p.goto('/volumes/landing')
      await expect(p.getByRole('button', { name: 'Move sample-orders.csv' })).toBeVisible()
    } },
  { name: 'volume-files-move-dialog', stub: stubVolumeFiles, target: (p) => p.getByRole('dialog'), open: async (p) => {
      await p.setViewportSize({ width: 360, height: 740 })
      await p.goto('/volumes/landing')
      await p.getByRole('button', { name: 'Move sample-orders.csv' }).click()
      await expect(p.getByRole('dialog')).toBeVisible()
    } },
  // The connections dialog: the component dialogs are the generated Dialog (phase 1 slice 6b).
  { name: 'dialog', target: (p) => p.getByRole('dialog'), open: async (p) => {
      await p.goto('/connections')
      await p.getByRole('button', { name: 'New connection' }).click()
      await expect(p.getByRole('dialog')).toBeVisible()
    } },
  { name: 'owner-grants-dialog', stub: stubOwnerCatalog, target: (p) => p.getByRole('dialog'), open: async (p) => {
      await p.goto('/catalog?catalog=finance')
      await p.getByRole('button', { name: 'Edit access' }).click()
      await expect(p.getByRole('dialog')).toBeVisible()
    } },
  // The three overlays later slices replace: the Agent panel, the command palette (slice 4)
  // and the account menu (slice 2).
  { name: 'ask-panel', target: (p) => p.locator('#ask-panel'), open: async (p) => {
      await p.goto('/')
      // The endpoint list arrives after the first paint; the shortcut's keydown listener is an
      // effect that can trail the button by a frame (ask-panel.spec.ts:224-226).
      await expect(p.getByRole('button', { name: 'Agent: ask about your data' })).toBeVisible()
      await p.keyboard.press('Control+J')
      await expect(p.locator('#ask-panel')).toBeVisible()
    } },
  { name: 'ask-panel-history', stub: stubHistory, target: (p) => p.locator('#ask-panel'), open: async (p) => {
      await p.goto('/')
      await expect(p.getByRole('button', { name: 'Agent: ask about your data' })).toBeVisible()
      await p.keyboard.press('Control+J')
      await expect(p.locator('#ask-panel')).toBeVisible()
      await p.locator('#ask-panel').getByRole('button', { name: 'History' }).click()
      await expect(p.locator('#ask-history [data-testid=history-row]')).toHaveCount(HISTORY.length)
    } },
  { name: 'command-palette', target: (p) => p.getByRole('dialog'), open: async (p) => {
      await p.goto('/')
      // The title is set by an effect once `/api/me` resolves: wait so the shell's own
      // keydown listener is attached before the first key press (command-palette.spec.ts:38).
      await expect(p).toHaveTitle('Overview · stardelt Nova')
      await p.keyboard.press('Control+K')
      await expect(p.getByRole('dialog')).toBeVisible()
    } },
  { name: 'account-menu', target: (p) => p.getByRole('menu'), open: async (p) => {
      await p.goto('/')
      await expect(p.getByRole('button', { name: 'Account menu for e2e' })).toBeVisible()
      await p.getByRole('button', { name: 'Account menu for e2e' }).click()
      await expect(p.getByRole('menu')).toBeVisible()
    } },
]

/** The two shell pieces that print where the recording ran: the stage card prints the host
 *  when `/api/me` has no `stage_name` (the stubs here have none), and the first-run card
 *  prints `window.location.origin`. Mask both so no baseline holds a recording port. */
const hostMask = (page: Page) => [
  page.getByTestId('stage-card'),
  page.locator('section[aria-labelledby="first-run-title"]'),
]

for (const theme of THEMES) {
  for (const screen of SCREENS) {
    test(`${theme} ${screen.name}`, async ({ page }) => {
      await page.clock.setFixedTime(new Date('2026-11-14T12:00:00Z'))
      await page.emulateMedia({ reducedMotion: 'reduce' })
      await page.addInitScript((t) => {
        try { localStorage.setItem('stardelt-nova:theme', t) } catch { /* ignore */ }
      }, theme)
      await (screen.stub ?? stubShell)(page)
      await screen.open(page)
      // One frame for the fonts and the layout after the last API answer landed.
      await page.evaluate(() => new Promise<void>((r) => requestAnimationFrame(() => requestAnimationFrame(() => r()))))
      // An overlay is shot as its own box: a change behind it is not a change to it, and a
      // change to the shell behind it is not a change to the overlay.
      const target = screen.target?.(page) ?? page
      const mask = screen.target ? [] : hostMask(page)
      await expect(target).toHaveScreenshot(`${screen.name}-${theme}.png`, { mask })
    })
  }
}

test.describe('agent working presence', () => {
  for (const theme of ['dark', 'light'] as const) {
    test(`agent-working-${theme}`, async ({ page }) => {
      await openAgentWorking(page, theme)
      await expect(page).toHaveScreenshot(`agent-working-${theme}.png`, { mask: hostMask(page) })
    })
  }
  test.describe('at 360 px', () => {
    test.use({ viewport: { width: 360, height: 800 } })
    for (const theme of ['dark', 'light'] as const) {
      test(`agent-working-360-${theme}`, async ({ page }) => {
        await openAgentWorking(page, theme)
        await expect(page).toHaveScreenshot(`agent-working-360-${theme}.png`, { mask: hostMask(page) })
      })
    }
  })
})

// The generated components' `dark:` utilities follow the chosen theme, not the operating
// system (stardelt/stardelt#2864): a Light theme on a dark OS must paint the light surface,
// not the `dark:bg-input/30` tint SelectTrigger carries.
test.describe('light theme on a dark operating system', () => {
  test.use({ colorScheme: 'dark' })

  test('catalog select stays light', async ({ page }) => {
    await page.clock.setFixedTime(new Date('2026-11-14T12:00:00Z'))
    await page.emulateMedia({ reducedMotion: 'reduce' })
    await page.addInitScript(() => {
      try { localStorage.setItem('stardelt-nova:theme', 'light') } catch { /* ignore */ }
    })
    await stubProducts(page)
    await page.goto('/products')
    await page.getByRole('combobox', { name: 'Catalog' }).click()
    await expect(page.getByRole('listbox')).toBeVisible()
    // The pixel screenshot records the screen; this is the direct proof that the
    // `dark:bg-input/30` tint on SelectTrigger followed the OS, not the Light theme.
    const trigger = page.locator('[data-slot="select-trigger"]')
    expect(await trigger.evaluate((el) => getComputedStyle(el).backgroundColor)).toBe('rgba(0, 0, 0, 0)')
    // One frame for the fonts and the layout after the last API answer landed.
    await page.evaluate(() => new Promise<void>((r) => requestAnimationFrame(() => requestAnimationFrame(() => r()))))
    await expect(page).toHaveScreenshot('catalog-select-light-dark-os.png', { mask: hostMask(page) })
  })
})
