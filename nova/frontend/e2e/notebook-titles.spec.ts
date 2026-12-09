import { test, expect, type Page, type Route } from '@playwright/test'

// Notebook pages name their tab and header after the notebook, not `Not found`
// (stardelt/stardelt#3252, a slice of #3108): `titleFor` in `Shell.tsx` matches the
// notebook detail route and the run-notebook route. Every `/api/**` call is stubbed,
// no lab.

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

const ME = {
  user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse',
  is_admin: false, groups: ['demo'], agent_writes: true,
}

const VERSION = '4f9c2a1b7e6d5c4b3a29180706050403020100ffaa'
const VERSIONS = [
  {
    objectVersion: VERSION, size: 2048, uploadedAt: '2026-12-01T08:00:00Z',
    uploadedBy: 'alice', sha256: 'aaaaaaaaaaaabbbb',
  },
]
const PARAMETERS = { parameters: [], objectVersion: VERSION }
const CONTENT = {
  cells: [{ cell_type: 'code', metadata: {}, source: ["print('rna')"], outputs: [], execution_count: null }],
  metadata: {},
}
const USAGE = { schedules: [] }

const PIPELINE = {
  name: 'public-db-load', namespace: 'stardelt', ownerGroup: 'demo',
  schedule: null, paused: false, loaded: true, nextRun: null,
  state: { status: 'success', since: '2026-12-05T09:06:00Z' },
  lastRun: null, runAs: 'svc-pipeline-demo', concurrency: 'Forbid',
  createdAt: '2026-12-01T09:00:00Z', runtime: 'airflow', env: [],
  sparkConf: {}, idleStopMinutes: 0,
  tasks: [
    {
      name: 'run',
      kind: 'notebook',
      notebook: 'load_rnacentral.ipynb',
      objectVersion: VERSION,
      notebookParams: {},
    },
  ],
  runs: [], params: {}, retries: null,
}

const RUN_ID = 'manual__7'
const RUN = {
  runId: RUN_ID, state: 'success', type: 'manual', logicalDate: null,
  startedAt: '2026-12-05T09:00:00Z', endedAt: '2026-12-05T09:05:00Z',
  durationSeconds: 300, triggeredBy: 'alice', note: null,
}

async function stub(page: Page) {
  await page.route('**/api/**', (route) => {
    const url = new URL(route.request().url())
    const path = url.pathname
    if (path === '/api/me') return json(route, ME)
    if (path === '/api/settings') return json(route, {})
    if (path === '/api/apps/links') return json(route, [])
    if (path === '/api/model-endpoints') return json(route, [])
    if (path === '/api/notebooks/demo/load_rnacentral.ipynb/versions') return json(route, VERSIONS)
    if (path === '/api/notebooks/demo/load_rnacentral.ipynb/parameters') return json(route, PARAMETERS)
    if (path === '/api/notebooks/demo/load_rnacentral.ipynb/content') return json(route, CONTENT)
    if (path === '/api/notebooks/demo/load_rnacentral.ipynb/usage') return json(route, USAGE)
    if (path === '/api/runs') return json(route, { runs: [], groups: [] })
    if (path === '/api/pipelines/stardelt/public-db-load') return json(route, PIPELINE)
    if (path === `/api/pipelines/stardelt/public-db-load/runs/${RUN_ID}`) {
      return json(route, { run: RUN, tasks: [] })
    }
    if (path === `/api/pipelines/stardelt/public-db-load/runs/${RUN_ID}/tasks/run/notebook`) {
      return json(route, { ...CONTENT, nbformat: 4, nbformat_minor: 5 })
    }
    return json(route, [])
  })
}

/** The visible top bar: the shell's header names the page next to the search box. */
function topBar(page: Page) {
  return page.locator('header div.truncate')
}

test('a notebook page names its tab and top bar after the notebook', async ({ page }) => {
  await stub(page)
  await page.goto('/notebooks/demo/load_rnacentral.ipynb')
  await expect(page.getByRole('heading', { level: 1, name: 'load_rnacentral.ipynb' })).toBeVisible()
  await expect(page).toHaveTitle(/load_rnacentral\.ipynb · Notebooks/)
  await expect(topBar(page)).toHaveText('load_rnacentral.ipynb · Notebooks')
  await expect(topBar(page)).not.toHaveText('Not found')
})

test('a run-notebook page names its tab and top bar after the pipeline', async ({ page }) => {
  await stub(page)
  await page.goto(`/pipelines/stardelt/public-db-load/runs/${RUN_ID}/notebook/run`)
  await expect(page.getByRole('button', { name: 'Run again' })).toBeVisible()
  await expect(page).toHaveTitle(/public-db-load · Notebook/)
  await expect(topBar(page)).toHaveText('public-db-load · Notebook')
  await expect(topBar(page)).not.toHaveText('Not found')
})
