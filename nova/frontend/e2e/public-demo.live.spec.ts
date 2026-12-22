import { test, expect, type Page } from '@playwright/test'

// The public lab's acceptance run — `npm run e2e:public-demo` with `frontend/playwright.live.config.ts`.
// It signs in exactly as a visitor does, as the shared account, and asserts the five checks the
// public demo's acceptance is made of. It needs the live lab and the shared password, so the normal
// `npm run e2e` skips it: no test with a public password may run per push.
test.skip(process.env.PUBLIC_DEMO !== '1', 'live public-demo acceptance; set PUBLIC_DEMO=1')

// The shared account of the public demo. It is not a secret in the configuration sense: every
// visitor is told to sign in with it; the account reads the demo catalogs, writes to
// `playground`, and may use the shared notebook server and Superset.
const SHARED_USER = 'demo'
const SHARED_PASSWORD = 'demo'

// Sign in as a visitor: the app redirects to the IdP's login form, the same one everyone sees.
async function signIn(page: Page) {
  const failed: string[] = []
  page.on('requestfailed', (r) => failed.push(`${r.url()} ${r.failure()?.errorText ?? ''}`))
  // When the IdP form does not come, retry the navigation once and say where the browser is:
  // the report of a failed night must name the page and its failed requests, not only the
  // selector (#3059: three nights of "waiting for #username"; #3995).
  const openSignIn = async () => {
    try {
      await page.goto('/')
    } catch {
      // The retry below navigates again; `failed` records what the request did.
    }
    return page.waitForSelector('#username', { timeout: 60_000 }).catch(() => null)
  }
  let form = await openSignIn()
  if (!form) form = await openSignIn()
  if (!form) {
    throw new Error(
      `no sign-in form after two navigations: at ${page.url().split('?')[0]} titled "${await page.title()}"; failed: ${failed.slice(0, 3).join('; ')}`,
    )
  }
  await page.fill('#username', SHARED_USER)
  await page.fill('#password', SHARED_PASSWORD)
  await page.click('#kc-login')
  await expect(page.getByText('Overview').first()).toBeVisible({ timeout: 60_000 })
}

test('a visitor sees the demo catalogs, can query and write, and may use notebooks and dashboards', async ({ page }) => {
  await signIn(page)

  // banner: the shell says the account is shared and its data is deleted nightly. `role="note"`
  // is the banner itself: "Public demo" also appears in the query scope chip (`SQL: Public demo`).
  await expect(page.getByRole('note')).toContainText('Public demo: everyone signs in as this account')

  // catalogs: the four demo catalogs are listed; the other catalogs of this cluster are not.
  await page.goto('/catalog')
  const catalog = page.locator('main')
  for (const name of ['bronze', 'silver', 'gold', 'playground']) {
    await expect(catalog.getByText(name, { exact: true }).first()).toBeVisible({ timeout: 30_000 })
  }
  for (const name of ['mobility', 'retail', 'shared', 'warehouse']) {
    await expect(catalog.getByText(name, { exact: true })).toHaveCount(0)
  }

  // the gold query: a real statement over the shop data answers a number.
  await page.goto('/query')
  const editor = page.getByLabel('SQL query')
  const run = async (sql: string) => {
    await editor.fill(sql)
    await page.getByRole('button', { name: /^Run/ }).click()
  }
  await run('select count(*) from gold.shop.daily_revenue')
  await expect(page.locator('tbody tr')).toHaveCount(1, { timeout: 60_000 })
  await expect(page.locator('tbody tr td').first()).toHaveText(/^\d+$/)

  // playground write: a visitor may create and read a table of their own. Dropping is an
  // administrator action since platform#1130 (`write` is data changes, not drop), so this
  // run leaves the table behind and the nightly `make demo-reset` empties `playground.scratch`.
  const table = `playground.scratch.check_${Date.now()}`
  await run(`create table ${table} as select 1 as x`)
  await expect(page.locator('tbody')).toContainText('1', { timeout: 60_000 })
  await run(`select * from ${table}`)
  await expect(page.locator('tbody')).toContainText('1', { timeout: 60_000 })

  // notebooks: a visitor may use JupyterLab (maintainer, 2026-12-03). Everyone shares one
  // server, so its state is whatever the last visitor left: the card reports one of the four
  // states and offers a way in. The run never starts or stops the shared server.
  await page.goto('/notebooks')
  const workspace = page.getByRole('region', { name: 'My workspace' })
  await expect(workspace.getByText(/^(running|starting|stopping|stopped)$/)).toBeVisible({ timeout: 30_000 })
  await expect(workspace.getByRole('link', { name: /Open JupyterLab/ })).toBeVisible()
  if (await workspace.getByText('stopped', { exact: true }).isVisible()) {
    await expect(workspace.getByRole('link', { name: 'Start' })).toHaveAttribute('href', /\/hub\/spawn$/)
  }
  await expect(page.getByRole('alert')).toHaveCount(0)

  // dashboards: a visitor may use Superset (maintainer, 2026-12-03); Nova renders the embed.
  // The cross-origin dashboard list behind the IdP is not asserted here (see stardelt-nova#787).
  await page.goto('/dashboards')
  await expect(page.locator('iframe[title="Superset"]')).toBeVisible({ timeout: 30_000 })
})

// The Agent path of #3590: a visitor asks for a dashboard, the Agent proposes one, the visitor
// approves it, and Superset renders it. The API answers are the primary assertions; the rendered
// page is checked by its title only, because Superset's chart markup is not ours.
test('the Agent builds the dashboard a visitor asks for', async ({ page, baseURL }) => {
  test.setTimeout(600_000)
  await signIn(page)

  const endpoints = await (await page.request.get('/api/model-endpoints')).json()
  const ready = endpoints.filter(
    (e: { agentWrites?: boolean; reachable?: boolean | null; toolCalling?: boolean | null; jsonOutput?: boolean | null }) =>
      e.agentWrites === true && e.reachable === true && e.toolCalling === true && e.jsonOutput === true,
  )
  if (ready.length === 0) {
    const names = endpoints
      .map((e: { name: string; message?: string | null }) => `${e.name} (${e.message ?? 'no probe message'})`)
      .join('; ')
    throw new Error(`no ready Agent-mode endpoint: ${names}`)
  }

  const title = `Agent e2e ${new Date().toISOString().slice(0, 16)}`
  const question = `Create a dashboard titled "${title}" with one line chart of daily revenue over time from gold.shop.daily_revenue.`
  let answer: any = null
  let usedEndpoint = ''
  const failures: string[] = []
  for (const endpoint of ready.slice(0, 2)) {
    const response = await page.request.post('/api/ask', {
      data: { question, mode: 'agent', endpoint: endpoint.name },
      timeout: 300_000,
    })
    expect(response.status(), `POST /api/ask as ${endpoint.name}`).toBe(200)
    const body = await response.json()
    const steps = Array.isArray(body?.pendingAction?.steps) ? body.pendingAction.steps : []
    const step = steps.find((s: { tool?: string }) => s?.tool === 'dashboard_apply')
    if (step) {
      answer = body
      usedEndpoint = endpoint.name
      break
    }
    failures.push(`${endpoint.name}: ${body?.pendingAction ? 'no dashboard_apply step' : 'no pendingAction'}`)
    console.log(`endpoint ${endpoint.name} answered without a dashboard_apply proposal; trying the next`)
  }
  expect(answer, `no endpoint proposed a dashboard: ${failures.join('; ')}`).not.toBeNull()

  const step = answer.pendingAction.steps.find((s: { tool?: string }) => s?.tool === 'dashboard_apply')
  expect(step.arguments.dashboard.title).toBe(title)
  const decision = await (
    await page.request.post(`/api/ask/actions/${answer.pendingAction.id}/approve`, { data: {} })
  ).json()
  expect(decision.status).toBe('approved')
  expect(decision.result.steps[0].status).toBe('ran')
  const detailUrl = decision.result.steps[0].detail.url
  expect(typeof detailUrl).toBe('string')

  const supersetOrigin = 'https://superset.' + new URL(baseURL!).host
  await page.goto(supersetOrigin + '/login/')
  await page.getByText('Sign in with Keycloak').click()
  if (await page.locator('#username').isVisible({ timeout: 10_000 }).catch(() => false)) {
    await page.fill('#username', SHARED_USER)
    await page.fill('#password', SHARED_PASSWORD)
    await page.click('#kc-login')
  }
  await page.waitForURL(
    (u) => u.origin === supersetOrigin && !u.pathname.startsWith('/login'),
    { timeout: 60_000 },
  )
  await page.goto(supersetOrigin + detailUrl)
  await expect(page).toHaveTitle(title, { timeout: 60_000 })
  console.log(`Agent dashboard built by endpoint ${usedEndpoint}: ${detailUrl}`)
})
