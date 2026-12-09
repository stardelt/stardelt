import { test, expect } from '@playwright/test'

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

test('a visitor sees the demo catalogs, can query and write, and may use notebooks and dashboards', async ({ page }) => {
  // Sign in as a visitor: the app redirects to the IdP's login form, the same one everyone sees.
  await page.goto('/')
  // When the IdP form does not come, say where the browser is: the report of a failed night
  // must name the page, not only the selector (#3059: three nights of "waiting for #username").
  try {
    await page.waitForSelector('#username', { timeout: 60_000 })
  } catch {
    throw new Error(`no sign-in form after 60 s: at ${page.url().split('?')[0]} titled "${await page.title()}"`)
  }
  await page.fill('#username', SHARED_USER)
  await page.fill('#password', SHARED_PASSWORD)
  await page.click('#kc-login')
  await expect(page.getByText('Overview').first()).toBeVisible({ timeout: 60_000 })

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
