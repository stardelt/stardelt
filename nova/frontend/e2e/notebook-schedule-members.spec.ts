import { test, expect, type Page, type Route } from '@playwright/test'

// A notebook shared with a viewer is read, not scheduled (#3108): the schedule runs as the
// notebook group's pipeline principal, which only a member of that group (or an administrator)
// may use. The page says so instead of "no pipeline principal" and a dialog that dead-ends.

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

const NAME = 'shop-report.ipynb'
/** The notebook's API base and page; built from NAME so the path is written once. */
const API = `/api/notebooks/demo/${NAME}`
const PAGE = `/notebooks/demo/${NAME}`
const VERSION = '4f9c2a1b7e6d5c4b3a29180706050403020100ffaa'
const ROW = {
  group: 'demo', name: NAME, objectVersion: VERSION, parameters: [],
  sha256: 'aaaaaaaaaaaabbbb', size: 2048, uploadedAt: '2026-12-01T08:00:00Z', uploadedBy: 'alice',
}

async function stub(page: Page, groups: string[]) {
  await page.route('**/api/**', (route) => {
    const path = new URL(route.request().url()).pathname
    if (path === '/api/me') {
      return json(route, { user: 'demo', auth_mode: 'oidc', demo: false, warehouse: 'warehouse', is_admin: false, groups })
    }
    if (path === '/api/notebooks') return json(route, [ROW])
    // The principals answer lists only the caller's own groups.
    if (path === '/api/pipelines/principals') {
      return json(route, { groups: groups.map((group) => ({ group, principal: `pipeline-${group}`, ready: true, message: null })) })
    }
    if (path === `${API}/versions`) {
      return json(route, [{ objectVersion: VERSION, size: 2048, uploadedAt: '2026-12-01T08:00:00Z', uploadedBy: 'alice', sha256: 'aaaaaaaaaaaabbbb' }])
    }
    if (path === `${API}/parameters`) return json(route, { parameters: [], objectVersion: VERSION })
    if (path === `${API}/content`) return json(route, { cells: [], metadata: {} })
    if (path === `${API}/usage`) return json(route, { schedules: [] })
    if (path === '/api/runs') return json(route, { runs: [], groups: [] })
    if (path === '/api/pipelines') return json(route, { pipelines: [] })
    return json(route, [])
  })
}

test('a viewer sees who may schedule a shared notebook, and its Schedule is off', async ({ page }) => {
  await stub(page, ['visitors'])
  await page.goto('/notebooks')
  await expect(page.getByText('Only members of demo schedule this notebook.')).toBeVisible()
  await expect(page.getByText('This group has no pipeline principal yet.')).toHaveCount(0)
  await expect(page.getByRole('button', { name: 'Schedule shop-report.ipynb in demo' })).toBeDisabled()
})

test('a member of the group may schedule it', async ({ page }) => {
  await stub(page, ['demo'])
  await page.goto('/notebooks')
  await expect(page.getByText('Only members of demo schedule this notebook.')).toHaveCount(0)
  await expect(page.getByRole('button', { name: 'Schedule shop-report.ipynb in demo' })).toBeEnabled()
})

test('on the notebook page a viewer gets the same sentence instead of a dialog that dead-ends', async ({ page }) => {
  await stub(page, ['visitors'])
  await page.goto(PAGE)
  const schedule = page.getByRole('button', { name: 'Schedule latest' })
  await expect(schedule).toBeDisabled()
  await expect(schedule).toHaveAccessibleDescription("Only members of demo schedule this notebook: its runs use that group's pipeline principal.")
})
