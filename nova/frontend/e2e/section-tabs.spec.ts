import { test, expect, type Page, type Route } from '@playwright/test'

// The section tab strip (stardelt/stardelt#2880 slice 2): route links with aria-current.
const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

const ADMIN = { user: 'bob', auth_mode: 'oidc', demo: false, warehouse: 'warehouse', is_admin: true, groups: ['admins'] }
const MEMBER = { user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse', is_admin: false, groups: ['analysts'] }

async function stub(page: Page, me: unknown) {
  await page.route('**/api/**', (route) => {
    const path = new URL(route.request().url()).pathname
    if (path === '/api/me') return json(route, me)
    if (path === '/api/settings') return json(route, {})
    if (path === '/api/ask/runs') return json(route, { runs: [] })
    return json(route, [])
  })
}

test('an admin page shows the Admin tabs as links and marks the current one', async ({ page }) => {
  await stub(page, ADMIN)
  await page.goto('/admin/models')
  const tabs = page.getByRole('navigation', { name: 'Admin pages' })
  await expect(tabs.getByRole('link')).toHaveText(['Platform', 'Catalogs', 'Models', 'Evals', 'Agent calls', 'Agent tools', 'Deployments', 'Settings'])
  await expect(tabs.getByRole('link', { name: 'Models' })).toHaveAttribute('aria-current', 'page')
  await expect(tabs.getByRole('link', { name: 'Catalogs' })).not.toHaveAttribute('aria-current', 'page')
  // Links, not a tablist: the strip has no tab role.
  await expect(tabs.getByRole('tab')).toHaveCount(0)
  await tabs.getByRole('link', { name: 'Deployments' }).click()
  await expect(page).toHaveURL(/\/deployments$/)
  await expect(tabs.getByRole('link', { name: 'Deployments' })).toHaveAttribute('aria-current', 'page')
})

test('a page below a tab keeps that tab current', async ({ page }) => {
  await stub(page, ADMIN)
  await page.goto('/deployments/42')
  const tabs = page.getByRole('navigation', { name: 'Admin pages' })
  await expect(tabs.getByRole('link', { name: 'Deployments' })).toHaveAttribute('aria-current', 'page')
})

test('a member sees no Admin tabs, also on the admin page a member may open', async ({ page }) => {
  await stub(page, MEMBER)
  await page.goto('/deployments')
  await expect(page.getByRole('navigation', { name: 'Admin pages' })).toHaveCount(0)
})

test('the Admin tabs end with the identity provider user console, in a new tab', async ({ page }) => {
  await stub(page, { ...ADMIN, admin_console_url: 'https://id.example.com/admin/stardelt/console/' })
  await page.goto('/platform')
  const users = page.getByRole('navigation', { name: 'Admin pages' }).getByRole('link', { name: 'Users' })
  await expect(users).toHaveAttribute('href', 'https://id.example.com/admin/stardelt/console/')
  await expect(users).toHaveAttribute('target', '_blank')
  await expect(page.locator('#primary-nav').getByRole('link', { name: 'Users' })).toHaveCount(0)
})

test('a section with one page shows no strip', async ({ page }) => {
  await stub(page, MEMBER)
  for (const path of ['/', '/dashboards']) {
    await page.goto(path)
    await expect(page.locator('main nav[aria-label$=" pages"]')).toHaveCount(0)
  }
})

test('the Data strip lists its six pages and marks the current one', async ({ page }) => {
  await stub(page, MEMBER)
  await page.goto('/volumes')
  const tabs = page.getByRole('navigation', { name: 'Data pages' })
  await expect(tabs.getByRole('link')).toHaveText(['Catalog', 'Volumes', 'Shares', 'Lineage', 'Data products', 'Load & transfer'])
  await expect(tabs.getByRole('link', { name: 'Volumes' })).toHaveAttribute('aria-current', 'page')
  await expect(page.locator('#primary-nav').getByRole('link', { name: 'Data', exact: true })).toHaveAttribute('aria-current', 'page')
})

test('a page below a tab keeps its section row and its tab current', async ({ page }) => {
  await stub(page, MEMBER)
  await page.goto('/pipelines/stardelt/shop')
  await expect(page.locator('#primary-nav').getByRole('link', { name: 'Workflows' })).toHaveAttribute('aria-current', 'page')
  await expect(page.getByRole('navigation', { name: 'Workflows pages' }).getByRole('link', { name: 'Pipelines' }))
    .toHaveAttribute('aria-current', 'page')
})

test('the Agent section lists Chat and Jobs, marks the current one and does not scroll', async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 800 })
  await stub(page, MEMBER)
  await page.goto('/')
  await page.locator('#primary-nav').getByRole('link', { name: 'Agent', exact: true }).click()
  await expect(page).toHaveURL(/\/agent$/)
  const tabs = page.getByRole('navigation', { name: 'Agent pages' })
  await expect(tabs.getByRole('link')).toHaveText(['Chat', 'Jobs'])
  await expect(tabs.getByRole('link', { name: 'Chat' })).toHaveAttribute('aria-current', 'page')
  await expect(tabs.getByRole('link', { name: 'Jobs' })).not.toHaveAttribute('aria-current', 'page')

  const overflow = await page.locator('main').evaluate((el) => el.scrollHeight - el.clientHeight)
  expect(overflow).toBeLessThanOrEqual(1)

  await tabs.getByRole('link', { name: 'Jobs' }).click()
  await expect(page).toHaveURL(/\/agent\/jobs$/)
  await expect(tabs.getByRole('link', { name: 'Jobs' })).toHaveAttribute('aria-current', 'page')
  await expect(tabs.getByRole('link', { name: 'Chat' })).not.toHaveAttribute('aria-current', 'page')
})

test('an admin visiting /evals sees it current under Admin pages', async ({ page }) => {
  await stub(page, ADMIN)
  await page.goto('/evals')
  const tabs = page.getByRole('navigation', { name: 'Admin pages' })
  await expect(tabs.getByRole('link', { name: 'Evals' })).toHaveAttribute('aria-current', 'page')
})

test('the Workspace and Admin rows sit at the bottom of the sidebar', async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 800 })
  await stub(page, ADMIN)
  await page.goto('/')
  const nav = page.locator('#primary-nav nav')
  const agent = (await nav.getByRole('link', { name: 'Agent', exact: true }).boundingBox())!
  const workspace = (await nav.getByRole('link', { name: 'Workspace' }).boundingBox())!
  // The bottom block is pushed down to the footer, far below the last top row.
  expect(workspace.y - (agent.y + agent.height)).toBeGreaterThan(100)
})