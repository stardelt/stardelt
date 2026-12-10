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
    return json(route, [])
  })
}

test('an admin page shows the Admin tabs as links and marks the current one', async ({ page }) => {
  await stub(page, ADMIN)
  await page.goto('/admin/models')
  const tabs = page.getByRole('navigation', { name: 'Admin pages' })
  await expect(tabs.getByRole('link')).toHaveText(['Platform', 'Catalogs', 'Models', 'Agent calls', 'Deployments', 'Settings'])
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

test('a section that has not moved yet shows no strip', async ({ page }) => {
  await stub(page, ADMIN)
  await page.goto('/queries')
  await expect(page.locator('main nav[aria-label$=" pages"]')).toHaveCount(0)
})

test('the Admin tabs end with the identity provider user console, in a new tab', async ({ page }) => {
  await stub(page, { ...ADMIN, admin_console_url: 'https://id.example.com/admin/stardelt/console/' })
  await page.goto('/platform')
  const users = page.getByRole('navigation', { name: 'Admin pages' }).getByRole('link', { name: 'Users' })
  await expect(users).toHaveAttribute('href', 'https://id.example.com/admin/stardelt/console/')
  await expect(users).toHaveAttribute('target', '_blank')
  await expect(page.locator('#primary-nav').getByRole('link', { name: 'Users' })).toHaveCount(0)
})