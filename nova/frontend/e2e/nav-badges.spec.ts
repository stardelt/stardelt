import { test, expect, type Page, type Route } from '@playwright/test'

// The proposals badge (#3093): the Workflows row and the Proposals tab say how many proposals
// wait for the person's decision, from one `GET /api/proposals/count`.

const json = (route: Route, body: unknown) =>
  route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(body) })

const ME = { user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse', is_admin: false, groups: ['analytics'] }

async function stub(page: Page, count: unknown) {
  await page.route('**/api/**', (route) => {
    const path = new URL(route.request().url()).pathname
    if (path === '/api/me') return json(route, ME)
    if (path === '/api/proposals/count') return json(route, count)
    if (path === '/api/pipelines') return json(route, { pipelines: [] })
    return json(route, [])
  })
}

test('the Workflows row and the Proposals tab carry the count', async ({ page }) => {
  await stub(page, { review: 2, capped: false })
  await page.goto('/pipelines')
  const row = page.locator('#primary-nav').getByRole('link', { name: /^Workflows/ })
  await expect(row).toContainText('2')
  await expect(row).toHaveAccessibleName('Workflows (2 waiting for you)')
  const tab = page.getByRole('navigation', { name: 'Workflows pages' }).getByRole('link', { name: /^Proposals/ })
  await expect(tab).toHaveAccessibleName('Proposals (2 waiting for you)')
  // Only the section that holds the tab carries the number.
  await expect(page.locator('#primary-nav').getByRole('link', { name: 'Data', exact: true })).toHaveAccessibleName('Data')
})

test('a capped count reads 20+, and zero or a failed read shows nothing', async ({ page }) => {
  await stub(page, { review: 20, capped: true })
  await page.goto('/')
  await expect(page.locator('#primary-nav').getByRole('link', { name: /^Workflows/ })).toHaveAccessibleName('Workflows (20+ waiting for you)')
  await page.unrouteAll()
  await stub(page, { review: 0, capped: false })
  await page.reload()
  await expect(page.locator('#primary-nav').getByRole('link', { name: /^Workflows/ })).toHaveAccessibleName('Workflows')
  await page.unrouteAll()
  await stub(page, { error: 'the scheduler did not answer' })
  await page.reload()
  await expect(page.locator('#primary-nav').getByRole('link', { name: /^Workflows/ })).toHaveAccessibleName('Workflows')
})
