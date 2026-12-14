import { expect, test, type Route } from '@playwright/test'

// `/data` reaches "How it works" from its h1 without a skipped level (stardelt/stardelt#3485,
// fleet ui3): the aside label is the page's h2, never an h3.

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

test('How it works is an h2, so the heading order skips no level', async ({ page }) => {
  await page.route('**/api/**', (route) => {
    const path = new URL(route.request().url()).pathname
    if (path === '/api/me') {
      return json(route, { user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse', is_admin: false, groups: ['analytics'] })
    }
    if (path === '/api/catalog/catalogs') {
      return json(route, { catalogs: [{ name: 'warehouse', id: '1', canWrite: true, grants: [] }], default: 'warehouse' })
    }
    return json(route, {})
  })
  await page.goto('/data')

  await expect(page.getByRole('heading', { level: 1, name: 'Load & transfer' })).toBeVisible()
  // Before #3485 this element was an h3: level 2 was skipped.
  await expect(page.getByRole('heading', { level: 2, name: 'How it works' })).toBeVisible()
  await expect(page.getByRole('heading', { level: 3, name: 'How it works' })).toHaveCount(0)
})

test('What this does on the Transfer table tab is an h2 as well (#3504)', async ({ page }) => {
  await page.route('**/api/**', (route) => {
    const path = new URL(route.request().url()).pathname
    if (path === '/api/me') {
      return json(route, { user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse', is_admin: false, groups: ['analytics'] })
    }
    if (path === '/api/catalog/catalogs') {
      return json(route, { catalogs: [{ name: 'warehouse', id: '1', canWrite: true, grants: [] }], default: 'warehouse' })
    }
    return json(route, {})
  })
  await page.goto('/data')
  await page.getByRole('button', { name: 'Transfer table' }).click()

  await expect(page.getByRole('heading', { level: 1, name: 'Load & transfer' })).toBeVisible()
  // Before #3504 this element was an h3: level 2 was skipped on this tab too.
  await expect(page.getByRole('heading', { level: 2, name: 'What this does' })).toBeVisible()
  await expect(page.getByRole('heading', { level: 3, name: 'What this does' })).toHaveCount(0)
})
