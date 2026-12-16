import { expect, test, type Page, type Route } from '@playwright/test'

// The SQL section's landmarks (stardelt/stardelt#3109, fleet ui2): the editor's two side panes
// are named complementary landmarks, and the query log's refresh indicator is a status in words.

const json = (route: Route, body: unknown) =>
  route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(body) })

async function stub(page: Page) {
  await page.route('**/api/**', (route) => {
    const path = new URL(route.request().url()).pathname
    if (path === '/api/me') {
      return json(route, { user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse', is_admin: false, groups: ['analytics'] })
    }
    if (path === '/api/settings') return json(route, {})
    if (path === '/api/catalog/catalogs') {
      return json(route, { catalogs: [{ name: 'warehouse', id: '1', canWrite: false, grants: [] }], default: 'warehouse' })
    }
    if (path === '/api/catalog/namespaces') return json(route, { namespaces: [['sales']] })
    if (path === '/api/query-log') return json(route, { items: [], nextCursor: null })
    // A list is what a collection endpoint answers (the visual suite's stub does the same).
    return json(route, [])
  })
}

test('the SQL editor names its Tables and Queries panes, open or collapsed', async ({ page }) => {
  await stub(page)
  await page.setViewportSize({ width: 1440, height: 900 })
  await page.goto('/query')
  await expect(page.getByRole('complementary', { name: 'Tables' })).toBeVisible()
  await expect(page.getByRole('complementary', { name: 'Queries' })).toBeVisible()

  await page.getByRole('button', { name: 'Collapse Tables' }).click()
  await expect(page.getByRole('complementary', { name: 'Tables' }).getByRole('button', { name: 'Show Tables' })).toBeVisible()
})

test('the query log says in words that it refreshes, as a status', async ({ page }) => {
  await stub(page)
  await page.goto('/queries')
  await expect(page.getByRole('status').filter({ hasText: 'Refreshes on its own' })).toBeVisible()
  await expect(page.getByText('live', { exact: true })).toHaveCount(0)
})
