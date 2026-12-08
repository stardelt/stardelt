import { test, expect, type Route } from '@playwright/test'

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

// A person who cannot see `warehouse` opens /query with no ?catalog=: the sample names the
// catalog the API lists as `default`, not the historical `warehouse` (#3105).
test('the first sample names the default catalog, so the first Run finds its table', async ({ page }) => {
  await page.route('**/api/**', (route) => {
    const path = new URL(route.request().url()).pathname
    if (path === '/api/me') {
      return json(route, { user: 'demo', auth_mode: 'oidc', demo: false, warehouse: 'warehouse', is_admin: false, groups: ['visitors'] })
    }
    if (path === '/api/catalog/catalogs') {
      return json(route, { catalogs: [{ name: 'bronze', id: '1' }], default: 'bronze' })
    }
    if (path === '/api/catalog/namespaces') return json(route, { namespaces: [['public_db']] })
    if (path === '/api/catalog/namespaces/public_db/tables') {
      return json(route, { identifiers: [{ namespace: ['public_db'], name: 'rnacentral_databases' }] })
    }
    if (path === '/api/saved-queries' || path === '/api/warehouses') return json(route, [])
    return json(route, {})
  })
  await page.goto('/query')
  await expect(page.getByLabel('SQL query')).toHaveValue('SELECT * FROM bronze.public_db.rnacentral_databases LIMIT 100')
})
