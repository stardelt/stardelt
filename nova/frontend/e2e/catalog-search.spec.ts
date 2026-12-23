import { test, expect, type Route } from '@playwright/test'

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

const MATCH = { catalog: 'bronze', namespace: 'fleet_de3', table: 'fleet_de3_orders' }

async function stubSearch(page: import('@playwright/test').Page) {
  await page.route('**/api/**', (r) => {
    const url = new URL(r.request().url())
    const path = url.pathname
    const catalog = url.searchParams.get('catalog')

    if (path === '/api/me') {
      return json(r, { user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse', is_admin: false, groups: ['analytics'] })
    }
    if (path === '/api/catalog/catalogs') {
      return json(r, { catalogs: [{ name: 'warehouse', id: '1', canWrite: false, grants: [] }, { name: 'bronze', id: '2', layer: 'bronze', canWrite: false, grants: [] }], default: 'warehouse' })
    }
    if (path === '/api/catalog/namespaces') {
      if (catalog === 'warehouse') return json(r, { namespaces: [['sales']] })
      if (catalog === 'bronze') return json(r, { namespaces: [['fleet_de3']] })
      return json(r, { namespaces: [] })
    }
    if (path === '/api/catalog/namespaces/sales/tables') {
      return json(r, { identifiers: [{ namespace: ['sales'], name: 'orders' }] })
    }
    if (path === '/api/catalog/namespaces/fleet_de3/tables') {
      return json(r, { identifiers: [{ namespace: ['fleet_de3'], name: 'fleet_de3_orders' }] })
    }
    if (path === '/api/catalog/search') {
      const q = url.searchParams.get('q') ?? ''
      if (q === 'fleet_de3_orders' && catalog === 'bronze') {
        return json(r, { query: q, matches: [MATCH], truncated: false })
      }
      return json(r, { query: q, matches: [], truncated: false })
    }
    if (path === '/api/catalog/tables/fleet_de3/fleet_de3_orders') {
      return json(r, {
        'metadata-location': '',
        metadata: { 'table-uuid': 'u', location: '', 'last-updated-ms': 0, schemas: [], 'partition-specs': [] },
      })
    }
    if (path === '/api/catalog/tables/fleet_de3/fleet_de3_orders/documentation') {
      return json(r, { description: null, tags: [], owner: null, domain: null, columns: [], canEdit: false, editRule: '', canRollback: false, rollbackRule: '' })
    }
    if (path === '/api/catalog/tables/fleet_de3/fleet_de3_orders/history') {
      return json(r, { snapshots: [], columns: [], rows: [] })
    }
    if (path === '/api/query') {
      return json(r, { columns: [], rows: [], row_count: 0 })
    }
    return json(r, {})
  })
}

test('catalog search shows matching tables and opens one', async ({ page }) => {
  await stubSearch(page)

  await page.goto('/catalog?q=fleet_de3_orders')
  const link = page.getByRole('link', { name: 'fleet_de3_orders' })
  await expect(link).toBeVisible()
  await expect(link).toHaveAttribute('href', '/catalog?catalog=bronze&ns=fleet_de3&tbl=fleet_de3_orders')

  await link.click()
  await expect(page).toHaveURL(/\/catalog\?catalog=bronze&ns=fleet_de3&tbl=fleet_de3_orders/)
  await expect(page.getByRole('heading', { name: 'fleet_de3_orders' })).toBeVisible()

  await page.goto('/catalog?q=zzzznothing')
  await expect(page.getByText('No table matches “zzzznothing”')).toBeVisible()
})

test('catalog search does not scroll the page horizontally at 360 px', async ({ page }) => {
  await page.setViewportSize({ width: 360, height: 740 })
  await stubSearch(page)

  await page.goto('/catalog?q=fleet_de3_orders')
  await expect(page.getByRole('link', { name: 'fleet_de3_orders' })).toBeVisible()
  const scrolls = await page.evaluate(() => document.documentElement.scrollWidth > window.innerWidth)
  expect(scrolls).toBe(false)
})
