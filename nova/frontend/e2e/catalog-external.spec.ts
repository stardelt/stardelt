import { test, expect, type Page, type Route } from '@playwright/test'

// stardelt/stardelt#4136 (operator#71 slice 3): an external read-only catalog says so
// wherever it appears, and every write control is gone or locked — even for an
// administrator, who otherwise may change everything.

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

const ADMIN = {
  user: 'admin',
  auth_mode: 'oidc',
  demo: false,
  warehouse: 'prod_iceberg',
  is_admin: true,
  groups: ['stardelt-admins'],
}

const EXTERNAL = {
  name: 'prod_iceberg',
  id: '',
  source: 'external',
  external: { readOnly: true, environment: 'production' },
  canWrite: true,
  owner: 'stardelt-data',
  description: 'The production lakehouse, read through the remote catalog.',
  grants: [
    { group: 'stardelt-analysts', verb: 'browse' },
    { group: 'stardelt-analysts', verb: 'select' },
    { group: 'stardelt-analysts', verb: 'write' },
  ],
  tags: [],
}

const INTERNAL = {
  name: 'warehouse',
  id: '1',
  source: 'internal',
  canWrite: true,
  owner: null,
  description: null,
  grants: [],
  tags: [],
}

const FIELDS = [
  { id: 1, name: 'id', required: true, type: 'long' },
  { id: 2, name: 'note', required: false, type: 'string' },
]

async function stubCatalog(page: Page, catalogs: unknown[]) {
  await page.route('**/api/**', (r) => {
    const path = new URL(r.request().url()).pathname

    if (path === '/api/me') return json(r, ADMIN)
    if (path === '/api/catalog/catalogs') {
      return json(r, { catalogs, default: 'prod_iceberg', layers: [] })
    }
    if (path === '/api/catalog/namespaces') return json(r, { namespaces: [['sales']] })
    if (path === '/api/catalog/namespaces/sales/tables') {
      return json(r, { identifiers: [{ namespace: ['sales'], name: 'orders' }] })
    }
    if (path.startsWith('/api/catalog/tables/')) {
      if (path.endsWith('/documentation')) {
        return json(r, {
          description: null,
          tags: [],
          owner: 'analytics',
          domain: null,
          columns: [],
          canEdit: true,
          editRule: '',
          canRollback: true,
          rollbackRule: '',
        })
      }
      if (path.endsWith('/history')) {
        return json(r, {
          snapshots: [{ 'snapshot-id': '101', committed_at: '2026-12-01T00:00:00Z', operation: 'append' }],
          columns: [
            { name: 'committed_at' },
            { name: 'snapshot_id' },
            { name: 'operation' },
            { name: 'summary' },
          ],
          rows: [['2026-12-01T00:00:00Z', '101', 'append', { 'total-records': '5' }]],
        })
      }
      return json(r, {
        'metadata-location': '',
        metadata: {
          'table-uuid': 'u',
          location: 's3://prod/sales/orders',
          'last-updated-ms': 0,
          'current-schema-id': 0,
          schemas: [{ 'schema-id': 0, type: 'struct', fields: FIELDS }],
          'partition-specs': [],
        },
      })
    }
    if (path === '/api/query') return json(r, { columns: [], rows: [], row_count: 0 })
    if (path === '/api/lineage') {
      return json(r, {
        nodes: [],
        edges: [],
        jobs: [],
        impact: { downstream: 0, upstream: 0, downstreamJobs: 0 },
      })
    }
    return json(r, {})
  })
}

test('admin catalogs marks an external catalog and locks write and create grants', async ({ page }) => {
  await page.route('**/api/**', (r) => {
    const path = new URL(r.request().url()).pathname
    if (path === '/api/me') return json(r, ADMIN)
    if (path === '/api/admin/catalogs') {
      return json(r, [
        {
          name: 'prod_iceberg',
          source: 'external',
          external: { connectionRef: 'prod-rest', readOnly: true, environment: 'production' },
          displayName: 'Production lakehouse',
          description: null,
          owner: 'stardelt-data',
          managedAccess: false,
          keyPrefix: null,
          phase: 'Ready',
          warehouseId: null,
          generation: 1,
          observedGeneration: 1,
          resourceVersion: '1',
          tags: [],
          grants: [
            { group: 'stardelt-analysts', verb: 'browse' },
            { group: 'stardelt-analysts', verb: 'select' },
            { group: 'stardelt-analysts', verb: 'write' },
          ],
          conditions: [],
        },
      ])
    }
    if (path === '/api/catalog/catalogs') {
      return json(r, { catalogs: [], default: '', layers: [] })
    }
    return json(r, {})
  })

  await page.goto('/admin/catalogs')

  const row = page.getByRole('table', { name: 'All catalogs' }).locator('tbody tr').filter({ hasText: 'prod_iceberg' })
  const badge = row.getByTitle('An external catalog is read-only, even for administrators')
  await expect(badge).toBeVisible()
  await expect(badge).toContainText('External')
  await expect(badge).toContainText('production')

  await page.getByRole('button', { name: 'Edit permissions for prod_iceberg' }).click()
  const dialog = page.getByRole('dialog')
  await expect(dialog).toBeVisible()
  await expect(
    dialog.getByText('This catalog is external and read-only: write and create cannot be granted.'),
  ).toBeVisible()

  // Write and create are disabled for every group row, including a newly added one.
  await dialog.getByLabel('Add group').fill('stardelt-qa')
  await dialog.getByRole('button', { name: 'Add group' }).click()
  for (const group of ['stardelt-analysts', 'stardelt-qa']) {
    await expect(dialog.getByRole('checkbox', { name: `browse for ${group}` })).toBeEnabled()
    await expect(dialog.getByRole('checkbox', { name: `select for ${group}` })).toBeEnabled()
    await expect(dialog.getByRole('checkbox', { name: `write for ${group}` })).toBeDisabled()
    await expect(dialog.getByRole('checkbox', { name: `create for ${group}` })).toBeDisabled()
    await expect(dialog.getByRole('checkbox', { name: `write for ${group}` })).not.toBeChecked()
  }
  // The write grant the resource declared is not shown as granted.
  await expect(dialog.getByText('read-only catalog')).toHaveCount(4)
})

test('external catalog explorer hides write affordances even for an administrator', async ({ page }) => {
  await stubCatalog(page, [EXTERNAL, INTERNAL])
  await page.goto('/catalog?catalog=prod_iceberg')

  const tree = page.getByRole('list', { name: 'Catalogs' })
  const catalogRow = tree.getByRole('button', { name: /prod_iceberg/ })
  await expect(catalogRow).toContainText('External')
  await expect(catalogRow).toContainText('production')

  // The catalog overview says it is read-only and offers no write path, although the
  // API row says `canWrite: true` — external wins.
  await expect(page.getByRole('heading', { level: 1, name: /prod_iceberg/ })).toContainText('External')
  await expect(
    page.getByText('This catalog is external and read-only: writes are refused even for administrators.'),
  ).toBeVisible()
  await expect(page.getByRole('link', { name: 'Load data' })).toHaveCount(0)
  await expect(page.getByRole('button', { name: 'Load sample data' })).toHaveCount(0)
  await expect(page.getByText('Write', { exact: true })).toHaveCount(0)
  await expect(page.getByText('Last maintenance', { exact: true })).toHaveCount(0)
  await expect(page.getByText('Read only', { exact: true })).toBeVisible()

  // The schema page has no Load data link either.
  await page.goto('/catalog?catalog=prod_iceberg&ns=sales')
  await expect(page.getByRole('heading', { name: 'sales' })).toBeVisible()
  await expect(page.getByRole('link', { name: 'Load data' })).toHaveCount(0)

  // The table page has no Load data link, and History has no Roll back even though the
  // documentation says `canRollback: true` and the caller is an administrator.
  await page.goto('/catalog?catalog=prod_iceberg&ns=sales&tbl=orders&tab=history')
  await expect(page.getByRole('heading', { level: 1, name: /orders/ })).toContainText('External')
  await expect(page.getByRole('link', { name: 'Load data' })).toHaveCount(0)
  await expect(page.getByRole('tab', { name: 'History' })).toHaveAttribute('aria-selected', 'true')
  await expect(page.getByRole('button', { name: 'Preview' })).toBeVisible()
  await expect(page.getByRole('button', { name: 'Roll back…' })).toHaveCount(0)
})

test('load and transfer offer no external catalog', async ({ page }) => {
  await stubCatalog(page, [EXTERNAL, INTERNAL])

  await page.goto('/data')
  const load = page.getByLabel('Catalog')
  await expect(load.locator('option')).toHaveText(['Default (first writable)', 'warehouse'])
  await expect(load.locator('option', { hasText: 'prod_iceberg' })).toHaveCount(0)

  await page.goto('/data?tab=transfer')
  const transfer = page.getByLabel('Catalog')
  await expect(transfer.locator('option')).toHaveText(['Default (first writable)', 'warehouse'])
  await expect(transfer.locator('option', { hasText: 'prod_iceberg' })).toHaveCount(0)
})
