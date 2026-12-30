import { test, expect, type Page, type Route } from '@playwright/test'

// stardelt/stardelt#4225: a catalog's supervision tier is shown on the admin Catalogs page
// and the catalog overview, and an administrator can change it in the Edit dialog.

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

const ADMIN = {
  user: 'admin',
  auth_mode: 'oidc',
  demo: false,
  warehouse: 'warehouse',
  is_admin: true,
  groups: ['stardelt-admins'],
}

function adminCatalog(fields: Record<string, unknown>) {
  return {
    name: 'finance',
    displayName: null,
    description: null,
    owner: 'stardelt-finops',
    managedAccess: false,
    keyPrefix: null,
    phase: 'Ready',
    warehouseId: null,
    generation: 1,
    observedGeneration: 1,
    resourceVersion: '1',
    tags: [],
    grants: [{ group: 'stardelt-finops', verb: 'browse' }],
    conditions: [],
    supervision: 'sandbox',
    ...fields,
  }
}

async function stubAdminCatalogs(page: Page, catalogs: unknown[]) {
  await page.route('**/api/**', (route) => {
    const path = new URL(route.request().url()).pathname
    if (path === '/api/me') return json(route, ADMIN)
    if (path === '/api/admin/catalogs') return json(route, catalogs)
    if (path === '/api/catalog/catalogs') {
      return json(route, { catalogs: [], default: 'warehouse', layers: [] })
    }
    return json(route, {})
  })
}

test('admin catalogs shows each supervision tier and edits it in the dialog', async ({ page }) => {
  const catalogs = [
    adminCatalog({ name: 'finance', description: 'Revenue and billing.', supervision: 'curated' }),
    adminCatalog({ name: 'sandbox', owner: 'stardelt-analytics', supervision: 'sandbox' }),
    adminCatalog({ name: 'gold', owner: 'stardelt-finops', supervision: 'production' }),
  ]
  let putBody: unknown = null
  await page.route('**/api/**', (route) => {
    const request = route.request()
    const path = new URL(request.url()).pathname
    if (path === '/api/me') return json(route, ADMIN)
    if (path === '/api/admin/catalogs') return json(route, catalogs)
    if (path === '/api/admin/catalogs/finance/access' && request.method() === 'PUT') {
      putBody = request.postDataJSON()
      const body = putBody as { supervision: string; grants: unknown[] }
      const updated = adminCatalog({
        name: 'finance',
        description: 'Revenue and billing.',
        supervision: body.supervision,
        grants: body.grants,
        generation: 2,
        observedGeneration: 1,
      })
      return json(route, updated)
    }
    if (path === '/api/catalog/catalogs') {
      return json(route, { catalogs: [], default: 'warehouse', layers: [] })
    }
    return json(route, {})
  })

  await page.goto('/admin/catalogs')
  const table = page.getByRole('table', { name: 'All catalogs' })
  const finance = table.locator('tbody tr').filter({ hasText: 'finance' })
  const sandbox = table.locator('tbody tr').filter({ hasText: 'sandbox' })
  const gold = table.locator('tbody tr').filter({ hasText: 'gold' })
  await expect(finance.getByText('Curated', { exact: true })).toBeVisible()
  await expect(sandbox.getByText('Sandbox', { exact: true })).toBeVisible()
  await expect(gold.getByText('Production', { exact: true })).toBeVisible()
  await expect(finance.getByText('Curated', { exact: true })).toHaveAttribute(
    'title',
    'Supervision: Pipelines and agents default to proposals.',
  )

  await page.getByRole('button', { name: 'Edit permissions for finance' }).click()
  const dialog = page.getByRole('dialog')
  const supervision = dialog.getByRole('combobox', { name: 'Supervision' })
  await expect(supervision).toContainText('Curated')
  await expect(dialog.getByText('Pipelines and agents default to proposals.')).toBeVisible()

  await supervision.click()
  await page.getByRole('option', { name: 'Production', exact: true }).click()
  await expect(supervision).toContainText('Production')
  await expect(
    dialog.getByText(
      'Destructive or schema-breaking changes need a proposal approved by an administrator or the catalog owner.',
    ),
  ).toBeVisible()

  await dialog.getByRole('button', { name: 'Save' }).click()
  await expect(dialog).toBeHidden()
  expect(putBody).toEqual({
    resourceVersion: '1',
    owner: 'stardelt-finops',
    managedAccess: false,
    grants: [{ group: 'stardelt-finops', verb: 'browse' }],
    tags: [],
    supervision: 'production',
  })
  await expect(finance.getByText('Production', { exact: true })).toBeVisible()
})

test('catalog overview shows the supervision badge', async ({ page }) => {
  await page.route('**/api/**', (route) => {
    const path = new URL(route.request().url()).pathname
    if (path === '/api/me') return json(route, ADMIN)
    if (path === '/api/catalog/catalogs') {
      return json(route, {
        catalogs: [
          {
            name: 'gold',
            id: '1',
            source: 'internal',
            canWrite: true,
            supervision: 'production',
            owner: 'stardelt-finops',
            description: 'The production lakehouse.',
            grants: [],
            tags: [],
          },
        ],
        default: 'gold',
        layers: [],
      })
    }
    if (path === '/api/catalog/namespaces') return json(route, { namespaces: [] })
    if (path === '/api/evals') return json(route, [])
    return json(route, {})
  })

  await page.goto('/catalog?catalog=gold')
  const heading = page.getByRole('heading', { level: 1 })
  await expect(heading.getByText('Production', { exact: true })).toBeVisible()
  await expect(heading.getByText('Production', { exact: true })).toHaveAttribute(
    'title',
    /Destructive or schema-breaking changes need a proposal/,
  )
})

test('admin catalogs defaults an older row without supervision to sandbox', async ({ page }) => {
  const legacy = adminCatalog({ name: 'warehouse', owner: 'stardelt-analytics' })
  delete (legacy as { supervision?: unknown }).supervision
  let putBody: unknown = null
  await page.route('**/api/**', (route) => {
    const request = route.request()
    const path = new URL(request.url()).pathname
    if (path === '/api/me') return json(route, ADMIN)
    if (path === '/api/admin/catalogs') return json(route, [legacy])
    if (path === '/api/admin/catalogs/warehouse/access' && request.method() === 'PUT') {
      putBody = request.postDataJSON()
      return json(route, adminCatalog({ name: 'warehouse', owner: 'stardelt-analytics', supervision: 'sandbox', generation: 2, observedGeneration: 1 }))
    }
    if (path === '/api/catalog/catalogs') {
      return json(route, { catalogs: [], default: 'warehouse', layers: [] })
    }
    return json(route, {})
  })

  await page.goto('/admin/catalogs')
  const table = page.getByRole('table', { name: 'All catalogs' })
  await expect(table.getByText('Sandbox', { exact: true })).toHaveCount(0)
  await page.getByRole('button', { name: 'Edit permissions for warehouse' }).click()
  const dialog = page.getByRole('dialog')
  await expect(dialog.getByRole('combobox', { name: 'Supervision' })).toContainText('Sandbox')
  await dialog.getByRole('button', { name: 'Save' }).click()
  await expect(dialog).toBeHidden()
  expect((putBody as { supervision?: string }).supervision).toBe('sandbox')
})
