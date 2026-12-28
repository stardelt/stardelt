import { test, expect, type Page, type Route } from '@playwright/test'

// stardelt/stardelt#126 slice 1: an owner group grants or revokes browse/select on its
// catalog, while stardelt-admins, the owner group's own row and write/create/manage stay
// with the platform administrators. A managed or GitOps-owned catalog says why it cannot
// be edited here.

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

const me = (overrides: Record<string, unknown> = {}) => ({
  user: 'alice',
  auth_mode: 'oidc',
  demo: false,
  warehouse: 'finance',
  is_admin: false,
  groups: ['/org/stardelt-finops'],
  sub: 'alice',
  ...overrides,
})

function catalog(overrides: Record<string, unknown> = {}) {
  return {
    name: 'finance',
    id: '1',
    source: 'internal',
    canWrite: false,
    managedAccess: false,
    resourceVersion: '4211',
    owner: 'stardelt-finops',
    description: 'The finance lakehouse.',
    grants: [
      { group: 'stardelt-finops', verb: 'browse' },
      { group: 'stardelt-admins', verb: 'browse' },
      { group: 'data-eng', verb: 'write' },
      { group: 'analytics', verb: 'select' },
    ],
    tags: [],
    ...overrides,
  }
}

async function stubCatalogPage(page: Page, row: ReturnType<typeof catalog>, who = me()) {
  await page.route('**/api/**', (route) => {
    const path = new URL(route.request().url()).pathname
    if (path === '/api/me') return json(route, who)
    if (path === '/api/catalog/catalogs') {
      return json(route, { catalogs: [row], default: row.name, layers: [] })
    }
    if (path === '/api/catalog/namespaces') return json(route, { namespaces: [] })
    if (path === '/api/evals') return json(route, [])
    return json(route, {})
  })
}

test('an owner edits browse and select while admin, owner and privileged grants stay locked', async ({
  page,
}) => {
  const row = catalog()
  const puts: Array<{ path: string; body: unknown }> = []
  await page.route('**/api/**', (route) => {
    const request = route.request()
    const path = new URL(request.url()).pathname
    if (path === '/api/me') return json(route, me())
    if (path === '/api/catalog/catalogs') {
      return json(route, { catalogs: [row], default: row.name, layers: [] })
    }
    if (path === '/api/catalogs/finance/grants' && request.method() === 'PUT') {
      const body = request.postDataJSON() as { resourceVersion: string; grants: typeof row.grants }
      puts.push({ path, body })
      const answer = {
        name: row.name,
        owner: row.owner,
        managedAccess: false,
        grants: body.grants,
        generation: 8,
        observedGeneration: 7,
        resourceVersion: '4212',
        managedBy: null,
      }
      row.grants = body.grants
      row.resourceVersion = answer.resourceVersion
      return json(route, answer)
    }
    if (path === '/api/catalog/namespaces') return json(route, { namespaces: [] })
    if (path === '/api/evals') return json(route, [])
    return json(route, {})
  })

  await page.goto('/catalog?catalog=finance')
  await page.getByRole('button', { name: 'Edit access' }).click()

  const dialog = page.getByRole('dialog')
  await expect(dialog).toBeVisible()
  await expect(dialog.getByRole('heading', { name: 'Edit access to finance' })).toBeVisible()

  // stardelt-admins and the owner group's own row are locked completely.
  for (const group of ['stardelt-admins', 'stardelt-finops']) {
    for (const verb of ['browse', 'select', 'write', 'create', 'manage']) {
      await expect(dialog.getByRole('checkbox', { name: `${verb} for ${group}` })).toBeDisabled()
    }
    await expect(dialog.getByRole('button', { name: `Remove ${group}` })).toHaveCount(0)
  }
  await expect(dialog.getByText('Platform administrators only.')).toBeVisible()
  await expect(
    dialog.getByText("The owner group's grants are managed by platform administrators."),
  ).toBeVisible()

  // Another group's existing write grant is shown but cannot be changed or removed.
  await expect(dialog.getByRole('checkbox', { name: 'write for data-eng' })).toBeDisabled()
  await expect(dialog.getByRole('checkbox', { name: 'write for data-eng' })).toBeChecked()
  await expect(dialog.getByRole('button', { name: 'Remove data-eng' })).toHaveCount(0)
  await expect(dialog.getByRole('checkbox', { name: 'browse for data-eng' })).toBeEnabled()
  await expect(dialog.getByRole('checkbox', { name: 'select for data-eng' })).toBeEnabled()

  // browse/select on other groups can change.
  await dialog.getByRole('checkbox', { name: 'browse for analytics' }).check()
  await dialog.getByLabel('Add group').fill('new-team')
  await dialog.getByRole('button', { name: 'Add group' }).click()
  await expect(dialog.getByRole('checkbox', { name: 'write for new-team' })).toBeDisabled()
  await expect(dialog.getByRole('checkbox', { name: 'create for new-team' })).toBeDisabled()
  await expect(dialog.getByRole('checkbox', { name: 'manage for new-team' })).toBeDisabled()
  await dialog.getByRole('checkbox', { name: 'browse for new-team' }).check()

  await dialog.getByRole('button', { name: 'Save' }).click()

  await expect.poll(() => puts.length).toBe(1)
  expect(puts[0]).toEqual({
    path: '/api/catalogs/finance/grants',
    body: {
      resourceVersion: '4211',
      grants: [
        { group: 'stardelt-finops', verb: 'browse' },
        { group: 'stardelt-admins', verb: 'browse' },
        { group: 'data-eng', verb: 'write' },
        { group: 'analytics', verb: 'browse' },
        { group: 'analytics', verb: 'select' },
        { group: 'new-team', verb: 'browse' },
      ],
    },
  })

  await expect(dialog).toHaveCount(0)
  await expect(
    page.getByRole('status').filter({ hasText: 'Grants saved. Waiting for the sync; it runs every 2 minutes.' }),
  ).toBeVisible()
  // The catalog list is refetched after the save, so the new group appears in Read.
  await expect(
    page.getByText('stardelt-finops, stardelt-admins, analytics, new-team'),
  ).toBeVisible()
})

test('a managed or GitOps-owned catalog explains why access cannot be edited here', async ({
  page,
}) => {
  await stubCatalogPage(page, catalog({ managedAccess: true }))
  await page.goto('/catalog?catalog=finance')
  await expect(page.getByText('Managed by the platform administrators.')).toBeVisible()
  await expect(page.getByRole('button', { name: 'Edit access' })).toHaveCount(0)

  await page.unroute('**/api/**')
  await stubCatalogPage(page, catalog({ managedBy: 'Argo CD' }))
  await page.goto('/catalog?catalog=finance')
  await expect(page.getByText('Managed by Argo CD; change its grants in Git.')).toBeVisible()
  await expect(page.getByRole('button', { name: 'Edit access' })).toHaveCount(0)
})

test('a non-owner sees no Edit access button, while static-dev does', async ({ page }) => {
  await stubCatalogPage(page, catalog(), me({ groups: ['analytics'] }))
  await page.goto('/catalog?catalog=finance')
  await expect(page.getByRole('heading', { name: /finance/ })).toBeVisible()
  await expect(page.getByRole('button', { name: 'Edit access' })).toHaveCount(0)

  await page.unroute('**/api/**')
  await stubCatalogPage(page, catalog({ owner: 'another-team' }), me({ auth_mode: 'static-dev', groups: [] }))
  await page.goto('/catalog?catalog=finance')
  await expect(page.getByRole('button', { name: 'Edit access' })).toBeVisible()
})
