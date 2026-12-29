import { test, expect, type Page, type Route } from '@playwright/test'

// stardelt/stardelt#126 slice 1: an owner group grants or revokes browse/select on its
// catalog, while the administrator group, the owner group's own row and write/create/manage
// stay with the platform administrators. A managed or GitOps-owned catalog says why it
// cannot be edited here.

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
    canEditGrants: true,
    adminGroup: 'stardelt-admins',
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
    generation: 8,
    observedGeneration: 7,
    conditions: [],
    ...overrides,
  }
}

type Row = ReturnType<typeof catalog>

type Handler = (route: Route, method: string, path: string) => boolean | Promise<boolean>

async function stubCatalogPage(
  page: Page,
  row: Row,
  who = me(),
  extra?: Handler,
) {
  await page.route('**/api/**', async (route) => {
    const request = route.request()
    const path = new URL(request.url()).pathname
    if (path === '/api/me') return json(route, who)
    if (extra && (await extra(route, request.method(), path))) return
    if (path === '/api/catalog/catalogs') {
      return json(route, { catalogs: [row], default: row.name, layers: [] })
    }
    if (path === '/api/catalog/namespaces') return json(route, { namespaces: [] })
    if (path === '/api/evals') return json(route, [])
    return json(route, {})
  })
}

test('an owner edits browse/select, sees admin and privileged grants locked, and waits for the sync', async ({
  page,
}) => {
  const row = catalog()
  const puts: Array<{ path: string; body: unknown }> = []
  let applied = false
  await stubCatalogPage(page, row, me(), (route, method, path) => {
    if (path === '/api/catalog/catalogs') {
      const current = applied
        ? {
            ...row,
            observedGeneration: 8,
            conditions: [{ type: 'GrantsReady', status: 'True', reason: 'Ready', message: null }],
          }
        : row
      return json(route, { catalogs: [current], default: current.name, layers: [] }).then(() => true)
    }
    if (path === '/api/catalogs/finance/grants' && method === 'PUT') {
      const body = route.request().postDataJSON() as { resourceVersion: string; grants: Row['grants'] }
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
      applied = true
      return json(route, answer).then(() => true)
    }
    return false
  })

  await page.goto('/catalog?catalog=finance')
  await page.getByRole('button', { name: 'Edit access' }).click()

  const dialog = page.getByRole('dialog')
  await expect(dialog).toBeVisible()
  await expect(dialog.getByRole('heading', { name: 'Edit access to finance' })).toBeVisible()

  // Focus does not jump to the Add group field at the bottom of the dialog.
  await expect(page.getByLabel('Add group')).not.toBeFocused()

  // stardelt-admins and the owner group's own grants are read-only and named.
  const locked = dialog.getByRole('region', { name: 'Administrator-managed grants' })
  await expect(locked.getByText('stardelt-admins')).toBeVisible()
  await expect(locked.getByText('Administrators only.')).toBeVisible()
  await expect(locked.getByText("The owner group's grants are managed by administrators.")).toBeVisible()
  await expect(dialog.getByRole('checkbox', { name: /for stardelt-admins/ })).toHaveCount(0)
  await expect(dialog.getByRole('checkbox', { name: /for stardelt-finops/ })).toHaveCount(0)

  // Another group's existing write grant is shown but cannot be changed or removed.
  await expect(dialog.getByText('Administrator-managed: write.')).toBeVisible()
  await expect(dialog.getByRole('checkbox', { name: 'write for data-eng' })).toHaveCount(0)
  await expect(dialog.getByRole('button', { name: 'Remove data-eng' })).toHaveCount(0)
  await expect(dialog.getByRole('checkbox', { name: 'browse for data-eng' })).toBeEnabled()
  await expect(dialog.getByRole('checkbox', { name: 'select for data-eng' })).toBeEnabled()

  // browse/select on other groups can change.
  await dialog.getByRole('checkbox', { name: 'browse for analytics' }).check()
  await dialog.getByLabel('Add group').fill('new-team')
  await dialog.getByRole('button', { name: 'Add group' }).click()
  await expect(dialog.getByRole('checkbox', { name: 'browse for new-team' })).toBeEnabled()
  await expect(dialog.getByRole('checkbox', { name: 'write for new-team' })).toHaveCount(0)
  await dialog.getByRole('checkbox', { name: 'browse for new-team' }).check()
  await dialog.getByRole('checkbox', { name: 'select for new-team' }).check()

  await dialog.getByRole('button', { name: 'Save' }).click()
  await expect(dialog).toHaveCount(0)

  expect(puts).toEqual([
    {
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
          { group: 'new-team', verb: 'select' },
        ],
      },
    },
  ])

  // The refetched list reports observedGeneration == generation and GrantsReady True.
  await expect(page.getByRole('status').filter({ hasText: 'Grants saved and applied.' })).toBeVisible()
  await expect(
    page.getByText('stardelt-finops, stardelt-admins, analytics, new-team'),
  ).toBeVisible()
})

test('a 409 disables Save until Reload fetches the new resourceVersion and Save succeeds', async ({
  page,
}) => {
  const row = catalog()
  const versions: string[] = []
  let puts = 0
  await stubCatalogPage(page, row, me(), (route, method, path) => {
    if (path === '/api/catalog/catalogs') {
      return json(route, { catalogs: [row], default: row.name, layers: [] }).then(() => true)
    }
    if (path === '/api/catalogs/finance/grants' && method === 'PUT') {
      puts += 1
      const body = route.request().postDataJSON() as { resourceVersion: string; grants: Row['grants'] }
      versions.push(body.resourceVersion)
      if (puts === 1) {
        // The catalog changed between the page's read and the save: the old version is refused.
        row.resourceVersion = '4212'
        return json(route, { error: 'this catalog changed since you opened it; reload' }, 409).then(
          () => true,
        )
      }
      row.grants = body.grants
      row.resourceVersion = '4213'
      return json(route, {
        name: row.name,
        owner: row.owner,
        managedAccess: false,
        grants: body.grants,
        generation: 8,
        observedGeneration: 7,
        resourceVersion: row.resourceVersion,
        managedBy: null,
      }).then(() => true)
    }
    return false
  })
  await page.goto('/catalog?catalog=finance')
  await page.getByRole('button', { name: 'Edit access' }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByRole('checkbox', { name: 'browse for data-eng' }).check()
  await dialog.getByRole('button', { name: 'Save' }).click()

  await expect(dialog.getByRole('alert')).toContainText(
    'this catalog changed since you opened it; reload',
  )
  await expect(dialog.getByRole('button', { name: 'Reload' })).toBeVisible()
  await expect(dialog).toBeVisible()
  await expect(page.getByRole('status').filter({ hasText: 'Grants saved' })).toHaveCount(0)
  // Retrying the stale version cannot succeed, so Save stays locked until Reload.
  await expect(dialog.getByRole('button', { name: 'Save' })).toBeDisabled()

  await dialog.getByRole('button', { name: 'Reload' }).click()
  await expect(dialog.getByRole('alert')).toHaveCount(0)
  await expect(dialog.getByRole('button', { name: 'Save' })).toBeEnabled()
  await dialog.getByRole('checkbox', { name: 'browse for data-eng' }).check()
  await dialog.getByRole('button', { name: 'Save' }).click()
  await expect(dialog).toHaveCount(0)
  expect(versions).toEqual(['4211', '4212'])
})

for (const [status, sentence] of [
  [403, 'only members of stardelt-finops can change access to finance'],
  [403, 'access to finance is managed by the platform administrators'],
  [409, 'finance is managed by Argo CD: change its grants in Git'],
  [429, 'too many catalog changes this hour; wait'],
  [502, 'the cluster did not answer'],
] as const) {
  test(`a failed save (${status}: ${sentence}) shows the API sentence and re-enables Save`, async ({ page }) => {
    const row = catalog()
    await stubCatalogPage(page, row, me(), (route, method, path) => {
      if (path === '/api/catalogs/finance/grants' && method === 'PUT') {
        return json(route, { error: sentence }, status).then(() => true)
      }
      return false
    })
    await page.goto('/catalog?catalog=finance')
    await page.getByRole('button', { name: 'Edit access' }).click()
    const dialog = page.getByRole('dialog')
    await dialog.getByRole('checkbox', { name: 'browse for data-eng' }).check()
    await dialog.getByRole('button', { name: 'Save' }).click()
    await expect(dialog.getByRole('alert')).toContainText(sentence)
    if (status === 409) {
      // A GitOps-owned catalog cannot be fixed by reloading: show the sentence and no Reload.
      await expect(dialog.getByRole('button', { name: 'Reload' })).toHaveCount(0)
      await expect(dialog.getByRole('button', { name: 'Save' })).toBeDisabled()
    } else {
      await expect(dialog.getByRole('button', { name: 'Save' })).toBeEnabled()
    }
    await expect(page.getByRole('status').filter({ hasText: 'Grants saved' })).toHaveCount(0)
  })
}

test('the dialog validates groups, refuses duplicates and locks Save while saving', async ({
  page,
}) => {
  const row = catalog()
  let release: (() => void) | null = null
  await stubCatalogPage(page, row, me(), async (route, method, path) => {
    if (path === '/api/catalogs/finance/grants' && method === 'PUT') {
      await new Promise<void>((resolve) => {
        release = resolve
      })
      return json(route, {
        name: row.name,
        owner: row.owner,
        managedAccess: false,
        grants: row.grants,
        generation: 9,
        observedGeneration: 8,
        resourceVersion: '4212',
        managedBy: null,
      }).then(() => true)
    }
    return false
  })
  await page.goto('/catalog?catalog=finance')
  await page.getByRole('button', { name: 'Edit access' }).click()
  const dialog = page.getByRole('dialog')
  const add = dialog.getByLabel('Add group')
  await expect(dialog.locator('datalist option[value="analytics"]')).toHaveCount(1)

  await add.fill('bad group')
  await dialog.getByRole('button', { name: 'Add group' }).click()
  await expect(dialog.getByText('a group name is letters, digits, dots, dashes and underscores (up to 64)')).toBeVisible()
  await expect(dialog.getByRole('button', { name: 'Remove bad group' })).toHaveCount(0)

  await add.fill('analytics')
  await expect(dialog.getByText('a group name is letters, digits, dots, dashes and underscores (up to 64)')).toHaveCount(0)
  await dialog.getByRole('button', { name: 'Add group' }).click()
  await expect(dialog.getByText('That group is already listed.')).toBeVisible()

  await add.fill('stardelt-admins')
  await expect(dialog.getByText('That group is already listed.')).toHaveCount(0)
  await dialog.getByRole('button', { name: 'Add group' }).click()
  await expect(dialog.getByText('Only administrators can change grants for stardelt-admins.')).toBeVisible()

  await add.fill('stardelt-finops')
  await expect(dialog.getByText('Only administrators can change grants for stardelt-admins.')).toHaveCount(0)
  await dialog.getByRole('button', { name: 'Add group' }).click()
  await expect(dialog.getByText("Only administrators can change the owner group's grants.")).toBeVisible()

  await dialog.getByRole('checkbox', { name: 'browse for data-eng' }).check()
  await dialog.getByRole('button', { name: 'Save' }).click()
  await expect(dialog.getByRole('button', { name: 'Saving…' })).toBeDisabled()
  await expect(dialog.getByRole('button', { name: 'Cancel' })).toBeDisabled()
  await expect.poll(() => release !== null).toBe(true)
  release!()
  await expect(dialog).toHaveCount(0)
})

test('more than 50 grants and an invalid resourceVersion lock Save', async ({ page }) => {
  const many = Array.from({ length: 51 }, (_, i) => ({ group: `team-${i}`, verb: 'browse' }))
  await stubCatalogPage(page, catalog({ grants: many }))
  await page.goto('/catalog?catalog=finance')
  await page.getByRole('button', { name: 'Edit access' }).click()
  const dialog = page.getByRole('dialog')
  await expect(dialog.getByText('at most 50 grants')).toBeVisible()
  await expect(dialog.getByRole('button', { name: 'Save' })).toBeDisabled()

  await page.unroute('**/api/**')
  const row = catalog({ resourceVersion: '' })
  await stubCatalogPage(page, row, me(), (route, method, path) => {
    if (path === '/api/catalog/catalogs') {
      return json(route, { catalogs: [row], default: row.name, layers: [] }).then(() => true)
    }
    return false
  })
  await page.goto('/catalog?catalog=finance')
  await page.getByRole('button', { name: 'Edit access' }).click()
  const stale = page.getByRole('dialog')
  await expect(stale.getByText('This catalog is out of date; reload the page before changing access.')).toBeVisible()
  await expect(stale.getByRole('button', { name: 'Reload' })).toBeVisible()
  await expect(stale.getByRole('button', { name: 'Save' })).toBeDisabled()
  row.resourceVersion = '4212'
  await stale.getByRole('button', { name: 'Reload' }).click()
  await expect(stale.getByText('This catalog is out of date; reload the page before changing access.')).toHaveCount(0)
  await expect(stale.getByRole('button', { name: 'Save' })).toBeEnabled()
})

test('a Reload that lands on a GitOps-owned catalog keeps Save locked and explains why', async ({
  page,
}) => {
  const row = catalog()
  let puts = 0
  await stubCatalogPage(page, row, me(), (route, method, path) => {
    if (path === '/api/catalog/catalogs') {
      return json(route, { catalogs: [row], default: row.name, layers: [] }).then(() => true)
    }
    if (path === '/api/catalogs/finance/grants' && method === 'PUT') {
      puts += 1
      Object.assign(row, { managedBy: 'Argo CD', canEditGrants: false, resourceVersion: '4212' })
      return json(route, { error: 'this catalog changed since you opened it; reload' }, 409).then(
        () => true,
      )
    }
    return false
  })
  await page.goto('/catalog?catalog=finance')
  await page.getByRole('button', { name: 'Edit access' }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByRole('checkbox', { name: 'browse for data-eng' }).check()
  await dialog.getByRole('button', { name: 'Save' }).click()
  await dialog.getByRole('button', { name: 'Reload' }).click()
  await expect(dialog.getByRole('alert')).toHaveCount(0)
  await expect(
    dialog.getByText('Access to this catalog is managed by Argo CD; change its grants in Git.'),
  ).toBeVisible()
  await expect(dialog.getByRole('button', { name: 'Save' })).toBeDisabled()
  expect(puts).toBe(1)
})

test('removing every editable grant or stardelt-users asks for confirmation', async ({ page }) => {
  const row = catalog({
    grants: [
      { group: 'stardelt-finops', verb: 'browse' },
      { group: 'stardelt-admins', verb: 'browse' },
      { group: 'analytics', verb: 'select' },
      { group: 'stardelt-users', verb: 'browse' },
    ],
  })
  const puts: unknown[] = []
  await stubCatalogPage(page, row, me(), (route, method, path) => {
    if (path === '/api/catalogs/finance/grants' && method === 'PUT') {
      const body = route.request().postDataJSON() as { resourceVersion: string; grants: Row['grants'] }
      puts.push(body)
      return json(route, {
        name: row.name,
        owner: row.owner,
        managedAccess: false,
        grants: body.grants,
        generation: 8,
        observedGeneration: 7,
        resourceVersion: '4212',
        managedBy: null,
      }).then(() => true)
    }
    return false
  })
  await page.goto('/catalog?catalog=finance')
  await page.getByRole('button', { name: 'Edit access' }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByRole('button', { name: 'Remove stardelt-users' }).click()
  await dialog.getByRole('button', { name: 'Save' }).click()
  await expect(
    dialog.getByText('This removes access for everybody who is not in another granted group.'),
  ).toBeVisible()
  await expect(dialog.getByRole('button', { name: 'Confirm' })).toBeVisible()
  expect(puts).toEqual([])
  await dialog.getByRole('checkbox', { name: 'browse for analytics' }).check()
  await expect(dialog.getByRole('button', { name: 'Save' })).toBeVisible()
  await expect(
    dialog.getByText('This removes access for everybody who is not in another granted group.'),
  ).toHaveCount(0)
  await dialog.getByRole('button', { name: 'Remove analytics' }).click()
  await dialog.getByRole('button', { name: 'Save' }).click()
  await expect(
    dialog.getByText(
      'This removes every editable browse or select grant; only administrator-managed grants remain.',
    ),
  ).toBeVisible()
  await expect(
    dialog.getByText('This removes access for everybody who is not in another granted group.'),
  ).toBeVisible()
  await dialog.getByRole('button', { name: 'Confirm' }).click()
  await expect(dialog).toHaveCount(0)
  expect(puts).toHaveLength(1)
})

test('Escape closes the dialog and returns focus to Edit access', async ({ page }) => {
  await stubCatalogPage(page, catalog())
  await page.goto('/catalog?catalog=finance')
  const trigger = page.getByRole('button', { name: 'Edit access' })
  await trigger.click()
  await expect(page.getByRole('dialog')).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(page.getByRole('dialog')).toHaveCount(0)
  await expect(trigger).toBeFocused()
})

test('the dialog fits a 360x740 screen and reopening sends the refreshed resourceVersion', async ({
  page,
}) => {
  await page.setViewportSize({ width: 360, height: 740 })
  const row = catalog()
  const versions: string[] = []
  await stubCatalogPage(page, row, me(), (route, method, path) => {
    if (path === '/api/catalogs/finance/grants' && method === 'PUT') {
      const body = route.request().postDataJSON() as { resourceVersion: string; grants: Row['grants'] }
      versions.push(body.resourceVersion)
      row.grants = body.grants
      row.resourceVersion = `421${versions.length + 1}`
      return json(route, {
        name: row.name,
        owner: row.owner,
        managedAccess: false,
        grants: body.grants,
        generation: 8 + versions.length,
        observedGeneration: 7 + versions.length,
        resourceVersion: row.resourceVersion,
        managedBy: null,
      }).then(() => true)
    }
    return false
  })
  await page.goto('/catalog?catalog=finance')
  await page.getByRole('button', { name: 'Edit access' }).click()
  const dialog = page.getByRole('dialog')
  await expect(dialog).toBeVisible()
  const box = await dialog.boundingBox()
  expect(box).not.toBeNull()
  expect(box!.width).toBeLessThanOrEqual(360)
  expect(box!.x).toBeGreaterThanOrEqual(0)
  await expect
    .poll(() => page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth))
    .toBe(true)

  await dialog.getByRole('button', { name: 'Remove analytics' }).click()
  await dialog.getByRole('button', { name: 'Save' }).click()
  await expect(
    dialog.getByText(
      'This removes every editable browse or select grant; only administrator-managed grants remain.',
    ),
  ).toBeVisible()
  await dialog.getByRole('button', { name: 'Confirm' }).click()
  await expect(dialog).toHaveCount(0)

  await page.getByRole('button', { name: 'Edit access' }).click()
  const again = page.getByRole('dialog')
  await again.getByRole('checkbox', { name: 'browse for data-eng' }).check()
  await again.getByRole('button', { name: 'Save' }).click()
  await expect(again).toHaveCount(0)
  expect(versions).toEqual(['4211', '4212'])
})

test('a managed, GitOps-owned, external or resource-less catalog explains why access cannot be edited', async ({
  page,
}) => {
  await stubCatalogPage(page, catalog({ managedAccess: true, canEditGrants: false }))
  await page.goto('/catalog?catalog=finance')
  await expect(page.getByText('Managed by the platform administrators.')).toBeVisible()
  await expect(page.getByRole('button', { name: 'Edit access' })).toHaveCount(0)

  for (const [overrides, sentence] of [
    [{ managedBy: 'Argo CD', canEditGrants: false }, 'Managed by Argo CD; change its grants in Git.'],
    [{ source: 'external', canEditGrants: false }, 'This catalog is external and read-only: writes are refused even for administrators.'],
    [{ resourceVersion: undefined, canEditGrants: false }, ''],
  ] as const) {
    await page.unroute('**/api/**')
    await stubCatalogPage(page, catalog(overrides))
    await page.goto('/catalog?catalog=finance')
    if (sentence) await expect(page.getByText(sentence)).toBeVisible()
    await expect(page.getByRole('button', { name: 'Edit access' })).toHaveCount(0)
  }

  await page.unroute('**/api/**')
  await stubCatalogPage(page, catalog({ resourceVersion: undefined, canEditGrants: true }))
  await page.goto('/catalog?catalog=finance')
  await expect(page.getByRole('button', { name: 'Edit access' })).toHaveCount(0)
})

test('a non-owner sees no Edit access button, while an owner with canEditGrants does', async ({
  page,
}) => {
  await stubCatalogPage(
    page,
    catalog({ canEditGrants: false }),
    me({ groups: ['analytics'] }),
  )
  await page.goto('/catalog?catalog=finance')
  await expect(page.getByRole('heading', { name: /finance/ })).toBeVisible()
  await expect(page.getByRole('button', { name: 'Edit access' })).toHaveCount(0)

  await page.unroute('**/api/**')
  await stubCatalogPage(
    page,
    catalog({ owner: 'another-team', canEditGrants: true }),
    me({ auth_mode: 'static-dev', groups: [] }),
  )
  await page.goto('/catalog?catalog=finance')
  await expect(page.getByRole('button', { name: 'Edit access' })).toBeVisible()
})

test('the sync verdict reports a failed grant and the timeout reports that it has not answered', async ({
  page,
}) => {
  await page.clock.install()
  const row = catalog()
  let outcome: 'none' | 'unknown' = 'none'
  let generation = 8
  await stubCatalogPage(page, row, me(), (route, method, path) => {
    if (path === '/api/catalog/catalogs') {
      const conditions =
        outcome === 'unknown'
          ? [{ type: 'GrantsReady', status: 'False', reason: 'UnknownGroup', message: null }]
          : []
      return json(route, {
        catalogs: [
          {
            ...row,
            generation,
            observedGeneration: outcome === 'unknown' ? generation : generation - 1,
            conditions,
          },
        ],
        default: row.name,
        layers: [],
      }).then(() => true)
    }
    if (path === '/api/catalogs/finance/grants' && method === 'PUT') {
      const body = route.request().postDataJSON() as { resourceVersion: string; grants: Row['grants'] }
      row.grants = body.grants
      row.resourceVersion = '4212'
      const answer = {
        name: row.name,
        owner: row.owner,
        managedAccess: false,
        grants: body.grants,
        generation,
        observedGeneration: generation - 1,
        resourceVersion: '4212',
        managedBy: null,
      }
      if (outcome === 'none' && generation === 8) outcome = 'unknown'
      return json(route, answer).then(() => true)
    }
    return false
  })
  await page.goto('/catalog?catalog=finance')
  await page.getByRole('button', { name: 'Edit access' }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByRole('checkbox', { name: 'browse for data-eng' }).check()
  await dialog.getByRole('button', { name: 'Save' }).click()
  await expect(page.getByRole('alert')).toContainText(
    'One of the groups does not exist in the realm; nothing is granted for it.',
  )

  // A second save whose sync never catches up becomes the honest waiting sentence after
  // three minutes of polling (not a spinner).
  outcome = 'none'
  generation = 9
  await page.getByRole('button', { name: 'Edit access' }).click()
  const next = page.getByRole('dialog')
  await next.getByRole('button', { name: 'Remove analytics' }).click()
  await next.getByRole('button', { name: 'Save' }).click()
  await expect(
    page.getByRole('status').filter({ hasText: 'Grants saved. Waiting for the sync; it runs every 2 minutes.' }),
  ).toBeVisible()
  await page.clock.fastForward(3 * 60_000 + 5_000)
  await expect(
    page.getByRole('status').filter({
      hasText: 'Grants saved, but the access-sync job has not reported back yet; reload to check.',
    }),
  ).toBeVisible()
})
