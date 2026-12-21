import { test, expect, type Route } from '@playwright/test'

// Slice 3 of stardelt/stardelt#2614: the catalog switcher is a keyboard-operable listbox,
// not a native <select>. Nothing here uses the mouse.
const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

test('the catalog switcher opens, groups and chooses with the keyboard alone', async ({ page }) => {
  await page.route('**/api/**', (r) => {
    const path = new URL(r.request().url()).pathname
    if (path === '/api/me') {
      return json(r, { user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse', is_admin: false, groups: ['analytics'] })
    }
    if (path === '/api/catalog/catalogs') {
      return json(r, {
        catalogs: [
          { name: 'warehouse', id: '1', canWrite: false, grants: [] },
          { name: 'bronze', id: '2', canWrite: false, grants: [], layer: 'bronze' },
        ],
        default: 'warehouse',
        layers: ['bronze', 'silver', 'gold'],
      })
    }
    if (path === '/api/catalog/products') {
      return json(r, { catalog: 'warehouse', products: [] })
    }
    if (path === '/api/catalog/health') return json(r, { checked: 0, tables: [] })
    return json(r, {})
  })

  await page.goto('/products')
  const trigger = page.getByRole('combobox', { name: 'Catalog' })
  await expect(trigger).toHaveText('warehouse')
  // The generated `sm` trigger matches the `.input` row it replaced (#2866).
  await expect(trigger).toHaveCSS('height', '32px')

  await trigger.focus()
  await page.keyboard.press('Enter')
  // The layers become groups: `bronze` and `Other` are labels, not options.
  await expect(page.getByRole('listbox')).toBeVisible()
  await expect(page.getByRole('group').filter({ hasText: 'bronze' })).toBeVisible()

  // `catalogGroups` puts `Other` after `bronze`, so `bronze` comes first in the list; the
  // switcher starts on `warehouse`, the last item, and the list does not wrap.
  await page.keyboard.press('ArrowUp')
  await page.keyboard.press('Enter')
  await expect(page).toHaveURL(/catalog=bronze/)
  await expect(trigger).toHaveText('bronze')
})

test('the switcher groups by the configured layer names in their order', async ({ page }) => {
  await page.route('**/api/**', (r) => {
    const path = new URL(r.request().url()).pathname
    if (path === '/api/me') {
      return json(r, { user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse', is_admin: false, groups: ['analytics'] })
    }
    if (path === '/api/catalog/catalogs') {
      return json(r, {
        catalogs: [
          { name: '10_raw', id: '1', canWrite: false, grants: [], layer: '10_raw' },
          { name: '20_clean', id: '2', canWrite: false, grants: [], layer: '20_clean' },
          { name: 'gold', id: '3', canWrite: false, grants: [], layer: 'gold' },
        ],
        default: '10_raw',
        layers: ['10_raw', '20_clean', '30_serve'],
      })
    }
    if (path === '/api/catalog/products') {
      return json(r, { catalog: '10_raw', products: [] })
    }
    if (path === '/api/catalog/health') return json(r, { checked: 0, tables: [] })
    return json(r, {})
  })

  await page.goto('/products')
  const trigger = page.getByRole('combobox', { name: 'Catalog' })
  await expect(trigger).toHaveText('10_raw')
  await trigger.focus()
  await page.keyboard.press('Enter')
  await expect(page.getByRole('listbox')).toBeVisible()

  const groups = page.getByRole('group')
  await expect(groups).toHaveCount(3)
  await expect(groups.locator('[data-slot="select-label"]')).toHaveText(['10_raw', '20_clean', 'Other'])
  await expect(groups.nth(0)).toContainText('10_raw')
  await expect(groups.nth(1)).toContainText('20_clean')
  // `gold` is not in the configured list, so it is grouped under the last `Other`.
  await expect(groups.nth(2)).toContainText('gold')
})

test('with layers off the switcher is one flat list', async ({ page }) => {
  await page.route('**/api/**', (r) => {
    const path = new URL(r.request().url()).pathname
    if (path === '/api/me') {
      return json(r, { user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse', is_admin: false, groups: ['analytics'] })
    }
    if (path === '/api/catalog/catalogs') {
      return json(r, {
        catalogs: [
          { name: 'warehouse', id: '1', canWrite: false, grants: [] },
          { name: 'bronze', id: '2', canWrite: false, grants: [], layer: 'bronze' },
        ],
        default: 'warehouse',
        layers: [],
      })
    }
    if (path === '/api/catalog/products') return json(r, { catalog: 'warehouse', products: [] })
    if (path === '/api/catalog/health') return json(r, { checked: 0, tables: [] })
    return json(r, {})
  })

  await page.goto('/products')
  await page.getByRole('combobox', { name: 'Catalog' }).focus()
  await page.keyboard.press('Enter')
  const listbox = page.getByRole('listbox')
  await expect(listbox).toBeVisible()
  await expect(page.getByRole('group')).toHaveCount(0)
  await expect(listbox.locator('[data-slot="select-label"]')).toHaveCount(0)
  await expect(listbox).toContainText('bronze')
})

test('duplicate configured layers are folded and Other keeps its own key', async ({ page }) => {
  await page.route('**/api/**', (r) => {
    const path = new URL(r.request().url()).pathname
    if (path === '/api/me') {
      return json(r, { user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse', is_admin: false, groups: ['analytics'] })
    }
    if (path === '/api/catalog/catalogs') {
      return json(r, {
        catalogs: [
          { name: 'raw', id: '1', canWrite: false, grants: [], layer: '10_raw' },
          { name: 'other-layer', id: '2', canWrite: false, grants: [], layer: 'other' },
          { name: 'plain', id: '3', canWrite: false, grants: [] },
        ],
        default: 'raw',
        layers: ['other', '10_raw', '10_RAW'],
      })
    }
    if (path === '/api/catalog/products') return json(r, { catalog: 'raw', products: [] })
    if (path === '/api/catalog/health') return json(r, { checked: 0, tables: [] })
    return json(r, {})
  })

  await page.goto('/products')
  await page.getByRole('combobox', { name: 'Catalog' }).focus()
  await page.keyboard.press('Enter')
  await expect(page.getByRole('listbox')).toBeVisible()
  const groups = page.getByRole('group')
  await expect(groups).toHaveCount(3)
  await expect(groups.locator('[data-slot="select-label"]')).toHaveText(['other', '10_raw', 'Other'])
  await expect(groups.nth(0)).toContainText('other-layer')
  await expect(groups.nth(1)).toContainText('raw')
  await expect(groups.nth(2)).toContainText('plain')
})
