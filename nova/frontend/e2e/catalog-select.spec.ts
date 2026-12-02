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
  // The layers become groups: `Bronze` and `Other` are labels, not options.
  await expect(page.getByRole('listbox')).toBeVisible()
  await expect(page.getByRole('group').filter({ hasText: 'Bronze' })).toBeVisible()

  // `catalogGroups` puts `Other` after `Bronze`, so `bronze` comes first in the list; the
  // switcher starts on `warehouse`, the last item, and the list does not wrap.
  await page.keyboard.press('ArrowUp')
  await page.keyboard.press('Enter')
  await expect(page).toHaveURL(/catalog=bronze/)
  await expect(trigger).toHaveText('bronze')
})
