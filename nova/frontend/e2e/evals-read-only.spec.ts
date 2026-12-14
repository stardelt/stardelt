import { test, expect, type Page, type Route } from '@playwright/test'

// `/evals` on a catalog the person may only read (stardelt/stardelt#3109, fleet ui2): Add eval is
// off and the page says why, instead of a form the API then refuses with 403.

const json = (route: Route, body: unknown) =>
  route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(body) })

async function stub(page: Page) {
  await page.route('**/api/**', (r) => {
    const path = new URL(r.request().url()).pathname
    if (path === '/api/me') {
      return json(r, { user: 'visitor', auth_mode: 'oidc', demo: false, warehouse: 'bronze', is_admin: false, groups: ['visitors'] })
    }
    if (path === '/api/catalog/catalogs') {
      return json(r, {
        catalogs: [
          { name: 'bronze', id: '1', canWrite: false, grants: [] },
          { name: 'playground', id: '2', canWrite: true, grants: [] },
        ],
        default: 'bronze',
      })
    }
    if (path === '/api/catalog/evals') return json(r, [])
    return json(r, {})
  })
}

test('Add eval is off on a read-only catalog and the page names the reason', async ({ page }) => {
  await stub(page)
  await page.goto('/evals')
  const add = page.getByRole('button', { name: 'Add eval' })
  await expect(add).toBeDisabled()
  await expect(add).toHaveAccessibleDescription('You may only read bronze: adding an eval needs write access to this catalog.')
})

test('on a catalog the person may write, Add eval opens the form', async ({ page }) => {
  await stub(page)
  await page.goto('/evals?catalog=playground')
  await expect(page.getByText('You may only read')).toHaveCount(0)
  await page.getByRole('button', { name: 'Add eval' }).click()
  await expect(page.getByLabel('Question')).toBeVisible()
})
