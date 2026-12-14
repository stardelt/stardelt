import { expect, test, type Page, type Route } from '@playwright/test'

// `/data` (stardelt/stardelt#3109, fleet ui3): Load data and Transfer table are a real tablist,
// the open tab lives in `?tab=`, and the file picker is reachable from the keyboard.

const json = (route: Route, body: unknown) =>
  route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(body) })

async function stub(page: Page) {
  await page.route('**/api/**', (route) => {
    const path = new URL(route.request().url()).pathname
    if (path === '/api/me') {
      return json(route, { user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse', is_admin: false, groups: ['analytics'] })
    }
    if (path === '/api/catalog/catalogs') {
      return json(route, { catalogs: [{ name: 'warehouse', id: '1', canWrite: true, grants: [] }], default: 'warehouse' })
    }
    return json(route, {})
  })
}

test('the two modes are tabs, and the open one is in the URL', async ({ page }) => {
  await stub(page)
  await page.goto('/data')
  const list = page.getByRole('tablist', { name: 'Load or transfer' })
  await expect(list.getByRole('tab')).toHaveText(['Load data', 'Transfer table'])
  await expect(page.getByRole('tab', { name: 'Load data' })).toHaveAttribute('aria-selected', 'true')
  await expect(page.getByRole('button', { name: 'Load into table' })).toBeVisible()

  await page.getByRole('tab', { name: 'Transfer table' }).click()
  await expect(page).toHaveURL(/[?&]tab=transfer\b/)
  await expect(page.getByRole('tab', { name: 'Transfer table' })).toHaveAttribute('aria-selected', 'true')
  await expect(page.getByRole('heading', { level: 2, name: 'What this does' })).toBeVisible()
  await expect(page.getByRole('button', { name: 'Load into table' })).toHaveCount(0)

  // A reload keeps the tab; choosing Load data again drops the parameter.
  await page.reload()
  await expect(page.getByRole('tab', { name: 'Transfer table' })).toHaveAttribute('aria-selected', 'true')
  await page.getByRole('tab', { name: 'Load data' }).click()
  await expect(page).not.toHaveURL(/[?&]tab=/)
  await expect(page.getByRole('button', { name: 'Load into table' })).toBeVisible()
})

test('a link with ?tab=transfer opens the Transfer table tab', async ({ page }) => {
  await stub(page)
  await page.goto('/data?tab=transfer')
  await expect(page.getByRole('tab', { name: 'Transfer table' })).toHaveAttribute('aria-selected', 'true')
  await expect(page.getByRole('heading', { level: 2, name: 'What this does' })).toBeVisible()
})

test('the file picker takes keyboard focus', async ({ page }) => {
  await stub(page)
  await page.goto('/data')
  const picker = page.getByLabel('Choose file')
  await picker.focus()
  // Before #3109's slice the input was `display: none`, which cannot hold focus.
  await expect(picker).toBeFocused()
})
