import { test, expect, type Page, type Route } from '@playwright/test'

// The Volumes page (stardelt/stardelt#93 slice 1): the volumes the caller may use, one row
// each, with the verbs their own grants give them. Read-only: no row is a link and there is
// no upload button until the files API lands (a later #92 slice).

const ME = { user: 'e2e', auth_mode: 'static-dev', demo: false, warehouse: '', groups: ['sales'] }

const json = (route: Route, body: unknown) =>
  route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(body) })

/** Every `/api/**` call the shell and the page make; the volumes are the page's own answer. */
async function stub(page: Page, volumes: unknown) {
  await page.route('**/api/**', (route) => {
    const url = new URL(route.request().url())
    if (url.pathname === '/api/me') return json(route, ME)
    if (url.pathname === '/api/volumes') return json(route, volumes)
    if (url.pathname === '/api/settings') return json(route, {})
    if (url.pathname === '/api/catalog/catalogs')
      return json(route, { catalogs: [], default: 'warehouse' })
    if (url.pathname === '/api/apps/links') return json(route, [])
    if (url.pathname === '/api/saved-queries') return json(route, [])
    // A list is what a collection endpoint answers; the shell tolerates it for the rest.
    return json(route, [])
  })
}

test('the_list_shows_each_volume_and_the_callers_verbs', async ({ page }) => {
  await stub(page, [
    { name: 'models', catalog: 'lakehouse', purpose: 'libraries', verbs: ['read'] },
    { name: 'scratch', catalog: 'lakehouse', purpose: 'data', verbs: ['read', 'write'] },
  ])
  await page.goto('/volumes')

  const table = page.getByRole('table', { name: 'The volumes you may use, and your access.' })
  await expect(table.getByRole('row')).toHaveCount(3)
  await expect(page.getByRole('heading', { name: 'Volumes' })).toBeVisible()
  await expect(page.getByText('models', { exact: true })).toBeVisible()
  await expect(page.getByText('scratch', { exact: true })).toBeVisible()
  await expect(page.getByText('Libraries', { exact: true })).toBeVisible()
  await expect(page.getByText('Data', { exact: true })).toBeVisible()

  // One badge per verb: `read` for models, `read` and `write` for scratch.
  await expect(table.getByRole('row').filter({ hasText: 'models' }).locator('.badge')).toHaveCount(1)
  await expect(table.getByRole('row').filter({ hasText: 'scratch' }).locator('.badge')).toHaveCount(2)
  await expect(table.getByRole('link')).toHaveCount(0)
})

test('an_empty_answer_says_what_a_volume_is', async ({ page }) => {
  await stub(page, [])
  await page.goto('/volumes')

  await expect(page.getByText('No volumes yet')).toBeVisible()
  await expect(
    page.getByText(
      'An administrator creates a Volume for a catalog; it appears here with your grants.',
    ),
  ).toBeVisible()
  await expect(page.getByRole('table')).toHaveCount(0)
})

test('a_caller_with_no_grant_sees_no_access', async ({ page }) => {
  await stub(page, [
    { name: 'shared', catalog: 'lakehouse', purpose: 'data', verbs: [] },
  ])
  await page.goto('/volumes')

  const row = page.getByRole('row').filter({ hasText: 'shared' })
  await expect(row.getByText('No grant')).toBeVisible()
  await expect(row.locator('.badge')).toHaveCount(0)
})
