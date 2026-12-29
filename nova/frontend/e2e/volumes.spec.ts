import { test, expect, type Page, type Route } from '@playwright/test'

// The Volumes page (stardelt/stardelt#93 slice 2): the volumes the caller may use, one row
// each, with the verbs their own grants give them. A readable volume's name is a link to its
// folder view; a volume without `read` stays plain text.

const ME = { user: 'e2e', auth_mode: 'static-dev', demo: false, warehouse: '', groups: ['sales'] }

const json = (route: Route, body: unknown) =>
  route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(body) })

/** Every `/api/**` call the shell and the page make; the volumes are the page's own answer. */
async function stub(page: Page, volumes: unknown, pages: Record<string, unknown> = {}) {
  await page.route('**/api/**', (route) => {
    const url = new URL(route.request().url())
    if (url.pathname === '/api/me') return json(route, ME)
    if (url.pathname === '/api/volumes') return json(route, volumes)
    if (/^\/api\/volumes\/[^/]+\/list$/.test(url.pathname)) {
      const key = `${url.searchParams.get('prefix') ?? ''}|${url.searchParams.get('cursor') ?? ''}`
      return json(route, pages[key] ?? { prefix: '', folders: [], files: [], nextCursor: null })
    }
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
    { name: 'models', catalog: 'lakehouse', purpose: 'libraries', verbs: ['read'], storage: 'managed' },
    { name: 'scratch', catalog: 'lakehouse', purpose: 'data', verbs: ['read', 'write'], storage: 'managed' },
  ])
  await page.goto('/volumes')

  const table = page.getByRole('table', { name: 'The volumes you may use, and your access.' })
  await expect(table.getByRole('row')).toHaveCount(3)
  await expect(page.getByRole('heading', { name: 'Volumes' })).toBeVisible()
  await expect(page.getByText('models', { exact: true })).toBeVisible()
  await expect(page.getByText('scratch', { exact: true })).toBeVisible()
  await expect(page.getByText('Libraries', { exact: true })).toBeVisible()
  await expect(table.getByText('Data', { exact: true })).toBeVisible()

  // One badge per verb: `read` for models, `read` and `write` for scratch.
  await expect(table.getByRole('row').filter({ hasText: 'models' }).locator('.badge')).toHaveCount(1)
  await expect(table.getByRole('row').filter({ hasText: 'scratch' }).locator('.badge')).toHaveCount(2)
  await expect(table.getByRole('link')).toHaveCount(2)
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

test('a_row_without_verbs_says_no_grant', async ({ page }) => {
  await stub(page, [
    { name: 'shared', catalog: 'lakehouse', purpose: 'data', verbs: [], storage: 'managed' },
  ])
  await page.goto('/volumes')

  const row = page.getByRole('row').filter({ hasText: 'shared' })
  await expect(row.getByText('No grant')).toBeVisible()
  await expect(row.locator('.badge')).toHaveCount(0)
})

test('a_failed_list_shows_the_servers_sentence_and_a_retry', async ({ page }) => {
  await page.route('**/api/**', (route) => {
    const url = new URL(route.request().url())
    if (url.pathname === '/api/volumes')
      return route.fulfill({
        status: 502,
        contentType: 'application/json',
        body: JSON.stringify({ error: 'the cluster did not answer' }),
      })
    if (url.pathname === '/api/me') return json(route, ME)
    if (url.pathname === '/api/catalog/catalogs')
      return json(route, { catalogs: [], default: 'warehouse' })
    return json(route, [])
  })
  await page.goto('/volumes')

  // A 5xx is retried once after a second (main.tsx), so the alert comes after the retry.
  const alert = page.getByRole('alert')
  await expect(alert).toContainText('the cluster did not answer', { timeout: 10_000 })
  await expect(alert.getByRole('button', { name: 'Retry' })).toBeVisible()
  await expect(page.getByText('No volumes yet')).toHaveCount(0)
  await expect(page.getByRole('table')).toHaveCount(0)
})

test('an_external_volume_shows_its_badge_and_opens_its_folder', async ({ page }) => {
  await stub(
    page,
    [
      { name: 'shared', catalog: 'lakehouse', purpose: 'data', verbs: ['read'], storage: 'external' },
      { name: 'local', catalog: 'lakehouse', purpose: 'data', verbs: ['read'], storage: 'managed' },
    ],
    {
      '|': {
        prefix: '',
        folders: ['raw/'],
        files: [{ path: 'sample.csv', size: 3, lastModified: null }],
        nextCursor: null,
      },
      'raw/|': {
        prefix: 'raw/',
        folders: [],
        files: [{ path: 'raw/a.csv', size: 1, lastModified: null }],
        nextCursor: null,
      },
    },
  )
  await page.goto('/volumes')

  const shared = page.getByRole('row').filter({ hasText: 'shared' })
  await expect(shared.getByText('External', { exact: true })).toBeVisible()
  const local = page.getByRole('row').filter({ hasText: 'local' })
  await expect(local.getByText('External', { exact: true })).toHaveCount(0)

  await page.getByRole('link', { name: 'shared' }).click()
  await expect(page).toHaveURL(/\/volumes\/shared$/)
  await expect(page.getByRole('heading', { name: 'shared' })).toBeVisible()
  await expect(page.getByText('External', { exact: true })).toBeVisible()

  await page.getByRole('link', { name: 'raw' }).click()
  await expect(page).toHaveURL(/prefix=raw%2F/)
  await expect(page.getByText('a.csv', { exact: true })).toBeVisible()
  await expect(page.getByText('External', { exact: true })).toBeVisible()
})
