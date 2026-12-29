import { test, expect, type Page, type Route } from '@playwright/test'

// The volume folder view (stardelt/stardelt#93 slice 2): a breadcrumb, the entries of one
// folder paged with the gateway's cursor, a download link per file for `read` and an upload
// button for `write`.

const ME = { user: 'e2e', auth_mode: 'static-dev', demo: false, warehouse: '', groups: ['visitors'] }

const json = (route: Route, body: unknown) =>
  route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(body) })

type Pages = Record<string, unknown>

/** Every `/api/**` call the shell and the page make; `pages` answers the list route by `prefix|cursor`. */
async function stub(page: Page, verbs: string[], pages: Pages, puts: string[]) {
  await page.route('**/api/**', (route) => {
    const url = new URL(route.request().url())
    if (url.pathname === '/api/me') return json(route, ME)
    if (url.pathname === '/api/volumes')
      return json(route, [{ name: 'landing', catalog: 'playground', purpose: 'data', verbs, storage: 'managed' }])
    if (url.pathname === '/api/volumes/landing/list') {
      const key = `${url.searchParams.get('prefix') ?? ''}|${url.searchParams.get('cursor') ?? ''}`
      return json(
        route,
        pages[key] ?? { prefix: '', folders: [], files: [], nextCursor: null },
      )
    }
    if (route.request().method() === 'PUT' && url.pathname.startsWith('/api/volumes/landing/files/')) {
      puts.push(`${url.pathname} ${route.request().postData() ?? ''}`)
      const path = url.pathname.replace('/api/volumes/landing/files/', '')
      return json(route, { path, size: 4 })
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

const ROOT = {
  prefix: '',
  folders: ['raw/'],
  files: [{ path: 'sample-orders.csv', size: 412, lastModified: '2026-12-03T11:12:00.000Z' }],
  nextCursor: null,
}

test('the_volume_name_opens_its_root_folder', async ({ page }) => {
  await stub(page, ['read', 'write'], { '|': ROOT }, [])
  await page.goto('/volumes')
  await page.getByRole('link', { name: 'landing' }).click()

  await expect(page).toHaveURL(/\/volumes\/landing$/)
  const crumbs = page.getByRole('navigation', { name: 'Breadcrumb' })
  await expect(crumbs.getByRole('link', { name: 'Volumes' })).toBeVisible()
  await expect(crumbs.getByText('landing', { exact: true })).toHaveAttribute('aria-current', 'page')

  const table = page.getByRole('table', { name: 'The files and folders in this folder.' })
  await expect(table.getByRole('row')).toHaveCount(3)
  await expect(table.getByText('412 B')).toBeVisible()
})

test('a_folder_opens_with_its_breadcrumb', async ({ page }) => {
  await stub(
    page,
    ['read', 'write'],
    {
      '|': ROOT,
      'raw/|': {
        prefix: 'raw/',
        folders: [],
        files: [{ path: 'raw/2026.csv', size: 1, lastModified: null }],
        nextCursor: null,
      },
    },
    [],
  )
  await page.goto('/volumes/landing')
  await page.getByRole('link', { name: 'raw' }).click()

  await expect(page).toHaveURL(/prefix=raw%2F/)
  const crumbs = page.getByRole('navigation', { name: 'Breadcrumb' })
  await expect(crumbs.getByRole('link', { name: 'landing' })).toBeVisible()
  await expect(crumbs.getByText('raw', { exact: true })).toHaveAttribute('aria-current', 'page')
  await expect(page.getByText('2026.csv', { exact: true })).toBeVisible()
})

test('more_files_load_with_the_cursor', async ({ page }) => {
  await stub(
    page,
    ['read', 'write'],
    {
      '|': {
        prefix: '',
        folders: [],
        files: [{ path: 'a.csv', size: 1, lastModified: null }],
        nextCursor: 'c2',
      },
      '|c2': {
        prefix: '',
        folders: [],
        files: [{ path: 'b.csv', size: 2, lastModified: null }],
        nextCursor: null,
      },
    },
    [],
  )
  await page.goto('/volumes/landing')

  await expect(page.getByText('a.csv', { exact: true })).toBeVisible()
  await page.getByRole('button', { name: 'Load more' }).click()
  await expect(page.getByText('b.csv', { exact: true })).toBeVisible()
  await expect(page.getByRole('button', { name: 'Load more' })).toHaveCount(0)
})

test('a_reader_downloads_and_sees_no_upload', async ({ page }) => {
  await stub(page, ['read'], { '|': ROOT }, [])
  await page.goto('/volumes/landing')

  const download = page.getByRole('link', { name: 'Download sample-orders.csv' })
  await expect(download).toHaveAttribute('href', '/api/volumes/landing/files/sample-orders.csv')
  await expect(page.getByRole('button', { name: 'Upload' })).toHaveCount(0)
})

test('a_writer_uploads_into_the_open_folder', async ({ page }) => {
  const puts: string[] = []
  await stub(page, ['read', 'write'], { 'raw/|': { prefix: 'raw/', folders: [], files: [], nextCursor: null } }, puts)
  await page.goto('/volumes/landing?prefix=raw%2F')

  await page
    .getByLabel('Choose files to upload')
    .setInputFiles({ name: 'new.csv', mimeType: 'text/csv', buffer: Buffer.from('a,b\n') })
  await expect.poll(() => puts).toEqual(['/api/volumes/landing/files/raw/new.csv a,b\n'])
})

test('a_hostile_file_name_is_text', async ({ page }) => {
  await stub(
    page,
    ['read'],
    {
      '|': {
        prefix: '',
        folders: [],
        files: [{ path: '<img src=x onerror="window.pwned=1">.csv', size: 7, lastModified: null }],
        nextCursor: null,
      },
    },
    [],
  )
  await page.goto('/volumes/landing')

  const table = page.getByRole('table', { name: 'The files and folders in this folder.' })
  await expect(table.getByText('<img src=x onerror="window.pwned=1">.csv', { exact: true })).toBeVisible()
  await expect(table.locator('img')).toHaveCount(0)
  await expect(page.evaluate(() => (window as unknown as { pwned?: number }).pwned)).resolves.toBeUndefined()
})
