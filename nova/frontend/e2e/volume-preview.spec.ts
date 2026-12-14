import { test, expect, type Page, type Route } from '@playwright/test'

// The preview of a volume file (stardelt/stardelt#93 slice 4): text, CSV, JSON and images,
// rendered as text, never as markup; a file over 1 MiB is not read.

const ME = { user: 'e2e', auth_mode: 'static-dev', demo: false, warehouse: '', groups: ['visitors'] }

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

const FILES = [
  { path: 'notes.txt', size: 40, lastModified: null },
  { path: 'orders.csv', size: 60, lastModified: null },
  { path: 'conf.json', size: 20, lastModified: null },
  { path: 'logo.png', size: 68, lastModified: null },
  { path: 'big.csv', size: 2 * 1024 * 1024, lastModified: null },
  { path: 'data.parquet', size: 10, lastModified: null },
]

const BODIES: Record<string, string> = {
  'notes.txt': '<script>window.pwned=1</script>\nsecond line',
  'orders.csv': 'id,city\n1,"Berlin, Mitte"\n2,Köln\n',
  'conf.json': '{"a":1,"b":[true]}',
}

/** One volume `landing` the caller may read; every file read is recorded. */
async function stub(page: Page, reads: string[]) {
  await page.route('**/api/**', (route) => {
    const url = new URL(route.request().url())
    if (url.pathname === '/api/me') return json(route, ME)
    if (url.pathname === '/api/volumes')
      return json(route, [{ name: 'landing', catalog: 'playground', purpose: 'data', verbs: ['read'] }])
    if (url.pathname === '/api/volumes/landing/list')
      return json(route, { prefix: '', folders: [], files: FILES, nextCursor: null })
    if (url.pathname.startsWith('/api/volumes/landing/files/')) {
      const path = decodeURIComponent(url.pathname.slice('/api/volumes/landing/files/'.length))
      reads.push(path)
      return route.fulfill({ status: 200, contentType: 'text/plain', body: BODIES[path] ?? '' })
    }
    if (url.pathname === '/api/settings') return json(route, {})
    if (url.pathname === '/api/catalog/catalogs') return json(route, { catalogs: [], default: 'warehouse' })
    return json(route, [])
  })
}

test('text_is_shown_as_text_never_as_markup', async ({ page }) => {
  await stub(page, [])
  await page.goto('/volumes/landing')
  await page.getByRole('button', { name: 'Preview notes.txt' }).click()
  const dialog = page.getByRole('dialog', { name: 'notes.txt' })
  await expect(dialog.getByTestId('volume-preview-text')).toHaveText('<script>window.pwned=1</script>\nsecond line')
  expect(await page.evaluate(() => (window as unknown as { pwned?: number }).pwned)).toBeUndefined()
  await dialog.getByRole('button', { name: 'Close' }).click()
  await expect(dialog).toHaveCount(0)
})

test('a_csv_is_a_table_and_a_quoted_comma_stays_in_its_cell', async ({ page }) => {
  await stub(page, [])
  await page.goto('/volumes/landing')
  await page.getByRole('button', { name: 'Preview orders.csv' }).click()
  const table = page.getByRole('table', { name: 'The first 50 rows of orders.csv.' })
  await expect(table.getByRole('columnheader')).toHaveText(['id', 'city'])
  await expect(table.getByRole('row')).toHaveCount(3)
  await expect(table.getByRole('cell', { name: 'Berlin, Mitte' })).toBeVisible()
})

test('json_is_indented_and_an_image_is_an_img', async ({ page }) => {
  await stub(page, [])
  await page.goto('/volumes/landing')
  await page.getByRole('button', { name: 'Preview conf.json' }).click()
  await expect(page.getByTestId('volume-preview-text')).toHaveText('{\n  "a": 1,\n  "b": [\n    true\n  ]\n}')
  await page.keyboard.press('Escape')
  await page.getByRole('button', { name: 'Preview logo.png' }).click()
  await expect(page.getByRole('dialog', { name: 'logo.png' }).getByRole('img', { name: 'logo.png' }))
    .toHaveAttribute('src', '/api/volumes/landing/files/logo.png')
})

test('a_large_file_is_not_read_and_an_unknown_type_has_no_preview', async ({ page }) => {
  const reads: string[] = []
  await stub(page, reads)
  await page.goto('/volumes/landing')
  await expect(page.getByRole('button', { name: 'Preview data.parquet' })).toHaveCount(0)
  await page.getByRole('button', { name: 'Preview big.csv' }).click()
  await expect(page.getByText('too large to preview')).toBeVisible()
  expect(reads).toEqual([])
})
