import { expect, test, type Route } from '@playwright/test'

// `/accelerations` (stardelt/stardelt#3109, fleet ui2): the intro reads as the page's own words
// with the SQL as code, the time columns say what they measure, and the last column has a name.

const json = (route: Route, body: unknown) =>
  route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(body) })

const REPEATED = {
  statements: [
    { sqlFingerprint: 'f1', sql: 'SELECT count(*) FROM gold.shop.orders', runs: 12, totalMs: 64000, averageMs: 5333, maxMs: 9000 },
  ],
  suggestion: 'A statement you run repeatedly is a candidate for a table refreshed by a scheduled pipeline: a `sql` task with `CREATE OR REPLACE TABLE … AS SELECT …`. Nothing is created or changed here.',
}

test('the intro shows code as code and the table headers name every column', async ({ page }) => {
  await page.route('**/api/**', (route) => {
    const path = new URL(route.request().url()).pathname
    if (path === '/api/me') {
      return json(route, { user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse', is_admin: false, groups: ['analytics'] })
    }
    if (path === '/api/query-log/repeated') return json(route, REPEATED)
    return json(route, {})
  })
  await page.goto('/accelerations')

  await expect(page.getByRole('heading', { level: 1, name: 'Accelerations' })).toBeVisible()
  await expect(page.getByText('slowest total time first')).toBeVisible()
  // No literal backticks and no API sentence on the page.
  await expect(page.locator('main')).not.toContainText('`')
  await expect(page.locator('main')).not.toContainText('Nothing is created or changed here')
  await expect(page.locator('main code', { hasText: 'CREATE OR REPLACE TABLE … AS SELECT …' })).toBeVisible()

  await expect(page.getByRole('link', { name: 'How it works →' })).toHaveAttribute('href', 'https://stardelt.io/docs/guides/query-acceleration/')

  await expect(page.getByRole('columnheader')).toHaveText(['Statement', 'Runs', 'Total time', 'Average time', 'Actions'])
  await expect(page.getByRole('row').nth(1).getByRole('button', { name: 'Copy SQL' })).toBeVisible()
})
