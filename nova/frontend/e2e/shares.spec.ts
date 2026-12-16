import { test, expect, type Page, type Route } from '@playwright/test'

// The Shares page (stardelt/stardelt#49 slice 4): read-only tables of the Share and
// Recipient resources the caller may see. The page never shows or asks for a token.

const ME = { user: 'e2e', auth_mode: 'static-dev', demo: false, warehouse: '', groups: ['sales'] }

const json = (route: Route, body: unknown) =>
  route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(body) })

/** Every `/api/**` call the shell and the page make; the two lists are the page's answers. */
async function stub(page: Page, shares: unknown, recipients: unknown) {
  await page.route('**/api/**', (route) => {
    const url = new URL(route.request().url())
    if (url.pathname === '/api/me') return json(route, ME)
    if (url.pathname === '/api/shares') return json(route, shares)
    if (url.pathname === '/api/recipients') return json(route, recipients)
    if (url.pathname === '/api/settings') return json(route, {})
    if (url.pathname === '/api/catalog/catalogs')
      return json(route, { catalogs: [], default: 'warehouse' })
    if (url.pathname === '/api/apps/links') return json(route, [])
    if (url.pathname === '/api/saved-queries') return json(route, [])
    // A list is what a collection endpoint answers; the shell tolerates it for the rest.
    return json(route, [])
  })
}

test('the_page_lists_shares_and_recipients', async ({ page }) => {
  await stub(
    page,
    [
      {
        name: 'sales',
        ownerGroup: 'finance',
        description: 'Orders for the partner',
        tables: ['finance.orders.raw'],
        recipients: ['partner'],
        phase: 'Ready',
      },
    ],
    [
      {
        name: 'partner',
        ownerGroup: 'finance',
        displayName: 'Partner BI',
        expiresAt: '2027-01-15T00:00:00Z',
        allowedIps: ['10.0.0.0/8'],
        phase: 'Ready',
      },
    ],
  )
  await page.goto('/shares')

  await expect(page.getByRole('heading', { name: 'Shares' })).toBeVisible()
  await expect(page.getByRole('heading', { name: 'Recipients' })).toBeVisible()

  const shares = page.getByRole('table', { name: 'The shares you may see' })
  await expect(shares.getByRole('row')).toHaveCount(2)
  await expect(shares.getByText('sales', { exact: true })).toBeVisible()
  await expect(shares.getByText('finance.orders.raw', { exact: true })).toBeVisible()
  await expect(shares.getByText('Orders for the partner', { exact: true })).toBeVisible()

  const recipients = page.getByRole('table', { name: 'The recipients you may see' })
  await expect(recipients.getByRole('row')).toHaveCount(2)
  await expect(recipients.getByText('partner', { exact: true })).toBeVisible()
  await expect(recipients.getByText('Partner BI', { exact: true })).toBeVisible()
  await expect(recipients.getByText('10.0.0.0/8', { exact: true })).toBeVisible()
})

test('an_empty_answer_shows_the_two_empty_states_and_no_table', async ({ page }) => {
  await stub(page, [], [])
  await page.goto('/shares')

  await expect(page.getByText('No shares yet')).toBeVisible()
  await expect(page.getByText('No recipients yet')).toBeVisible()
  await expect(page.getByRole('table')).toHaveCount(0)
})
