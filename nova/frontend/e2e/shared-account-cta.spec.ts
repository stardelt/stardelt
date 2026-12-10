import { test, expect, type Route } from '@playwright/test'

const json = (route: Route, body: unknown) =>
  route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(body) })

const ME = { user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse', is_admin: false, groups: ['visitors'] }

// The public demo (#3111 S1): the shared-account note is one dismissible line above the page,
// and the star and install links sit in the sidebar footer, not in every page's main.

test('a shared account sees the note above the page and the links in the sidebar footer', async ({ page }) => {
  await page.route('**/api/me', (r) => json(r, { ...ME, shared_account: true }))
  await page.goto('/')
  await expect(page.getByRole('button', { name: 'Account menu for alice' })).toBeVisible()
  const footer = page.locator('#primary-nav footer')
  await expect(footer.getByRole('link', { name: /Star it on GitHub/ })).toHaveAttribute('href', 'https://github.com/stardelt/stardelt')
  await expect(footer.getByRole('link', { name: /Install it yourself/ })).toBeVisible()
  await expect(page.getByRole('note')).toContainText('Public demo:')
  await expect(page.locator('main').getByRole('note')).toHaveCount(0)
  await expect(page.locator('main').getByRole('link', { name: /Star it on GitHub/ })).toHaveCount(0)
})

test('the note stays dismissed after a reload, and the footer links stay', async ({ page }) => {
  await page.route('**/api/me', (r) => json(r, { ...ME, shared_account: true }))
  await page.goto('/')
  await page.getByRole('note').getByRole('button', { name: 'Dismiss' }).click()
  await expect(page.getByRole('note')).toHaveCount(0)
  await page.reload()
  await expect(page.getByRole('button', { name: 'Account menu for alice' })).toBeVisible()
  await expect(page.getByRole('note')).toHaveCount(0)
  await expect(page.locator('#primary-nav footer').getByRole('link', { name: /Star it on GitHub/ })).toBeVisible()
})

test('a normal installation sees neither', async ({ page }) => {
  await page.route('**/api/me', (r) => json(r, ME))
  await page.goto('/')
  await expect(page.getByRole('button', { name: 'Account menu for alice' })).toBeVisible()
  await expect(page.getByRole('link', { name: /Star it on GitHub/ })).toHaveCount(0)
  await expect(page.getByRole('note')).toHaveCount(0)
})
