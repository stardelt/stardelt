import { test, expect, type Page, type Route } from '@playwright/test'

// The Shares page (stardelt/stardelt#49 slices 4 and 5): read-only tables of the Share and
// Recipient resources the caller may see, and issuing a recipient's one-time Delta Sharing
// profile as an administrator or a member of the recipient's owner group.

const ME = { user: 'e2e', auth_mode: 'static-dev', demo: false, warehouse: '', groups: ['sales'] }

const MEMBER = {
  user: 'alice',
  auth_mode: 'oidc',
  demo: false,
  warehouse: 'warehouse',
  is_admin: false,
  groups: ['sales'],
}

const PROFILE = {
  recipient: 'partner',
  endpoint: 'https://nova.example/api/delta-sharing',
  bearerToken: 'stsh_one_time_secret',
  expiresAt: '2027-01-15T00:00:00Z',
  expirationTime: '2027-01-15T00:00:00Z',
  shareCredentialsVersion: 1,
}

const RECIPIENTS = [
  {
    name: 'partner',
    ownerGroup: 'finance',
    displayName: 'Partner BI',
    expiresAt: '2027-01-15T00:00:00Z',
    allowedIps: ['10.0.0.0/8'],
    phase: 'Ready',
  },
]

const json = (route: Route, body: unknown) =>
  route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(body) })

type TokenReply = { status?: number; body: unknown }

/**
 * Every `/api/**` call the shell and the page make; the two lists are the page's answers.
 * The token route answers `PROFILE` with `Cache-Control: no-store` unless `tokenReply` says
 * otherwise, and counts the posts it saw.
 */
async function stub(
  page: Page,
  shares: unknown,
  recipients: unknown,
  options: { me?: unknown; tokenReply?: TokenReply } = {},
) {
  let tokenPosts = 0
  await page.route('**/api/**', async (route) => {
    const url = new URL(route.request().url())
    if (url.pathname === '/api/me') return json(route, options.me ?? ME)
    if (
      route.request().method() === 'POST' &&
      url.pathname === '/api/shares/recipients/partner/token'
    ) {
      tokenPosts += 1
      const reply = options.tokenReply ?? { body: PROFILE }
      return route.fulfill({
        status: reply.status ?? 200,
        contentType: 'application/json',
        headers: { 'Cache-Control': 'no-store' },
        body: JSON.stringify(reply.body),
      })
    }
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
  return { tokenPosts: () => tokenPosts }
}

async function openConfirm(page: Page) {
  await page.getByRole('button', { name: 'Issue profile for partner' }).click()
  return page.getByRole('dialog')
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

test('an_administrator_sees_the_issue_profile_action', async ({ page }) => {
  await stub(page, [], RECIPIENTS)
  await page.goto('/shares')

  await expect(page.getByRole('button', { name: 'Issue profile for partner' })).toBeVisible()
})

test('a_non_admin_outside_the_owner_group_sees_no_issue_action', async ({ page }) => {
  await stub(page, [], RECIPIENTS, { me: MEMBER })
  const meLoaded = page.waitForResponse((r) => new URL(r.url()).pathname === '/api/me')
  await page.goto('/shares')
  await meLoaded

  const recipients = page.getByRole('table', { name: 'The recipients you may see' })
  await expect(recipients.getByRole('columnheader', { name: 'Actions' })).toBeVisible()
  const row = recipients.getByRole('row').filter({ hasText: 'partner' })
  await expect(row.getByRole('button')).toHaveCount(0)
  await expect(page.getByRole('button', { name: /Issue profile/ })).toHaveCount(0)
})

test('a_member_of_the_owner_group_sees_the_issue_profile_action', async ({ page }) => {
  await stub(page, [], RECIPIENTS, { me: { ...MEMBER, groups: ['finance'] } })
  await page.goto('/shares')

  await expect(page.getByRole('button', { name: 'Issue profile for partner' })).toBeVisible()
})

test('cancelling_posts_nothing_and_shows_no_token', async ({ page }) => {
  const posts = await stub(page, [], RECIPIENTS)
  await page.goto('/shares')
  const dialog = await openConfirm(page)

  await expect(
    dialog.getByRole('heading', { name: 'Issue a new profile for partner?' }),
  ).toBeVisible()
  await expect(dialog.getByText(/replaces any earlier one/)).toBeVisible()
  await expect(page.getByText(PROFILE.bearerToken)).toHaveCount(0)

  await dialog.getByRole('button', { name: 'Cancel' }).click()
  await expect(dialog).toHaveCount(0)
  expect(posts.tokenPosts()).toBe(0)
})

test('confirming_posts_once_and_shows_the_one_time_profile', async ({ page }) => {
  const posts = await stub(page, [], RECIPIENTS)
  await page.goto('/shares')
  const confirm = await openConfirm(page)

  await confirm.getByRole('button', { name: 'Issue profile' }).click()

  const profile = page.getByRole('dialog')
  await expect(profile.getByRole('heading', { name: 'Profile for partner', exact: true })).toBeVisible()
  await expect(profile.getByText(/shown once and cannot be read again/)).toBeVisible()
  await expect(profile.locator('pre')).toContainText(PROFILE.bearerToken)
  await expect(profile.locator('pre')).toContainText(PROFILE.endpoint)
  expect(posts.tokenPosts()).toBe(1)
})

test('copy_writes_the_profile_json_to_the_clipboard', async ({ page }) => {
  await page.addInitScript(() => {
    const w = window as unknown as { __copied: string | null }
    w.__copied = null
    Object.defineProperty(navigator, 'clipboard', {
      configurable: true,
      value: {
        writeText: async (text: string) => {
          w.__copied = text
        },
      },
    })
  })
  await stub(page, [], RECIPIENTS)
  await page.goto('/shares')
  const confirm = await openConfirm(page)
  await confirm.getByRole('button', { name: 'Issue profile' }).click()

  const profile = page.getByRole('dialog')
  await expect(profile.getByRole('heading', { name: 'Profile for partner', exact: true })).toBeVisible()
  await profile.getByRole('button', { name: 'Copy' }).click()

  await expect(page.getByText('Copied', { exact: true })).toBeVisible()
  const copied = await page.evaluate(
    () => (window as unknown as { __copied: string | null }).__copied,
  )
  expect(copied).toBe(JSON.stringify(PROFILE, null, 2))
})

test('closing_clears_the_profile', async ({ page }) => {
  await stub(page, [], RECIPIENTS)
  await page.goto('/shares')
  const confirm = await openConfirm(page)
  await confirm.getByRole('button', { name: 'Issue profile' }).click()

  const profile = page.getByRole('dialog')
  await expect(profile.locator('pre')).toContainText(PROFILE.bearerToken)
  await profile.getByRole('button', { name: 'Close' }).click()

  await expect(profile).toHaveCount(0)
  await expect(page.getByText(PROFILE.bearerToken)).toHaveCount(0)
  await expect(page.getByRole('heading', { name: 'Profile for partner', exact: true })).toHaveCount(0)
})

test('a_refused_issue_shows_the_api_sentence_in_the_confirm_dialog', async ({ page }) => {
  const sentence = 'you are not allowed to issue a profile for this recipient'
  const posts = await stub(page, [], RECIPIENTS, {
    tokenReply: { status: 403, body: { error: sentence } },
  })
  await page.goto('/shares')
  const confirm = await openConfirm(page)

  await confirm.getByRole('button', { name: 'Issue profile' }).click()

  await expect(confirm.getByRole('alert')).toContainText(sentence)
  await expect(confirm).toBeVisible()
  await expect(page.getByRole('heading', { name: 'Profile for partner', exact: true })).toHaveCount(0)
  await expect(page.getByText(PROFILE.bearerToken)).toHaveCount(0)
  expect(posts.tokenPosts()).toBe(1)
})
