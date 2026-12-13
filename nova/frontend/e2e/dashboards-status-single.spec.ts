import { expect, test, type Page, type Route } from '@playwright/test'

// `/dashboards` shows one status pill for the Superset deploy (stardelt/stardelt#3481):
// the header carries the deploy state word (`running`, `down`, …) via `statusLabel`,
// never the embed state (`embeds ok` / `framing blocked`). The framing-blocked
// explanation stays in the `EmbedNotice` card below the header.

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

const ME = {
  user: 'alice', auth_mode: 'oidc', demo: false, warehouse: 'warehouse',
  is_admin: false, groups: ['analytics'],
}

const superset = (status: string, embedState: 'allowed' | 'blocked') => ({
  id: 'superset',
  name: 'Superset',
  external_url: 'https://superset.example.test',
  status,
  embed: {
    url: 'https://superset.example.test/superset/welcome/',
    state: embedState,
    checked: 'https://superset.example.test/superset/welcome/',
  },
})

async function openDashboards(page: Page, apps: unknown[]) {
  await page.route('**/api/**', (route) => {
    const path = new URL(route.request().url()).pathname
    if (path === '/api/me') return json(route, ME)
    if (path === '/api/embeds') return json(route, apps)
    return json(route, [])
  })
  await page.goto('/dashboards')
}

const actions = (page: Page) => page.locator('header div.flex.items-center.gap-2')

test('an up Superset shows exactly one header pill reading running', async ({ page }) => {
  // The embed allows framing, so the old header showed `embeds ok` here instead.
  await openDashboards(page, [superset('up', 'allowed')])
  const bar = actions(page).first()
  await expect(bar.getByText('running', { exact: true })).toHaveCount(1)
  await expect(bar.locator(':scope > span')).toHaveCount(1)
  await expect(bar.getByText('embeds ok', { exact: true })).toHaveCount(0)
  await expect(bar.getByText('framing blocked', { exact: true })).toHaveCount(0)
})

test('a down Superset shows exactly one header pill reading down, with the framing note below', async ({ page }) => {
  await openDashboards(page, [superset('down', 'blocked')])
  const bar = actions(page).first()
  await expect(bar.getByText('down', { exact: true })).toHaveCount(1)
  await expect(bar.locator(':scope > span')).toHaveCount(1)
  await expect(bar.getByText('embeds ok', { exact: true })).toHaveCount(0)
  await expect(bar.getByText('framing blocked', { exact: true })).toHaveCount(0)
  // The embed-blocked explanation stays on the page, below the header.
  await expect(page.getByText('refuses to be embedded')).toBeVisible()
})
