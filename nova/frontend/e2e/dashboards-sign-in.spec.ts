import { expect, test, type Page, type Route } from '@playwright/test'

// `/dashboards` names the Superset sign-in step and links to its login page
// (stardelt/stardelt#4065): the embed shows Superset's own login page on a fresh
// visit, so the header links to it while the app is up.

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

test('an up Superset shows the Sign in sentence and a Sign in link to its login page', async ({ page }) => {
  await openDashboards(page, [superset('up', 'allowed')])
  await expect(page.getByText('Sign in inside Superset with your platform account.')).toBeVisible()
  await expect(page.getByRole('link', { name: 'Sign in ↗' })).toHaveAttribute(
    'href',
    'https://superset.example.test/login/?next=%2Fsuperset%2Fwelcome%2F',
  )
  await expect(page.getByRole('link', { name: 'Open in new tab ↗' })).toBeVisible()
})

test('a down Superset shows no Sign in link', async ({ page }) => {
  await openDashboards(page, [superset('down', 'allowed')])
  await expect(page.getByRole('link', { name: 'Sign in ↗' })).toHaveCount(0)
  await expect(page.getByRole('link', { name: 'Open in new tab ↗' })).toHaveCount(0)
})
