import { test, expect, type Page, type Route } from '@playwright/test'

// The Agent tools page (#4137 slice 3): the administrator's policy for the managed MCP tools
// and web_fetch, plus the recent web_fetch audit rows. Every `/api/**` call is stubbed.

const ADMIN = {
  user: 'alice',
  auth_mode: 'oidc',
  demo: false,
  warehouse: 'warehouse',
  is_admin: true,
  groups: ['admins'],
}

const MEMBER = {
  user: 'bob',
  auth_mode: 'oidc',
  demo: false,
  warehouse: 'warehouse',
  is_admin: false,
  groups: ['analytics'],
}

const UPDATED_AT = Date.parse('2026-11-14T11:30:00Z')

const POLICY = {
  policy: {
    disabledTools: [],
    webFetch: { mode: 'allowlist', domains: ['stardelt.io', 'docs.python.org'] },
  },
  tools: [
    { name: 'catalog_list', class: 'metadata', description: 'List catalogs', enabled: true, locked: false },
    { name: 'sql_read', class: 'data', description: 'Run a read-only SQL query', enabled: true, locked: false },
    { name: 'web_fetch', class: 'read', description: 'Fetch a public web page', enabled: true, locked: false },
    { name: 'harness_config', class: 'read', description: 'Read the managed harness config', enabled: true, locked: true },
  ],
  updatedBy: 'alice',
  updatedAt: UPDATED_AT,
}

const CALLS = {
  calls: [
    {
      atMs: UPDATED_AT,
      sub: 'alice',
      client: 'claude-code',
      tool: 'web_fetch',
      status: 'ok',
      durationMs: 320,
      argumentsSha256: 'a'.repeat(64),
      target: 'https://docs.python.org/3/',
    },
    {
      atMs: UPDATED_AT - 60_000,
      sub: 'bob',
      tool: 'web_fetch',
      status: 'error',
      durationMs: 1500,
      argumentsSha256: 'b'.repeat(64),
    },
  ],
}

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

async function stub(page: Page, me: unknown = ADMIN) {
  await page.route('**/api/**', (route) => {
    const path = new URL(route.request().url()).pathname
    if (path === '/api/me') return json(route, me)
    if (path === '/api/settings') return json(route, {})
    if (path === '/api/ask/runs') return json(route, { runs: [] })
    if (path === '/api/admin/agent-tools') return json(route, POLICY)
    if (path === '/api/admin/mcp-audit') return json(route, CALLS)
    return json(route, [])
  })
}

test('loads the policy, edits it and saves the whole body', async ({ page }) => {
  const bodies: unknown[] = []
  const auditUrls: string[] = []
  await page.route('**/api/me', (route) => json(route, ADMIN))
  await page.route('**/api/settings', (route) => json(route, {}))
  await page.route('**/api/ask/runs', (route) => json(route, { runs: [] }))
  await page.route('**/api/admin/mcp-audit**', (route) => {
    auditUrls.push(route.request().url())
    return json(route, CALLS)
  })
  await page.route('**/api/admin/agent-tools', (route) => {
    if (route.request().method() === 'PUT') {
      bodies.push(route.request().postDataJSON())
      return json(route, {
        ...POLICY,
        policy: (route.request().postDataJSON() as { disabledTools: string[]; webFetch: unknown }).disabledTools
          ? {
              disabledTools: bodies.length ? (bodies[0] as { disabledTools: string[] }).disabledTools : [],
              webFetch: (bodies[0] as { webFetch: unknown }).webFetch,
            }
          : POLICY.policy,
      })
    }
    return json(route, POLICY)
  })

  await page.goto('/admin/agent-tools')
  await expect(page.getByRole('heading', { name: 'Agent tools' })).toBeVisible()
  await expect(page.getByText(/Last saved by alice/)).toBeVisible()
  await expect(page.getByText('4 of 4 tools enabled')).toBeVisible()

  // The web_fetch audit card asked for the newest 25 web_fetch calls.
  await expect(page.getByRole('cell', { name: 'https://docs.python.org/3/', exact: true })).toBeVisible()
  expect(auditUrls.some((url) => {
    const params = new URL(url).searchParams
    return params.get('tool') === 'web_fetch' && params.get('limit') === '25'
  })).toBe(true)

  // Toggle one tool off and keep the locked tool disabled in the UI.
  const sqlRead = page.getByRole('switch', { name: 'Enable sql_read' })
  await expect(sqlRead).toHaveAttribute('aria-checked', 'true')
  await sqlRead.click()
  await expect(sqlRead).toHaveAttribute('aria-checked', 'false')
  await expect(page.getByRole('switch', { name: 'Enable harness_config' })).toBeDisabled()

  // Public HTTPS shows the warning; going back to Allowlist brings the allowlist editor back.
  await page.getByRole('button', { name: 'Public HTTPS' }).click()
  await expect(page.getByRole('alert').filter({ hasText: 'Public HTTPS' })).toBeVisible()
  await expect(page.getByRole('button', { name: 'Add domain' })).toHaveCount(0)
  await page.getByRole('button', { name: 'Allowlist' }).click()
  await expect(page.getByRole('button', { name: 'Add domain' })).toBeVisible()

  // Presets replace the allowlist.
  await page.getByRole('button', { name: 'Data & ML' }).click()
  await expect(page.getByRole('button', { name: 'Remove kaggle.com' })).toBeVisible()
  await expect(page.getByRole('button', { name: 'Remove docs.python.org' })).toHaveCount(0)

  // Inline validation rejects an internal hostname; a valid one is normalized and added.
  const domainInput = page.getByLabel('Add a domain')
  await domainInput.fill('localhost')
  await page.getByRole('button', { name: 'Add domain' }).click()
  await expect(page.getByText('Internal hostnames are not allowed.')).toBeVisible()
  await domainInput.fill('  Example.COM ')
  await page.getByRole('button', { name: 'Add domain' }).click()
  await expect(page.getByRole('button', { name: 'Remove example.com' })).toBeVisible()

  // Remove a chip.
  await page.getByRole('button', { name: 'Remove github.com' }).click()
  await expect(page.getByRole('button', { name: 'Remove github.com' })).toHaveCount(0)

  await page.getByRole('button', { name: 'Save changes' }).click()
  await expect.poll(() => bodies.length).toBe(1)
  expect(bodies[0]).toEqual({
    disabledTools: ['sql_read'],
    webFetch: {
      mode: 'allowlist',
      domains: ['pypi.org', 'raw.githubusercontent.com', 'kaggle.com', 'example.com'],
    },
  })
  await expect(page.getByText('Saved', { exact: true })).toBeVisible()
})

test('a non-admin sees the RequireAdmin gate', async ({ page }) => {
  await stub(page, MEMBER)
  await page.goto('/admin/agent-tools')
  await expect(page.getByRole('heading', { name: 'Platform administration' })).toBeVisible()
  await expect(page.getByText('This view is for platform administrators.')).toBeVisible()
})

test('a 503 from the policy endpoint shows the ErrorBox', async ({ page }) => {
  await page.route('**/api/me', (route) => json(route, ADMIN))
  await page.route('**/api/settings', (route) => json(route, {}))
  await page.route('**/api/ask/runs', (route) => json(route, { runs: [] }))
  await page.route('**/api/admin/mcp-audit**', (route) => json(route, { calls: [] }))
  await page.route('**/api/admin/agent-tools', (route) =>
    json(route, { error: 'Nova has no state store' }, 503),
  )
  await page.goto('/admin/agent-tools')
  const alert = page.getByRole('alert').filter({ hasText: 'Nova has no state store' })
  await expect(alert).toBeVisible()
  await expect(alert.getByRole('button', { name: 'Retry' })).toBeVisible()
})
