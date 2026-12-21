import { test, expect, type Page, type Route, type Locator } from '@playwright/test'

// The readable-catalog gate (#3440, slice C of #1895): a group PostgreSQL connection is
// marked readable from SQL only by an administrator. The dialog shows a `Readable from SQL`
// box only to an admin on a group postgresql connection with a database, and sends
// `readableAsCatalog: true` only then. Every `/api/**` call is stubbed, so the test
// needs no cluster.

const ADMIN = {
  user: 'alice', auth_mode: 'dev', demo: false, warehouse: 'warehouse',
  is_admin: true, groups: ['analytics'],
}

const MEMBER = {
  user: 'bob', auth_mode: 'dev', demo: false, warehouse: 'warehouse',
  is_admin: false, groups: ['analytics'],
}

const ROW = {
  name: 'crm-db', type: 'postgresql', scope: 'group', ownerGroup: 'analytics',
  config: { host: 'db.example.com', database: 'analytics' },
  secretKeys: ['user', 'password'], lastRotated: null, version: 1, sync: null,
  breakGlass: null, member: true, readableAsCatalog: true,
}

const ROW_ICEBERG = {
  name: 'ext-catalog', type: 'iceberg-rest', scope: 'group', ownerGroup: 'analytics',
  config: { uri: 'https://catalog.example.com/api/catalog', warehouse: 'splic' },
  secretKeys: ['token'], lastRotated: null, version: 1, sync: null,
  breakGlass: null, member: true, readableAsCatalog: true,
}

const ROW_DELTA = {
  name: 'delta-hive', type: 'delta', scope: 'group', ownerGroup: 'analytics',
  config: {
    hiveMetastoreUri: 'thrift://hive.example.com:9083',
    s3Endpoint: 'https://s3.example.com',
  },
  secretKeys: ['accessKey', 'secretKey'], lastRotated: null, version: 1, sync: null,
  breakGlass: null, member: true, readableAsCatalog: true,
}

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

async function openGroupPostgresDialog(page: Page, me: unknown) {
  await page.route('**/api/**', (route) => {
    const request = route.request()
    const path = new URL(request.url()).pathname
    if (path === '/api/me') return json(route, me)
    if (path === '/api/connections' && request.method() === 'GET') {
      return json(route, { connections: [], store: true })
    }
    if (path === '/api/connections' && request.method() === 'POST') {
      return json(route, ROW, 201)
    }
    return json(route, {})
  })

  await page.goto('/connections')
  await page.getByRole('button', { name: 'New connection' }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByRole('radio', { name: 'Group' }).check()
  await dialog.getByLabel('Name', { exact: true }).fill('crm-db')
  await dialog.getByLabel('Host', { exact: true }).fill('db.example.com')
  await dialog.getByLabel('User', { exact: true }).fill('etl')
  await dialog.getByLabel('Password', { exact: true }).fill('p1')
  return dialog
}

test('an administrator ticks Readable from SQL and the flag is sent (#3440)', async ({ page }) => {
  const dialog = await openGroupPostgresDialog(page, ADMIN)
  await dialog.getByLabel('Database', { exact: true }).fill('analytics')

  const box = dialog.getByLabel('Readable from SQL', { exact: true })
  await expect(box).toBeVisible()
  await box.check()

  const posted = page.waitForRequest(
    (request) => request.method() === 'POST' && new URL(request.url()).pathname === '/api/connections',
  )
  await dialog.getByRole('button', { name: 'Create connection' }).click()
  const body = (await posted).postDataJSON() as Record<string, unknown>

  expect(body.readableAsCatalog).toBe(true)
  expect(body.scope).toBe('group')
  await expect(page.getByRole('dialog')).toHaveCount(0)
})

async function openGroupIcebergDialog(page: Page, me: unknown) {
  await page.route('**/api/**', (route) => {
    const request = route.request()
    const path = new URL(request.url()).pathname
    if (path === '/api/me') return json(route, me)
    if (path === '/api/connections' && request.method() === 'GET') {
      return json(route, { connections: [], store: true })
    }
    if (path === '/api/connections' && request.method() === 'POST') {
      return json(route, ROW_ICEBERG, 201)
    }
    return json(route, {})
  })

  await page.goto('/connections')
  await page.getByRole('button', { name: 'New connection' }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByRole('radio', { name: 'Group' }).check()
  await dialog.getByRole('combobox', { name: 'Type', exact: true }).selectOption('iceberg-rest')
  await dialog.getByLabel('Name', { exact: true }).fill('ext-catalog')
  await dialog.getByLabel('Catalog URI', { exact: true }).fill('https://catalog.example.com/api/catalog')
  await dialog.getByLabel('Warehouse', { exact: true }).fill('splic')
  await dialog.locator('input[type="password"]').fill('t')
  return dialog
}

test('an administrator ticks Readable from SQL for an iceberg-rest connection (#3677)', async ({ page }) => {
  const dialog = await openGroupIcebergDialog(page, ADMIN)

  const box = dialog.getByLabel('Readable from SQL', { exact: true })
  await expect(box).toBeVisible()
  await box.check()

  const posted = page.waitForRequest(
    (request) => request.method() === 'POST' && new URL(request.url()).pathname === '/api/connections',
  )
  await dialog.getByRole('button', { name: 'Create connection' }).click()
  const body = (await posted).postDataJSON() as Record<string, unknown>

  expect(body.readableAsCatalog).toBe(true)
  expect(body.type).toBe('iceberg-rest')
  expect(body.config).toEqual({
    uri: 'https://catalog.example.com/api/catalog',
    warehouse: 'splic',
  })
  await expect(page.getByRole('dialog')).toHaveCount(0)
})

test('a group member sees no Readable from SQL box for an iceberg-rest connection (#3677)', async ({ page }) => {
  const dialog = await openGroupIcebergDialog(page, MEMBER)

  await expect(dialog.getByLabel('Readable from SQL', { exact: true })).toHaveCount(0)
})

test('a group member sees no Readable from SQL box (#3440)', async ({ page }) => {
  const dialog = await openGroupPostgresDialog(page, MEMBER)
  await dialog.getByLabel('Database', { exact: true }).fill('analytics')

  await expect(dialog.getByLabel('Readable from SQL', { exact: true })).toHaveCount(0)
})

async function openGroupDeltaDialog(page: Page, me: unknown) {
  await page.route('**/api/**', (route) => {
    const request = route.request()
    const path = new URL(request.url()).pathname
    if (path === '/api/me') return json(route, me)
    if (path === '/api/connections' && request.method() === 'GET') {
      return json(route, { connections: [], store: true })
    }
    if (path === '/api/connections' && request.method() === 'POST') {
      return json(route, ROW_DELTA, 201)
    }
    return json(route, {})
  })

  await page.goto('/connections')
  await page.getByRole('button', { name: 'New connection' }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByRole('radio', { name: 'Group' }).check()
  await dialog.getByRole('combobox', { name: 'Type', exact: true }).selectOption('delta')
  await dialog.getByLabel('Name', { exact: true }).fill('delta-hive')
  await dialog.getByLabel('Hive metastore URI', { exact: true }).fill('thrift://hive.example.com:9083')
  return dialog
}

async function fillDeltaS3(dialog: Locator) {
  await dialog.getByLabel('S3 endpoint', { exact: true }).fill('https://s3.example.com')
  await dialog.getByLabel('Access key', { exact: true }).fill('key')
  await dialog.getByLabel('Secret key', { exact: true }).fill('secret')
}

test('an administrator ticks Readable from SQL for a delta connection (#3799)', async ({ page }) => {
  const dialog = await openGroupDeltaDialog(page, ADMIN)
  await fillDeltaS3(dialog)

  const box = dialog.getByLabel('Readable from SQL', { exact: true })
  await expect(box).toBeVisible()
  await box.check()

  const posted = page.waitForRequest(
    (request) => request.method() === 'POST' && new URL(request.url()).pathname === '/api/connections',
  )
  await dialog.getByRole('button', { name: 'Create connection' }).click()
  const body = (await posted).postDataJSON() as Record<string, unknown>

  expect(body.readableAsCatalog).toBe(true)
  expect(body.type).toBe('delta')
  expect(body.config).toEqual({
    hiveMetastoreUri: 'thrift://hive.example.com:9083',
    s3Endpoint: 'https://s3.example.com',
  })
  expect(body.secret).toEqual({ accessKey: 'key', secretKey: 'secret' })
  await expect(page.getByRole('dialog')).toHaveCount(0)
})

test('an administrator without delta S3 settings sees no Readable from SQL box (#3901)', async ({ page }) => {
  const dialog = await openGroupDeltaDialog(page, ADMIN)

  await expect(dialog.getByLabel('Readable from SQL', { exact: true })).toHaveCount(0)
})

test('a group member sees no Readable from SQL box for a delta connection (#3799)', async ({ page }) => {
  const dialog = await openGroupDeltaDialog(page, MEMBER)

  await expect(dialog.getByLabel('Readable from SQL', { exact: true })).toHaveCount(0)
})

test('an administrator without a database sees no Readable from SQL box (#3440)', async ({ page }) => {
  const dialog = await openGroupPostgresDialog(page, ADMIN)

  await expect(dialog.getByLabel('Readable from SQL', { exact: true })).toHaveCount(0)
})
