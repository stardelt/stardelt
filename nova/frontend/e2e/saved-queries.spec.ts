import { test, expect, type Route } from '@playwright/test'

// The saved queries in the SQL editor (stardelt-nova#582): a named statement is opened
// with a click, deleted only after a confirmation that names it, and the panel says what
// the API said when there is no state store. A query can be shared with a group
// (stardelt-nova#739): the owner sees Share and Unshare, a row shared with the caller is
// read-only.

const ROWS = [
  { id: 1, title: 'Daily trips', sql: 'select 1', warehouse: '', created_at: 0, updated_at: 0, owner_sub: 'e2e', shared_with: [] },
  { id: 2, title: 'Nightly rollup', sql: 'select 2', warehouse: '', created_at: 0, updated_at: 0, owner_sub: 'e2e', shared_with: [] },
]

// The dev server answers `/api/me` without `groups`; the share dialog needs some.
const ME = { user: 'e2e', auth_mode: 'static-dev', demo: false, warehouse: '', groups: ['sales', 'admins'] }

const json = (route: Route, body: unknown, status = 200) =>
  route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

test('a saved query opens in the editor, and delete asks by name', async ({ page }) => {
  let deletes = 0
  await page.route('**/api/saved-queries', (route) => json(route, ROWS))
  await page.route('**/api/saved-queries/*', (route) => {
    if (route.request().method() !== 'DELETE') return json(route, { error: 'not found' }, 404)
    deletes++
    return route.fulfill({ status: 204, body: '' })
  })

  await page.addInitScript(() => localStorage.setItem('stardelt-nova:theme', 'silver'))
  await page.goto('/query')
  await expect(page.getByRole('button', { name: 'Daily trips', exact: true })).toBeVisible()
  await expect(page.getByRole('button', { name: 'Nightly rollup', exact: true })).toBeVisible()

  await page.getByRole('button', { name: 'Daily trips', exact: true }).click()
  await expect(page.getByLabel('SQL query')).toHaveValue('select 1')

  await page.getByRole('button', { name: 'Delete “Daily trips”' }).click()
  await expect(page.getByRole('dialog').getByRole('heading', { name: 'Delete “Daily trips”?' })).toBeVisible()
  // The destructive Button paints from the theme's --destructive (#2866): Silver's --c-bad.
  await expect(page.getByRole('dialog').getByRole('button', { name: 'Delete', exact: true }))
    .toHaveCSS('color', 'rgb(185, 28, 28)')
  await page.keyboard.press('Escape')
  await expect(page.getByRole('dialog')).toHaveCount(0)
  await expect(page.getByRole('button', { name: 'Daily trips', exact: true })).toBeVisible()

  await page.getByRole('button', { name: 'Delete “Daily trips”' }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Delete', exact: true }).click()
  await expect(page.getByText('Deleted “Daily trips”.')).toBeVisible()
  expect(deletes).toBe(1)
})

test('my own saved query is shared with a group from the pane', async ({ page }) => {
  await page.route('**/api/me', (route) => json(route, ME))
  await page.route('**/api/saved-queries', (route) => json(route, [ROWS[0]]))
  await page.route('**/api/saved-queries/*/share', async (route) => {
    expect(route.request().method()).toBe('POST')
    expect(route.request().postDataJSON()).toEqual({ group: 'sales' })
    await route.fulfill({ status: 204, body: '' })
  })

  await page.goto('/query')
  await page.getByRole('button', { name: 'Share', exact: true }).click()
  await expect(page.getByRole('dialog').getByRole('heading', { name: 'Share “Daily trips”' })).toBeVisible()
  await page.getByLabel('Share with group').selectOption('sales')
  await page.getByRole('dialog').getByRole('button', { name: 'Share', exact: true }).click()
  await expect(page.getByText('Shared “Daily trips” with sales.')).toBeVisible()
})

test("somebody else's saved query is read-only", async ({ page }) => {
  await page.route('**/api/me', (route) => json(route, ME))
  await page.route('**/api/saved-queries', (route) =>
    json(route, [
      { ...ROWS[0], owner_sub: 'someone-else', shared_with: ['sales'] },
    ]),
  )

  await page.goto('/query')
  await expect(page.getByText('shared with sales')).toBeVisible()
  await expect(page.getByText('shared with you')).toBeVisible()
  await expect(page.getByRole('button', { name: 'Delete “Daily trips”' })).toHaveCount(0)
})

test('without a state store the panel shows the API sentence and offers no save', async ({ page }) => {
  await page.route('**/api/saved-queries', (route) =>
    json(route, { error: "this needs Nova's database, and this installation has none; ask your administrator" }, 503),
  )

  await page.goto('/query')
  await expect(page.getByText("this needs Nova's database, and this installation has none; ask your administrator")).toBeVisible()
  await expect(page.getByRole('button', { name: 'Save query' })).toBeDisabled()
})

// The three saved-query dialogs are keyboard only (stardelt/stardelt#2843): the openers
// take Enter, Tab reaches the primary action, Escape closes and focus returns to the
// opener. The native dialogs ignored a press on the backdrop; the generated ones do too.

test('the save dialog is keyboard only and a backdrop press leaves it open', async ({ page }) => {
  await page.route('**/api/saved-queries', (route) => json(route, []))

  await page.goto('/query')
  const opener = page.getByRole('button', { name: 'Save query', exact: true })
  await opener.focus()
  await page.keyboard.press('Enter')

  const dialog = page.getByRole('dialog', { name: 'Save this query' })
  await expect(dialog).toBeVisible()
  await expect(dialog.getByLabel('Query title')).toBeFocused()
  await page.keyboard.type('Daily trips')
  await page.keyboard.press('Tab')
  await expect(dialog.getByRole('button', { name: 'Save', exact: true })).toBeFocused()

  await page.mouse.click(8, 8)
  await expect(dialog).toBeVisible()

  await page.keyboard.press('Escape')
  await expect(dialog).toHaveCount(0)
  await expect(opener).toBeFocused()
})

test('the delete dialog is keyboard only and a backdrop press leaves it open', async ({ page }) => {
  await page.route('**/api/saved-queries', (route) => json(route, [ROWS[0]]))

  await page.goto('/query')
  const opener = page.getByRole('button', { name: 'Delete “Daily trips”', exact: true })
  await opener.focus()
  await page.keyboard.press('Enter')

  const dialog = page.getByRole('dialog', { name: 'Delete “Daily trips”?' })
  await expect(dialog).toBeVisible()
  // Cancel is focused first, so the destructive action is one Shift+Tab away.
  await expect(dialog.getByRole('button', { name: 'Cancel', exact: true })).toBeFocused()
  await page.keyboard.press('Shift+Tab')
  await expect(dialog.getByRole('button', { name: 'Delete', exact: true })).toBeFocused()

  await page.mouse.click(8, 8)
  await expect(dialog).toBeVisible()

  await page.keyboard.press('Escape')
  await expect(dialog).toHaveCount(0)
  await expect(opener).toBeFocused()
})

test('the share dialog is keyboard only and a backdrop press leaves it open', async ({ page }) => {
  await page.route('**/api/me', (route) => json(route, ME))
  await page.route('**/api/saved-queries', (route) => json(route, [ROWS[0]]))

  await page.goto('/query')
  const opener = page.getByRole('button', { name: 'Share', exact: true })
  await opener.focus()
  await page.keyboard.press('Enter')

  const dialog = page.getByRole('dialog', { name: 'Share “Daily trips”' })
  await expect(dialog).toBeVisible()
  // The group picker is focused first, so the Share button is one Tab away.
  await expect(dialog.getByLabel('Share with group')).toBeFocused()
  await page.keyboard.press('Tab')
  await expect(dialog.getByRole('button', { name: 'Share', exact: true })).toBeFocused()

  await page.mouse.click(8, 8)
  await expect(dialog).toBeVisible()

  await page.keyboard.press('Escape')
  await expect(dialog).toHaveCount(0)
  await expect(opener).toBeFocused()
})
