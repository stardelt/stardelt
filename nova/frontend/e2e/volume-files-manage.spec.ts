   import { test, expect, type Page, type Route } from '@playwright/test'

   // Managing a volume's files (stardelt/stardelt#93 slice 3): delete with a confirmation, a new
   // folder, several files at once, and copy path. The folder view itself is #3069's.

   const ME = { user: 'e2e', auth_mode: 'static-dev', demo: false, warehouse: '', groups: ['visitors'] }

   const json = (route: Route, body: unknown, status = 200) =>
     route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) })

   const ROOT = {
     prefix: '',
     folders: ['raw/'],
     files: [{ path: 'sample-orders.csv', size: 412, lastModified: '2026-12-03T11:12:00.000Z' }],
     nextCursor: null,
   }

   type MoveAnswer = { status?: number; body: Record<string, unknown> }

   /** The shell, one volume `landing` with `verbs`, its root listing, and every write recorded. */
   async function stub(
     page: Page,
     verbs: string[],
     writes: string[],
     onMove?: (body: { from: string; to: string; overwrite?: boolean }) => MoveAnswer | Promise<MoveAnswer>,
     lists?: string[],
   ) {
     await page.route('**/api/**', async (route) => {
       const request = route.request()
       const url = new URL(request.url())
       if (url.pathname === '/api/me') return json(route, ME)
       if (url.pathname === '/api/volumes')
         return json(route, [{ name: 'landing', catalog: 'playground', purpose: 'data', verbs }])
       if (url.pathname === '/api/volumes/landing/list') {
         lists?.push(url.search)
         return json(route, url.searchParams.get('prefix') ? { ...ROOT, prefix: url.searchParams.get('prefix'), folders: [], files: [] } : ROOT)
       }
       if (url.pathname === '/api/volumes/landing/move' && request.method() === 'POST') {
         const body = request.postDataJSON() as { from: string; to: string; overwrite?: boolean }
         writes.push(`POST /api/volumes/landing/move ${JSON.stringify(body)}`)
         const answer = await (onMove?.(body) ?? {
           body: { from: body.from, to: body.to, moved: [{ from: body.from, to: body.to }] },
         })
         return json(route, answer.body, answer.status ?? 200)
       }
       if (url.pathname.startsWith('/api/volumes/landing/files/') && request.method() !== 'GET') {
         writes.push(`${request.method()} ${url.pathname}`)
         if (request.method() === 'DELETE') return route.fulfill({ status: 204 })
         return json(route, { path: url.pathname, size: 1 }, 201)
       }
       if (url.pathname === '/api/settings') return json(route, {})
       if (url.pathname === '/api/catalog/catalogs') return json(route, { catalogs: [], default: 'warehouse' })
       return json(route, [])
     })
   }

   test('a_writer_deletes_a_file_after_confirming', async ({ page }) => {
     const writes: string[] = []
     await stub(page, ['read', 'write'], writes)
     await page.goto('/volumes/landing')
     await page.getByRole('button', { name: 'Delete sample-orders.csv' }).click()
     const dialog = page.getByRole('dialog', { name: 'Delete “sample-orders.csv”?' })
     await expect(dialog).toBeVisible()
     await expect(dialog.getByRole('button', { name: 'Cancel' })).toBeFocused()
     await dialog.getByRole('button', { name: 'Delete' }).click()
     await expect(dialog).toHaveCount(0)
     expect(writes).toEqual(['DELETE /api/volumes/landing/files/sample-orders.csv'])
   })

   test('a_reader_sees_no_delete_no_move_no_new_folder_and_can_copy_a_path', async ({ page }) => {
     await page.addInitScript(() => {
       const w = window as unknown as { copied?: string }
       Object.defineProperty(navigator, 'clipboard', {
         value: { writeText: async (text: string) => { w.copied = text } },
       })
     })
     await stub(page, ['read'], [])
     await page.goto('/volumes/landing')
     await expect(page.getByRole('link', { name: 'Download sample-orders.csv' })).toBeVisible()
     await expect(page.getByRole('button', { name: 'Delete sample-orders.csv' })).toHaveCount(0)
     await expect(page.getByRole('button', { name: 'Move sample-orders.csv' })).toHaveCount(0)
     await expect(page.getByRole('button', { name: 'Move raw' })).toHaveCount(0)
     await expect(page.getByRole('button', { name: 'New folder' })).toHaveCount(0)
     await page.getByRole('button', { name: 'Copy the path of sample-orders.csv' }).click()
     await expect.poll(() => page.evaluate(() => (window as unknown as { copied?: string }).copied)).toBe('sample-orders.csv')
   })

   test('a_writer_moves_a_file_and_can_ask_to_overwrite', async ({ page }) => {
     const writes: string[] = []
     await stub(page, ['read', 'write'], writes)
     await page.goto('/volumes/landing')
     await page.getByRole('button', { name: 'Move sample-orders.csv' }).click()
     const dialog = page.getByRole('dialog', { name: 'Move “sample-orders.csv”' })
     await expect(dialog).toBeVisible()
     const field = dialog.getByRole('textbox', { name: 'Destination' })
     await expect(field).toHaveValue('sample-orders.csv')
     await expect(dialog.getByRole('button', { name: 'Move' })).toBeDisabled()
     await field.fill('archive/orders.csv')
     await dialog.getByRole('checkbox', { name: 'Replace existing files' }).check()
     await dialog.getByRole('button', { name: 'Move' }).click()
     await expect(dialog).toHaveCount(0)
     expect(writes).toEqual([
       'POST /api/volumes/landing/move {"from":"sample-orders.csv","to":"archive/orders.csv","overwrite":true}',
     ])
   })

   test('a_writer_moves_a_file_into_a_folder_path_keeping_its_name', async ({ page }) => {
     const writes: string[] = []
     await stub(page, ['read', 'write'], writes)
     await page.goto('/volumes/landing')
     await page.getByRole('button', { name: 'Move sample-orders.csv' }).click()
     const dialog = page.getByRole('dialog', { name: 'Move “sample-orders.csv”' })
     const field = dialog.getByRole('textbox', { name: 'Destination' })
     await field.fill('archive/')
     await dialog.getByRole('button', { name: 'Move' }).click()
     await expect(dialog).toHaveCount(0)
     expect(writes).toEqual([
       'POST /api/volumes/landing/move {"from":"sample-orders.csv","to":"archive/sample-orders.csv","overwrite":false}',
     ])
   })

   test('a_writer_moves_a_folder_and_the_destination_gets_its_slash', async ({ page }) => {
     const writes: string[] = []
     await stub(page, ['read', 'write'], writes)
     await page.goto('/volumes/landing')
     await page.getByRole('button', { name: 'Move raw' }).click()
     const dialog = page.getByRole('dialog', { name: 'Move “raw”' })
     await expect(dialog).toBeVisible()
     const field = dialog.getByRole('textbox', { name: 'Destination' })
     await expect(field).toHaveValue('raw/')
     await field.fill('archive/raw')
     await dialog.getByRole('button', { name: 'Move' }).click()
     await expect(dialog).toHaveCount(0)
     expect(writes).toEqual([
       'POST /api/volumes/landing/move {"from":"raw/","to":"archive/raw/","overwrite":false}',
     ])
   })

   test('a_refused_move_keeps_the_dialog_open_with_the_error', async ({ page }) => {
     const writes: string[] = []
     await stub(page, ['read', 'write'], writes, () => ({
       status: 409,
       body: { error: 'volume landing already has archive/orders.csv; retry with overwrite to replace it', code: 'file_exists' },
     }))
     await page.goto('/volumes/landing')
     await page.getByRole('button', { name: 'Move sample-orders.csv' }).click()
     const dialog = page.getByRole('dialog', { name: 'Move “sample-orders.csv”' })
     await dialog.getByRole('textbox', { name: 'Destination' }).fill('archive/orders.csv')
     await dialog.getByRole('button', { name: 'Move' }).click()
     await expect(dialog).toBeVisible()
     await expect(dialog.getByText('That path already exists in landing. Tick “Replace existing files” to replace it.')).toBeVisible()
     expect(writes).toEqual([
       'POST /api/volumes/landing/move {"from":"sample-orders.csv","to":"archive/orders.csv","overwrite":false}',
     ])
   })

   test('a_move_shows_the_busy_button_and_a_refused_path_clears_when_edited', async ({ page }) => {
     const writes: string[] = []
     let answer: MoveAnswer = {
       status: 400,
       body: { error: 'the path has an empty, "." or ".." segment', code: 'bad_path' },
     }
     await stub(page, ['read', 'write'], writes, async () => {
       if (answer.status !== 400) await new Promise((resolve) => setTimeout(resolve, 400))
       return answer
     })
     await page.goto('/volumes/landing')
     await page.getByRole('button', { name: 'Move sample-orders.csv' }).click()
     const dialog = page.getByRole('dialog', { name: 'Move “sample-orders.csv”' })
     const field = dialog.getByRole('textbox', { name: 'Destination' })
     await field.fill('a/../b.csv')
     await dialog.getByRole('button', { name: 'Move' }).click()
     await expect(dialog).toBeVisible()
     await expect(dialog.getByText('That destination path is not valid. Check it and try again.')).toBeVisible()
     await field.fill('renamed.csv')
     await expect(dialog.getByText('That destination path is not valid. Check it and try again.')).toHaveCount(0)
     answer = {
       body: { from: 'sample-orders.csv', to: 'renamed.csv', moved: [{ from: 'sample-orders.csv', to: 'renamed.csv' }] },
     }
     await dialog.getByRole('button', { name: 'Move' }).click()
     await expect(dialog.getByRole('button', { name: 'Moving…' })).toBeDisabled()
     await expect(dialog).toHaveCount(0)
     expect(writes).toEqual([
       'POST /api/volumes/landing/move {"from":"sample-orders.csv","to":"a/../b.csv","overwrite":false}',
       'POST /api/volumes/landing/move {"from":"sample-orders.csv","to":"renamed.csv","overwrite":false}',
     ])
   })

   test('a_move_dialog_closes_on_escape', async ({ page }) => {
     await stub(page, ['read', 'write'], [])
     await page.goto('/volumes/landing')
     await page.getByRole('button', { name: 'Move sample-orders.csv' }).click()
     const dialog = page.getByRole('dialog', { name: 'Move “sample-orders.csv”' })
     await expect(dialog).toBeVisible()
     await page.keyboard.press('Escape')
     await expect(dialog).toHaveCount(0)
   })

   test('a_partial_folder_move_keeps_the_dialog_open_and_editing_the_destination_clears_overwrite', async ({ page }) => {
     const writes: string[] = []
     const lists: string[] = []
     let attempts = 0
     await stub(page, ['read', 'write'], writes, (body) => {
       attempts += 1
       if (attempts === 1) return {
         status: 502,
         body: {
           error: 'the move stopped after 1 of 2 objects; raw/b.txt did not move',
           code: 'move_partial',
           moved: 1,
           failed: 'raw/b.txt',
         },
       }
       return { body: { from: 'raw/', to: body.to, moved: [{ from: 'raw/a.txt', to: `${body.to}a.txt` }] } }
     }, lists)
     await page.goto('/volumes/landing')
     await expect.poll(() => lists.length).toBe(1)
     await page.getByRole('button', { name: 'Move raw' }).click()
     const dialog = page.getByRole('dialog', { name: 'Move “raw”' })
     const field = dialog.getByRole('textbox', { name: 'Destination' })
     const overwrite = dialog.getByRole('checkbox', { name: 'Replace existing files' })
     await field.fill('archive/raw')
     await dialog.getByRole('button', { name: 'Move' }).click()
     await expect(dialog).toBeVisible()
     await expect(dialog.getByText('The move stopped partway. Check the folder and try again.')).toBeVisible()
     await expect(overwrite).not.toBeChecked()
     await expect.poll(() => lists.length).toBeGreaterThan(1)
     await overwrite.check()
     await field.fill('archive/other')
     await expect(overwrite).not.toBeChecked()
     await dialog.getByRole('button', { name: 'Move' }).click()
     await expect(dialog).toHaveCount(0)
     expect(writes).toEqual([
       'POST /api/volumes/landing/move {"from":"raw/","to":"archive/raw/","overwrite":false}',
       'POST /api/volumes/landing/move {"from":"raw/","to":"archive/other/","overwrite":false}',
     ])
   })

   test('a_folder_move_over_the_cap_shows_the_limit', async ({ page }) => {
     const writes: string[] = []
     await stub(page, ['read', 'write'], writes, () => ({
       status: 400,
       body: { error: 'a folder move may touch at most 200 objects; split the move into smaller ones', code: 'too_many_objects' },
     }))
     await page.goto('/volumes/landing')
     await page.getByRole('button', { name: 'Move raw' }).click()
     const dialog = page.getByRole('dialog', { name: 'Move “raw”' })
     await dialog.getByRole('textbox', { name: 'Destination' }).fill('archive/raw')
     await dialog.getByRole('button', { name: 'Move' }).click()
     await expect(dialog).toBeVisible()
     await expect(dialog.getByText('A folder move can hold at most 200 files. Split it into smaller moves.')).toBeVisible()
     expect(writes).toEqual([
       'POST /api/volumes/landing/move {"from":"raw/","to":"archive/raw/","overwrite":false}',
     ])
   })

   test('a_new_folder_opens_by_name_and_refuses_a_slash', async ({ page }) => {
     await stub(page, ['read', 'write'], [])
     await page.goto('/volumes/landing')
     await page.getByRole('button', { name: 'New folder' }).click()
     const field = page.getByRole('textbox', { name: 'Folder name' })
     await field.fill('a/b')
     await expect(page.getByText('A folder name has no "/".')).toBeVisible()
     await expect(page.getByRole('button', { name: 'Open folder' })).toBeDisabled()
     await field.fill('2026-12')
     await page.getByRole('button', { name: 'Open folder' }).click()
     await expect(page).toHaveURL(/\/volumes\/landing\?prefix=2026-12%2F$/)
     await expect(page.getByText('This folder is empty')).toBeVisible()
   })

   test('several_files_upload_one_after_another_into_the_open_folder', async ({ page }) => {
     const writes: string[] = []
     await stub(page, ['read', 'write'], writes)
     await page.goto('/volumes/landing?prefix=raw%2F')
     await page.getByLabel('Choose files to upload').setInputFiles([
       { name: 'a.csv', mimeType: 'text/csv', buffer: Buffer.from('a\n') },
       { name: 'b.csv', mimeType: 'text/csv', buffer: Buffer.from('b\n') },
     ])
     await expect.poll(() => writes).toEqual([
       'PUT /api/volumes/landing/files/raw/a.csv',
       'PUT /api/volumes/landing/files/raw/b.csv',
     ])
   })
   
