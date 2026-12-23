import { test, expect, type Page, type Route } from '@playwright/test'

// The Proposals page (stardelt/stardelt#123 slice 1): the failed `wap` runs whose audit
// branch is still there, one row each, with the evidence a reviewer reads. Read-only: the
// page never writes, and it asks for the checks of the pipeline's `wap` runs only — the
// direct pipeline's checks endpoint must never be called.

const ME = { user: 'e2e', auth_mode: 'static-dev', demo: false, warehouse: '', groups: ['sales'] }

const json = (route: Route, body: unknown) =>
  route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(body) })

/** The run whose audit branch is still there: the one proposal. */
const TRAINING_A = 'scheduled__2026-12-01T02:00:00+00:00'
/** A failed `wap` run that left no branch: not a proposal. */
const TRAINING_B = 'scheduled__2026-11-30T02:00:00+00:00'
/** A failed run of a direct pipeline: its checks are never requested at all. */
const DIRECT = 'scheduled__2026-11-29T02:00:00+00:00'

const PIPELINES = {
  pipelines: [
    { namespace: 'stardelt', name: 'training', ownerGroup: 'sales', publish: 'wap', canEdit: true },
    {
      namespace: 'stardelt',
      name: 'direct-one',
      ownerGroup: 'sales',
      publish: 'direct',
      canEdit: true,
    },
  ],
}

function run(name: string, runId: string, state = 'failed') {
  return {
    namespace: 'stardelt',
    name,
    ownerGroup: 'sales',
    kind: 'pipeline',
    runId,
    state,
    type: 'scheduled',
    logicalDate: null,
    startedAt: '2026-12-01T02:00:00Z',
    endedAt: '2026-12-01T02:04:00Z',
    durationSeconds: 240,
    triggeredBy: 'scheduler',
    note: null,
  }
}

const RUNS = {
  runs: [run('training', TRAINING_A), run('training', TRAINING_B), run('direct-one', DIRECT)],
  groups: ['sales'],
}

/** The evidence of the one proposal: a blocking check that saw rows, one that passed. */
const PROPOSAL_CHECKS = {
  checks: [
    { task: 'quality', name: 'no_null_customer', severity: 'error', rows: 3, passed: false },
    { task: 'quality', name: 'unique_id', severity: 'error', rows: 0, passed: true },
  ],
  auditBranch: 'audit_abc123',
  auditedTables: ['gold.shop.orders'],
}

/** A failed run whose checks carry no `auditBranch`: it renders no row. */
const NO_BRANCH_CHECKS = {
  checks: [{ task: 'quality', name: 'unique_id', severity: 'error', rows: 0, passed: true }],
}

/** Every runs and checks path the page asked for; the assertions read it after the row settles. */
type Calls = { checks: string[]; runs: string[] }

async function stub(
  page: Page,
  checksFor: (runId: string) => unknown,
  runs: unknown = RUNS,
  pipelines: unknown = PIPELINES,
): Promise<Calls> {
  const calls: Calls = { checks: [], runs: [] }
  await page.route('**/api/**', (route) => {
    const url = new URL(route.request().url())
    if (url.pathname === '/api/me') return json(route, ME)
    if (url.pathname === '/api/pipelines') return json(route, pipelines)
    if (url.pathname === '/api/runs') {
      calls.runs.push(url.searchParams.get('state') ?? '')
      return json(route, runs)
    }
    const checks = url.pathname.match(/^\/api\/pipelines\/([^/]+)\/([^/]+)\/runs\/([^/]+)\/checks$/)
    if (checks) {
      calls.checks.push(url.pathname)
      return json(route, checksFor(decodeURIComponent(checks[3])))
    }
    if (url.pathname === '/api/settings') return json(route, {})
    if (url.pathname === '/api/ask/actions') return json(route, { plans: [] })
    if (url.pathname === '/api/model-endpoints') return json(route, [])
    if (url.pathname === '/api/catalog/metrics')
      return json(route, {
        catalogs: [],
        totals: { catalogs: 0, schemas: 0, tables: 0, records: 0, sizeBytes: 0 },
        generatedAt: 0,
      })
    if (url.pathname === '/api/catalog/catalogs')
      return json(route, { catalogs: [], default: 'warehouse' })
    if (url.pathname === '/api/catalog/health') return json(route, { checked: 0, tables: [] })
    if (url.pathname === '/api/query-log') return json(route, { items: [], nextCursor: null })
    // A list is what a collection endpoint answers; the shell tolerates it for the rest.
    return json(route, [])
  })
  return calls
}

test('a failed wap run with an audit branch is one proposal with its evidence', async ({ page }) => {
  const calls = await stub(page, (runId) => (runId === TRAINING_A ? PROPOSAL_CHECKS : NO_BRANCH_CHECKS))
  await page.goto('/proposals')

  const table = page.getByRole('table', { name: 'The changes waiting for a person.' })
  // The header and exactly one row: the branch of `training`'s first failed run, not the
  // second run's (no `auditBranch`) and not the direct pipeline's.
  await expect(table.getByRole('row')).toHaveCount(2)
  await expect(page.getByRole('link', { name: 'training' })).toHaveCount(1)
  await expect(page.getByRole('link', { name: 'direct-one' })).toHaveCount(0)

  await expect(page.getByText('audit_abc123')).toBeVisible()
  await expect(page.getByText('gold.shop.orders')).toBeVisible()
  // One of two checks passed; the title names the failed one.
  await expect(page.getByText('1/2')).toHaveAttribute('title', 'no_null_customer')

  // The run link opens the run that holds the whole record.
  await expect(
    page.locator(
      `a[href="/pipelines/stardelt/training/runs/${encodeURIComponent(TRAINING_A)}"]`,
    ),
  ).toBeVisible()

  // The WAP filter runs before the fan-out: both `training` runs were asked, `direct-one` never.
  expect(calls.checks).toHaveLength(2)
  expect(calls.checks.some((path) => path.includes('/direct-one/'))).toBe(false)
})

/** A `publish: proposal` pipeline whose run stopped after its checks: `success`, branch kept. */
const PROPOSAL_RUNS = {
  runs: [run('proposal-one', 'scheduled__2026-12-02T03:00:00+00:00', 'success')],
  groups: ['sales'],
}

const PROPOSAL_PIPELINES = {
  pipelines: [
    {
      namespace: 'stardelt',
      name: 'proposal-one',
      ownerGroup: 'sales',
      publish: 'proposal',
      canEdit: true,
    },
  ],
}

test('a successful publish: proposal run is one proposal', async ({ page }) => {
  const calls = await stub(
    page,
    () => PROPOSAL_CHECKS,
    PROPOSAL_RUNS,
    PROPOSAL_PIPELINES,
  )
  await page.goto('/proposals')

  const table = page.getByRole('table', { name: 'The changes waiting for a person.' })
  await expect(table.getByRole('row')).toHaveCount(2)
  await expect(page.getByRole('link', { name: 'proposal-one' })).toHaveCount(1)
  await expect(page.getByText('audit_abc123')).toBeVisible()
  expect(calls.runs.sort()).toEqual(['failed', 'success'])
  expect(calls.checks).toHaveLength(1)
})

test('no audit branch anywhere shows the empty state and asks no direct pipeline', async ({ page }) => {
  const calls = await stub(page, () => ({ checks: [] }))
  await page.goto('/proposals')

  await expect(page.getByText('No change is waiting for a person')).toBeVisible()
  await expect(page.getByRole('table')).toHaveCount(0)

  expect(calls.checks).toHaveLength(2)
  expect(calls.checks.some((path) => path.includes('/direct-one/'))).toBe(false)
})

test('the Workflows section links to Proposals and opens the page', async ({ page }) => {
  await stub(page, () => ({ checks: [] }))
  await page.goto('/')

  await page.locator('#primary-nav').getByRole('link', { name: 'Workflows' }).click()
  await expect(page).toHaveURL(/\/pipelines$/)
  await page.getByRole('navigation', { name: 'Workflows pages' }).getByRole('link', { name: 'Proposals' }).click()
  await expect(page).toHaveURL(/\/proposals$/)
  await expect(page.getByRole('heading', { name: 'Proposals' })).toBeVisible()
})

/** A second proposal of the same pipeline whose checks all pass: the row the button approves. */
const TRAINING_C = 'scheduled__2026-11-30T22:00:00+00:00'
/** The `<dag>__approve` run the API answers with. */
const APPROVED_RUN = 'manual__approve__2026-12-02T05:00:00Z'

const APPROVE_RUNS = {
  runs: [run('training', TRAINING_A), run('training', TRAINING_C)],
  groups: ['sales'],
}

const APPROVE_PIPELINES = {
  pipelines: [
    { namespace: 'stardelt', name: 'training', ownerGroup: 'sales', publish: 'wap', canEdit: true },
  ],
}

/** The same evidence with every check passed: a proposal a reviewer may approve. */
const PASSING_CHECKS = {
  checks: [
    { task: 'quality', name: 'no_null_customer', severity: 'error', rows: 0, passed: true },
    { task: 'quality', name: 'unique_id', severity: 'error', rows: 0, passed: true },
  ],
  auditBranch: 'audit_def456',
  auditedTables: ['gold.shop.orders'],
}

test('approve_publishes_only_a_proposal_whose_checks_passed', async ({ page }) => {
  await stub(
    page,
    (runId) => (runId === TRAINING_A ? PROPOSAL_CHECKS : PASSING_CHECKS),
    APPROVE_RUNS,
    APPROVE_PIPELINES,
  )

  const approvals: { path: string; body: string }[] = []
  await page.route('**/api/pipelines/stardelt/training/runs/*/approve', (route) => {
    approvals.push({
      path: new URL(route.request().url()).pathname,
      body: route.request().postData() ?? '',
    })
    return route.fulfill({
      status: 201,
      contentType: 'application/json',
      body: JSON.stringify({
        runId: APPROVED_RUN,
        state: 'queued',
        type: 'manual',
        logicalDate: '2026-12-02T05:00:00Z',
        startedAt: null,
        endedAt: null,
        durationSeconds: null,
        triggeredBy: 'rest_api',
        note: 'Approved from Nova by e2e',
      }),
    })
  })
  // The page navigates to the approved run: it needs a run to draw. The route is the exact
  // detail path, so a navigation to any other run would go unstubbed and fail.
  const details: string[] = []
  await page.route(
    `**/api/pipelines/stardelt/training/runs/${encodeURIComponent(APPROVED_RUN)}`,
    (route) => {
      details.push(new URL(route.request().url()).pathname)
      return json(route, {
        run: {
          runId: APPROVED_RUN,
          state: 'queued',
          type: 'manual',
          logicalDate: '2026-12-02T05:00:00Z',
          startedAt: null,
          endedAt: null,
          durationSeconds: null,
          triggeredBy: 'rest_api',
          note: null,
        },
        tasks: [],
      })
    },
  )
  await page.goto('/proposals')

  // The failed-check proposal names the check and offers no button.
  await expect(
    page.getByRole('button', { name: 'The checks failed: no_null_customer.' }),
  ).toBeDisabled()
  await expect(page.getByText('Only the owner group can approve.')).toHaveCount(0)

  // The proposal whose checks all passed carries the one enabled button.
  const approve = page.getByRole('button', { name: 'Approve and publish' })
  await expect(approve).toHaveCount(1)
  await expect(approve).toBeEnabled()
  await approve.click()

  // One POST, an empty body (the branch is computed on the server), and the new run's page.
  expect(approvals).toHaveLength(1)
  expect(approvals[0].path).toBe(
    `/api/pipelines/stardelt/training/runs/${encodeURIComponent(TRAINING_C)}/approve`,
  )
  expect(JSON.parse(approvals[0].body)).toEqual({})
  await expect(page.getByRole('heading', { level: 1 })).toHaveAttribute('title', APPROVED_RUN)
  // One run detail was read, and it was the approved run: a queued run may be refetched.
  expect(details.length).toBeGreaterThan(0)
  expect(new Set(details)).toEqual(
    new Set([`/api/pipelines/stardelt/training/runs/${encodeURIComponent(APPROVED_RUN)}`]),
  )
})

/** The `<dag>__reject` run the API answers with. */
const REJECTED_RUN = 'manual__reject__2026-12-02T06:00:00Z'

/** One proposal whose checks all pass: the row a reviewer rejects. */
const REJECT_RUNS = {
  runs: [run('training', TRAINING_C)],
  groups: ['sales'],
}

test('reject_drops_the_branch_with_a_reason', async ({ page }) => {
  await stub(page, () => PASSING_CHECKS, REJECT_RUNS, APPROVE_PIPELINES)

  const rejections: { path: string; body: string }[] = []
  await page.route('**/api/pipelines/stardelt/training/runs/*/reject', (route) => {
    rejections.push({
      path: new URL(route.request().url()).pathname,
      body: route.request().postData() ?? '',
    })
    return route.fulfill({
      status: 201,
      contentType: 'application/json',
      body: JSON.stringify({
        runId: REJECTED_RUN,
        state: 'queued',
        type: 'manual',
        logicalDate: '2026-12-02T06:00:00Z',
        startedAt: null,
        endedAt: null,
        durationSeconds: null,
        triggeredBy: 'rest_api',
        note: 'Rejected from Nova by e2e: prices are wrong',
      }),
    })
  })
  // The page navigates to the rejected run: it needs a run to draw. The route is the exact
  // detail path, so a navigation to any other run would go unstubbed and fail.
  const details: string[] = []
  await page.route(
    `**/api/pipelines/stardelt/training/runs/${encodeURIComponent(REJECTED_RUN)}`,
    (route) => {
      details.push(new URL(route.request().url()).pathname)
      return json(route, {
        run: {
          runId: REJECTED_RUN,
          state: 'queued',
          type: 'manual',
          logicalDate: '2026-12-02T06:00:00Z',
          startedAt: null,
          endedAt: null,
          durationSeconds: null,
          triggeredBy: 'rest_api',
          note: null,
        },
        tasks: [],
      })
    },
  )
  await page.goto('/proposals')

  // The row's Reject opens the reason field; an empty reason may not be sent.
  await page.getByRole('button', { name: 'Reject', exact: true }).click()
  const reason = page.getByLabel('Why are you rejecting this change?')
  await expect(reason).toBeVisible()
  const drop = page.getByRole('button', { name: 'Reject and drop the branch' })
  await expect(drop).toBeDisabled()

  await reason.fill('prices are wrong')
  await expect(drop).toBeEnabled()
  await drop.click()

  // One POST with the reason, and the page opens the new reject run.
  expect(rejections).toHaveLength(1)
  expect(rejections[0].path).toBe(
    `/api/pipelines/stardelt/training/runs/${encodeURIComponent(TRAINING_C)}/reject`,
  )
  expect(JSON.parse(rejections[0].body)).toEqual({ reason: 'prices are wrong' })
  await expect(page.getByRole('heading', { level: 1 })).toHaveAttribute('title', REJECTED_RUN)
  // One run detail was read, and it was the rejected run: a queued run may be refetched.
  expect(details.length).toBeGreaterThan(0)
  expect(new Set(details)).toEqual(
    new Set([`/api/pipelines/stardelt/training/runs/${encodeURIComponent(REJECTED_RUN)}`]),
  )
})

/** The caller's own proposal of `training`: the row the Mine filter keeps. */
const TRAINING_D = 'scheduled__2026-11-30T20:00:00+00:00'

const MINE_RUNS = {
  runs: [
    run('training', TRAINING_A),
    { ...run('training', TRAINING_D), startedBy: 'e2e', triggeredBy: 'rest_api' },
  ],
  groups: ['sales'],
}

const MINE_PIPELINES = {
  pipelines: [
    { namespace: 'stardelt', name: 'training', ownerGroup: 'sales', publish: 'wap', canEdit: true },
  ],
}

test('the Mine filter keeps the change the caller started', async ({ page }) => {
  await stub(
    page,
    (runId) =>
      runId === TRAINING_A || runId === TRAINING_D ? PROPOSAL_CHECKS : NO_BRANCH_CHECKS,
    MINE_RUNS,
    MINE_PIPELINES,
  )
  await page.goto('/proposals')

  const table = page.getByRole('table', { name: 'The changes waiting for a person.' })
  // The reviewer's default view keeps both: the caller may decide for `training`.
  await expect(table.getByRole('row')).toHaveCount(3)

  await page.getByRole('button', { name: 'Mine' }).click()
  await expect(table.getByRole('row')).toHaveCount(2)
  await expect(
    page.locator(`a[href="/pipelines/stardelt/training/runs/${encodeURIComponent(TRAINING_D)}"]`),
  ).toBeVisible()
  await expect(
    page.locator(`a[href="/pipelines/stardelt/training/runs/${encodeURIComponent(TRAINING_A)}"]`),
  ).toHaveCount(0)

  await page.getByRole('button', { name: 'All I can see' }).click()
  await expect(table.getByRole('row')).toHaveCount(3)
})

test('the row says whether a proposal is ready or its checks failed', async ({ page }) => {
  await stub(
    page,
    (runId) => (runId === TRAINING_A ? PROPOSAL_CHECKS : PASSING_CHECKS),
    APPROVE_RUNS,
    APPROVE_PIPELINES,
  )
  await page.goto('/proposals')

  const table = page.getByRole('table', { name: 'The changes waiting for a person.' })
  const blocking = table.getByRole('row', { name: /audit_abc123/ })
  await expect(blocking.getByText('Failed checks')).toBeVisible()
  await expect(blocking.getByText('Ready for review')).toHaveCount(0)

  const passed = table.getByRole('row', { name: /audit_def456/ })
  await expect(passed.getByText('Ready for review')).toBeVisible()
  await expect(passed.getByText('Failed checks')).toHaveCount(0)
})

test('the default filter is Needs my review', async ({ page }) => {
  await stub(page, (runId) => (runId === TRAINING_A ? PROPOSAL_CHECKS : NO_BRANCH_CHECKS))
  await page.goto('/proposals')

  await expect(page.getByRole('button', { name: 'Needs my review' })).toHaveAttribute(
    'aria-pressed',
    'true',
  )
  await expect(page.getByRole('button', { name: 'Mine' })).toHaveAttribute('aria-pressed', 'false')
  await expect(page.getByRole('button', { name: 'All I can see' })).toHaveAttribute(
    'aria-pressed',
    'false',
  )
})

/** The run that decided a proposal; the row links to it (#3003). */
const DECIDED_RUN = 'manual__2026-12-01T03:00:00+00:00'

test('a decided proposal says so and offers no buttons', async ({ page }) => {
  await stub(page, (runId) =>
    runId === TRAINING_A
      ? { ...PROPOSAL_CHECKS, decision: { outcome: 'rejected', runId: DECIDED_RUN } }
      : NO_BRANCH_CHECKS,
  )
  // The link opens the deciding run, which lives in the `<dag>__reject` DAG: the page gets the
  // reject run's own task, and no other run detail is stubbed.
  const details: string[] = []
  await page.route(
    `**/api/pipelines/stardelt/training/runs/${encodeURIComponent(DECIDED_RUN)}`,
    (route) => {
      details.push(new URL(route.request().url()).pathname)
      return json(route, {
        run: {
          runId: DECIDED_RUN,
          state: 'success',
          type: 'manual',
          logicalDate: '2026-12-01T03:00:00Z',
          startedAt: '2026-12-01T03:00:00Z',
          endedAt: '2026-12-01T03:04:00Z',
          durationSeconds: 240,
          triggeredBy: 'rest_api',
          note: null,
        },
        tasks: [
          {
            taskId: 'wap-reject',
            state: 'success',
            tryNumber: 1,
            startedAt: '2026-12-01T03:00:00Z',
            endedAt: '2026-12-01T03:04:00Z',
            durationSeconds: 240,
            operator: null,
          },
        ],
      })
    },
  )
  await page.goto('/proposals')

  // A decided row no longer waits for a person: the reviewer's default view hides it and the
  // record stays under All.
  await expect(page.getByText('No change is waiting for you')).toBeVisible()
  await page.getByRole('button', { name: 'All I can see' }).click()

  const table = page.getByRole('table', { name: 'The changes waiting for a person.' })
  const row = table.getByRole('row', { name: /audit_abc123/ })
  await expect(row.getByRole('cell', { name: 'Rejected', exact: true })).toHaveCount(1)
  await expect(row.getByRole('link', { name: 'Rejected', exact: true })).toHaveAttribute(
    'href',
    `/pipelines/stardelt/training/runs/${encodeURIComponent(DECIDED_RUN)}`,
  )
  await expect(row.getByText('in its own run')).toBeVisible()
  await expect(row.getByRole('button', { name: /approve|reject/i })).toHaveCount(0)

  // The row's link opens the deciding run: its heading and its `wap-reject` task.
  await row.getByRole('link', { name: 'Rejected', exact: true }).click()
  await expect(page.getByRole('heading', { level: 1 })).toHaveAttribute('title', DECIDED_RUN)
  await expect(page.getByRole('cell', { name: 'wap-reject', exact: true })).toBeVisible()
  expect(new Set(details)).toEqual(
    new Set([`/api/pipelines/stardelt/training/runs/${encodeURIComponent(DECIDED_RUN)}`]),
  )
})

/** The Agent's own plans of the last 7 days: one pending two-step plan, one approved. */
const PENDING_PLAN_ID = '11111111-1111-4111-8111-111111111111'
const APPROVED_PLAN_ID = '22222222-2222-4222-8222-222222222222'

function planStep(sql: string, sha: string) {
  return {
    kind: 'sql',
    sql,
    class: 'data',
    target: 'bronze',
    argumentsSha256: sha,
  }
}

const PENDING_PLAN = {
  action: {
    id: PENDING_PLAN_ID,
    statement: '',
    reason: 'one more customer, then another',
    expiresAt: '2099-01-01T00:00:00Z',
    steps: [
      planStep('INSERT INTO bronze.shop.customers VALUES (1)', 'aa'),
      planStep('INSERT INTO bronze.shop.customers VALUES (2)', 'bb'),
    ],
  },
  status: 'pending',
  result: null,
  createdAt: '2026-12-09T10:00:00Z',
}

const APPROVED_PLAN = {
  action: {
    id: APPROVED_PLAN_ID,
    statement: 'INSERT INTO bronze.shop.customers VALUES (3)',
    reason: 'a third customer',
    expiresAt: '2099-01-01T00:00:00Z',
    steps: [planStep('INSERT INTO bronze.shop.customers VALUES (3)', 'cc')],
  },
  status: 'approved',
  result: { steps: [{ status: 'ran', detail: { row_count: 1 } }] },
  createdAt: '2026-12-08T10:00:00Z',
}

test("your Agent's plans are listed and decidable", async ({ page }) => {
  await stub(page, () => ({ checks: [] }))
  await page.route('**/api/ask/actions', (route) =>
    json(route, { plans: [PENDING_PLAN, APPROVED_PLAN] }),
  )

  const approvals: string[] = []
  await page.route('**/api/ask/actions/*/approve', (route) => {
    approvals.push(new URL(route.request().url()).pathname)
    return json(route, {
      status: 'approved',
      result: {
        steps: [
          { status: 'ran', detail: { row_count: 1 } },
          { status: 'ran', detail: { row_count: 1 } },
        ],
      },
    })
  })
  await page.goto('/proposals')

  const section = page.getByTestId('agent-plans')
  await expect(section.getByRole('heading', { name: "Your Agent's plans" })).toBeVisible()
  // Both plans draw the Agent panel's card, newest first: the pending one, then the approved.
  const cards = section.getByTestId('ask-proposal')
  await expect(cards).toHaveCount(2)
  await expect(cards.first().getByText('one more customer, then another')).toBeVisible()
  await expect(cards.nth(1).getByText('a third customer')).toBeVisible()
  await expect(cards.first().getByTestId('ask-proposal-step')).toHaveCount(2)

  // Approve on the pending one posts to its approve endpoint, and the card keeps the outcome.
  await cards.first().getByTestId('ask-proposal-approve').click()
  expect(approvals).toHaveLength(1)
  expect(approvals[0]).toBe(`/api/ask/actions/${PENDING_PLAN_ID}/approve`)
  await expect(cards.first().getByText('Approved')).toBeVisible()
})

test('a destructive API plan step needs the typed object confirmation', async ({ page }) => {
  await stub(page, () => ({ checks: [] }))
  const plan = {
    action: {
      id: PENDING_PLAN_ID,
      statement: '',
      reason: 'remove my saved query',
      expiresAt: '2099-01-01T00:00:00Z',
      steps: [
        {
          kind: 'api',
          tool: 'saved_queries_remove',
          arguments: { path: { id: '42' }, query: {} },
          class: 'destructive',
          target: 'DELETE /api/saved-queries/42',
          object: '42',
          argumentsSha256: 'dd',
        },
      ],
    },
    status: 'pending',
    result: null,
    createdAt: '2026-12-09T10:00:00Z',
  }
  await page.route('**/api/ask/actions', (route) => json(route, { plans: [plan] }))
  await page.goto('/proposals')

  const card = page.getByTestId('agent-plans').getByTestId('ask-proposal').first()
  const approve = card.getByTestId('ask-proposal-approve')
  await expect(approve).toBeDisabled()
  const confirm = card.getByTestId('ask-proposal-step-confirm').locator('input')
  await expect(confirm).toBeVisible()

  await confirm.fill('4')
  await expect(approve).toBeDisabled()
  await confirm.fill('42')
  await expect(approve).toBeEnabled()
})

test("an empty week of Agent plans says so", async ({ page }) => {
  await stub(page, () => ({ checks: [] }))
  await page.goto('/proposals')

  await expect(
    page.getByTestId('agent-plans').getByText('Your Agent proposed no change in the last 7 days.'),
  ).toBeVisible()
})
