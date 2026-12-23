import { useState } from 'react'
import { useMutation, useQueries, useQuery, useQueryClient } from '@tanstack/react-query'
import { Link, useNavigate } from 'react-router-dom'
import { api, type AskActionResult, type RunsListRow } from '../api'
import { PendingCard } from '../components/AgentAnswer'
import { EmptyState } from '../components/EmptyState'
import ErrorBox from '../components/ErrorBox'
import { useMe } from '../hooks'
import { RunStateBadge, formatWhen } from './Pipelines'
import { Button } from '@/components/ui/button'
import { Card } from '@/components/ui/card'
import {
  Table,
  TableBody,
  TableCaption,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'
import { Textarea } from '@/components/ui/textarea'

/**
 * Proposals: the changes waiting for a person (stardelt/stardelt#123). A checked publishing run
 * that did not publish left its audit branch behind; the branch, its declared checks and the
 * tables it wrote are the evidence a reviewer decides on. The list is read-only for a caller who
 * may not change the pipeline; an owner approves, and the pipeline's own principal publishes the
 * branch (slice 2b-iii), or rejects with a reason and the branch is dropped (slice 2b-iv).
 */

/** The three views of the one list: what the caller may decide, what they started, all of it. */
type Filter = 'review' | 'mine' | 'all'

const FILTERS: { value: Filter; label: string }[] = [
  { value: 'review', label: 'Needs my review' },
  { value: 'mine', label: 'Mine' },
  { value: 'all', label: 'All I can see' },
]

/** The most checks requests one page load makes; `GET /api/runs` answers 100 failed runs. */
const MAX_CANDIDATES = 20

function pipelineHref(row: RunsListRow): string {
  return `/pipelines/${encodeURIComponent(row.namespace)}/${encodeURIComponent(row.name)}`
}

function runHref(row: RunsListRow): string {
  return `${pipelineHref(row)}/runs/${encodeURIComponent(row.runId)}`
}

export default function Proposals() {
  const navigate = useNavigate()
  const queryClient = useQueryClient()
  const me = useMe()
  const pipelines = useQuery({ queryKey: ['pipelines'], queryFn: api.pipelines })
  const plans = useQuery({ queryKey: ['ask-actions'], queryFn: api.askActions })
  // Two queries, not a new API parameter: a proposal is a run in either branching mode — a
  // `wap` run that failed its checks, or a `proposal` run that stopped after them, which
  // Airflow records as `success` (#2822).
  const runs = useQueries({
    queries: [
      {
        queryKey: ['runs', 'proposals', 'failed'],
        queryFn: () => api.runs({ state: 'failed', limit: 100 }),
      },
      {
        queryKey: ['runs', 'proposals', 'success'],
        queryFn: () => api.runs({ state: 'success', limit: 100 }),
      },
    ],
  })
  // The list stays read-only for everyone who may not change the pipeline; the decision
  // column only offers a button to an owner group (or an administrator).
  const mayEdit = new Map(
    (pipelines.data?.pipelines ?? []).map((pipeline) => [
      `${pipeline.namespace}/${pipeline.name}`,
      pipeline.canEdit,
    ]),
  )
  const approve = useMutation({
    mutationFn: (row: RunsListRow) =>
      api.approvePipelineRun(row.namespace, row.name, row.runId),
    onSuccess: (run, row) => {
      void queryClient.invalidateQueries({ queryKey: ['runs'] })
      // The branch is computed on the server; the answer names the new `<dag>__approve` run.
      navigate(runHref({ ...row, runId: run.runId }))
    },
  })
  // One rejection form is open at a time: the row it belongs to and its reason.
  const [rejecting, setRejecting] = useState<string | null>(null)
  const [rejectReason, setRejectReason] = useState('')
  // The default view is the reviewer's: only the changes the caller may decide.
  const [filter, setFilter] = useState<Filter>('review')
  const reject = useMutation({
    mutationFn: ({ row, reason }: { row: RunsListRow; reason: string }) =>
      api.rejectPipelineRun(row.namespace, row.name, row.runId, reason),
    onSuccess: (run, { row }) => {
      setRejecting(null)
      setRejectReason('')
      void queryClient.invalidateQueries({ queryKey: ['runs'] })
      // The answer names the new `<dag>__reject` run, which carries the drop.
      navigate(runHref({ ...row, runId: run.runId }))
    },
  })
  const branching = new Set(
    (pipelines.data?.pipelines ?? [])
      .filter((pipeline) => pipeline.publish === 'wap' || pipeline.publish === 'proposal')
      .map((pipeline) => `${pipeline.namespace}/${pipeline.name}`),
  )
  // One row per run even when both queries answer the same run (a stub, or a server that
  // ignores `state`), newest first before the fan-out.
  const runsById = new Map(
    runs
      .flatMap((query) => query.data?.runs ?? [])
      .map((row) => [`${row.namespace}/${row.name}/${row.runId}`, row]),
  )
  const candidates = [...runsById.values()]
    .sort(
      (a, b) => (Date.parse(b.startedAt ?? '') || 0) - (Date.parse(a.startedAt ?? '') || 0),
    )
    .filter((row) => branching.has(`${row.namespace}/${row.name}`))
    .slice(0, MAX_CANDIDATES)
  const checks = useQueries({
    queries: candidates.map((row) => ({
      queryKey: ['pipeline-checks', row.namespace, row.name, row.runId],
      queryFn: () => api.pipelineRunChecks(row.namespace, row.name, row.runId),
    })),
  })
  // Only a run that answers an audit branch is a proposal. A checks request that is still
  // loading or failed is not a row yet, so the page must not call it empty while one runs.
  const proposals = candidates.flatMap((row, index) => {
    const data = checks[index]?.data
    if (!data?.auditBranch) return []
    return [
      {
        row,
        checks: data.checks,
        auditBranch: data.auditBranch,
        auditedTables: data.auditedTables ?? [],
        decision: data.decision,
      },
    ]
  })
  // The filter narrows the one list. `all` is every row: `GET /api/runs` already scopes the
  // list to the caller's pipelines. `review` is the reviewer's default — the rows the caller
  // may decide — and `mine` is the rows they started. A decided row no longer waits for a
  // person, so the reviewer's view hides it; the record stays under `all` and `mine` (#3003).
  const visible = proposals.filter(({ row, decision }) => {
    if (filter === 'all') return true
    if (filter === 'mine') return (row.startedBy ?? row.triggeredBy) === me.data?.user
    return mayEdit.get(`${row.namespace}/${row.name}`) === true && !decision
  })
  const loading =
    me.isLoading ||
    pipelines.isLoading ||
    runs.some((query) => query.isLoading) ||
    checks.some((query) => query.isLoading)
  const ready = pipelines.data !== undefined && runs.every((query) => query.data !== undefined)

  return (
    <div className="max-w-6xl space-y-5">
      <header className="min-w-0">
        <h1 className="text-2xl font-bold tracking-tight">Proposals</h1>
        <p className="text-text-dim text-sm mt-1">
          Approve publishes the branch as the owner group; reject drops it and keeps the reason
          in the run's audit. A decided change keeps its row for the record.
        </p>
      </header>

      {approve.error && <ErrorBox error={approve.error} />}
      {reject.error && <ErrorBox error={reject.error} />}

      {loading && <p className="text-sm text-text-mute">Loading…</p>}
      {pipelines.isError && (
        <ErrorBox error={pipelines.error} onRetry={() => void pipelines.refetch()} />
      )}
      {runs.map(
        (query, index) =>
          query.isError && (
            <ErrorBox key={index} error={query.error} onRetry={() => void query.refetch()} />
          ),
      )}

      {ready &&
        !loading &&
        !pipelines.isError &&
        runs.every((query) => !query.isError) &&
        proposals.length === 0 && (
          <EmptyState icon="circle-check" title="No change is waiting for a person">
            A checked publishing run that did not publish keeps its audit branch here until someone decides.
          </EmptyState>
        )}

      {proposals.length > 0 && (
        <div className="flex flex-wrap items-center gap-3">
          <div role="group" aria-label="Which changes" className="flex flex-wrap gap-1.5">
            {FILTERS.map(({ value, label }) => (
              <Button
                key={value}
                type="button"
                variant="raised"
                size="sm"
                aria-pressed={filter === value}
                className={
                  filter === value ? 'border-accent/60 bg-accent/15 text-text' : ''
                }
                onClick={() => setFilter(value)}
              >
                {label}
              </Button>
            ))}
          </div>
          <p className="text-sm text-text-mute">
            {visible.length} of {proposals.length} {proposals.length === 1 ? 'change' : 'changes'}{' '}
            {visible.length === 1 ? 'waits' : 'wait'} for a person.
          </p>
        </div>
      )}

      {proposals.length > 0 && visible.length === 0 && (
        <EmptyState
          icon="circle-check"
          title={
            filter === 'mine' ? 'You have not proposed a change' : 'No change is waiting for you'
          }
        >
          {filter === 'mine'
            ? 'None of these changes was started by you.'
            : 'None of these changes waits for your decision.'}
        </EmptyState>
      )}

      {visible.length > 0 && (
        <Card className="overflow-x-auto py-0">
          <Table className="w-full text-sm">
            <TableCaption className="sr-only">The changes waiting for a person.</TableCaption>
            <TableHeader className="bg-bg-soft/50">
              <TableRow>
                <TableHead scope="col" className="px-3 py-2.5">Change</TableHead>
                <TableHead scope="col" className="px-3 py-2.5">Run</TableHead>
                <TableHead scope="col" className="px-3 py-2.5">Started by</TableHead>
                <TableHead scope="col" className="px-3 py-2.5">Status</TableHead>
                <TableHead scope="col" className="px-3 py-2.5">Checks</TableHead>
                <TableHead scope="col" className="px-3 py-2.5">Tables</TableHead>
                <TableHead scope="col" className="px-3 py-2.5">Branch</TableHead>
                <TableHead scope="col" className="px-3 py-2.5">Decision</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {visible.map(({ row, checks: runChecks, auditBranch, auditedTables, decision }) => {
                const passed = runChecks.filter((check) => check.passed === true).length
                const failed = runChecks.filter((check) => check.passed !== true)
                const failedChecks = runChecks.filter(
                  (check) => check.severity === 'error' && check.passed !== true,
                )
                // The status the design's screen names, out of evidence already loaded: a `wap`
                // run in this list stopped on a failing check; a `proposal` run stopped after
                // passing its checks. A decided proposal says how it ended instead (#3003).
                const status = decision
                  ? decision.outcome === 'approved'
                    ? 'Approved'
                    : 'Rejected'
                  : failedChecks.length > 0
                    ? 'Failed checks'
                    : 'Ready for review'
                const startedBy =
                  row.startedBy ??
                  (row.triggeredBy === null
                    ? '—'
                    : row.triggeredBy === 'scheduler'
                      ? 'the schedule'
                      : row.triggeredBy)
                const key = `${row.namespace}/${row.name}`
                return (
                  <TableRow key={`${key}/${row.runId}`}>
                    <TableCell className="px-3">
                      <Link to={pipelineHref(row)} className="font-mono text-xs break-all underline">
                        {row.name}
                      </Link>
                      <span className="block text-xs text-text-mute">
                        {row.ownerGroup ?? 'administrators'}
                      </span>
                    </TableCell>
                    <TableCell className="px-3 whitespace-nowrap">
                      <Link to={runHref(row)} className="underline">
                        {formatWhen(row.startedAt).text}
                      </Link>{' '}
                      <RunStateBadge state={row.state} />
                    </TableCell>
                    <TableCell className="px-3 whitespace-nowrap">{startedBy}</TableCell>
                    <TableCell
                      className={`px-3 whitespace-nowrap ${
                        status === 'Failed checks' ? 'text-bad' : 'text-text-dim'
                      }`}
                    >
                      {status}
                    </TableCell>
                    <TableCell
                      className="px-3 tabular-nums"
                      title={failed.length > 0 ? failed.map((check) => check.name).join(', ') : undefined}
                    >
                      {passed}/{runChecks.length}
                    </TableCell>
                    <TableCell className="px-3">
                      {auditedTables.length > 0 ? auditedTables.join(', ') : '—'}
                    </TableCell>
                    <TableCell className="px-3">
                      <code className="font-mono text-xs">{auditBranch}</code>
                    </TableCell>
                    <TableCell className="px-3">
                      {decision ? (
                        <div className="flex flex-wrap items-center gap-1.5">
                          <Link
                            to={runHref({ ...row, runId: decision.runId })}
                            className="underline"
                          >
                            {decision.outcome === 'approved' ? 'Approved' : 'Rejected'}
                          </Link>
                          <span className="text-xs text-text-mute">in its own run</span>
                        </div>
                      ) : rejecting === `${key}/${row.runId}` ? (
                        <div className="min-w-56 space-y-1.5">
                          <Textarea
                            aria-label="Why are you rejecting this change?"
                            maxLength={1000}
                            value={rejectReason}
                            onChange={(event) => setRejectReason(event.target.value)}
                          />
                          <div className="flex flex-wrap gap-1.5">
                            <Button
                              type="button"
                              variant="raised"
                              size="sm"
                              disabled={rejectReason.trim() === '' || reject.isPending}
                              onClick={() =>
                                reject.mutate({ row, reason: rejectReason.trim() })
                              }
                            >
                              Reject and drop the branch
                            </Button>
                            <Button
                              type="button"
                              variant="raised"
                              size="sm"
                              onClick={() => {
                                setRejecting(null)
                                setRejectReason('')
                              }}
                            >
                              Cancel
                            </Button>
                          </div>
                        </div>
                      ) : (
                        <div className="flex flex-wrap items-center gap-1.5">
                          {mayEdit.get(key) !== true ? (
                            <Button type="button" variant="raised" size="sm" disabled>
                              Only the owner group can approve.
                            </Button>
                          ) : failedChecks.length > 0 ? (
                            <Button
                              type="button"
                              variant="raised"
                              size="sm"
                              disabled
                              title={failedChecks.map((check) => check.name).join(', ')}
                            >
                              The checks failed: {failedChecks.map((check) => check.name).join(', ')}.
                            </Button>
                          ) : (
                            <Button
                              type="button"
                              variant="raised"
                              size="sm"
                              onClick={() => approve.mutate(row)}
                            >
                              Approve and publish
                            </Button>
                          )}
                          <Button
                            type="button"
                            variant="raised"
                            size="sm"
                            disabled={mayEdit.get(key) !== true}
                            onClick={() => {
                              setRejecting(`${key}/${row.runId}`)
                              setRejectReason('')
                            }}
                          >
                            Reject
                          </Button>
                        </div>
                      )}
                    </TableCell>
                  </TableRow>
                )
              })}
            </TableBody>
          </Table>
        </Card>
      )}

      <section aria-labelledby="agent-plans" className="space-y-2" data-testid="agent-plans">
        <h2 id="agent-plans" className="text-lg font-semibold">Your Agent's plans</h2>
        {plans.isError && <ErrorBox error={plans.error} onRetry={() => void plans.refetch()} />}
        {plans.data && plans.data.plans.length === 0 && (
          <p className="text-sm text-text-mute">Your Agent proposed no change in the last 7 days.</p>
        )}
        {plans.data?.plans.map(plan => (
          <PendingCard
            key={plan.action.id}
            action={plan.action}
            initial={plan.status === 'pending' || plan.status === 'expired'
              ? null
              : { status: plan.status as AskActionResult['status'], result: plan.result as AskActionResult['result'] }}
          />
        ))}
      </section>
    </div>
  )
}
