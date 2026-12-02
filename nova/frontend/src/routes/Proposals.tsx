import { useState } from 'react'
import { useMutation, useQueries, useQuery, useQueryClient } from '@tanstack/react-query'
import { Link, useNavigate } from 'react-router-dom'
import { api, type RunsListRow } from '../api'
import { EmptyState } from '../components/EmptyState'
import ErrorBox from '../components/ErrorBox'
import { RunStateBadge, formatWhen } from './Pipelines'

/**
 * Proposals: the changes waiting for a person (stardelt/stardelt#123). A checked publishing run
 * that did not publish left its audit branch behind; the branch, its declared checks and the
 * tables it wrote are the evidence a reviewer decides on. The list is read-only for a caller who
 * may not change the pipeline; an owner approves, and the pipeline's own principal publishes the
 * branch (slice 2b-iii), or rejects with a reason and the branch is dropped (slice 2b-iv).
 */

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
  const pipelines = useQuery({ queryKey: ['pipelines'], queryFn: api.pipelines })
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
      },
    ]
  })
  const loading =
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
          in the run's audit.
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
        <div className="card overflow-x-auto">
          <table className="w-full text-sm">
            <caption className="sr-only">The changes waiting for a person.</caption>
            <thead className="bg-bg-soft/50">
              <tr>
                <th scope="col" className="th px-3 py-2.5">Change</th>
                <th scope="col" className="th px-3 py-2.5">Run</th>
                <th scope="col" className="th px-3 py-2.5">Checks</th>
                <th scope="col" className="th px-3 py-2.5">Tables</th>
                <th scope="col" className="th px-3 py-2.5">Branch</th>
                <th scope="col" className="th px-3 py-2.5">Decision</th>
              </tr>
            </thead>
            <tbody>
              {proposals.map(({ row, checks: runChecks, auditBranch, auditedTables }) => {
                const passed = runChecks.filter((check) => check.passed === true).length
                const failed = runChecks.filter((check) => check.passed !== true)
                const failedChecks = runChecks.filter(
                  (check) => check.severity === 'error' && check.passed !== true,
                )
                const key = `${row.namespace}/${row.name}`
                return (
                  <tr key={`${key}/${row.runId}`}>
                    <td className="td px-3">
                      <Link to={pipelineHref(row)} className="font-mono text-xs break-all underline">
                        {row.name}
                      </Link>
                      <span className="block text-xs text-text-mute">
                        {row.ownerGroup ?? 'administrators'}
                      </span>
                    </td>
                    <td className="td px-3 whitespace-nowrap">
                      <Link to={runHref(row)} className="underline">
                        {formatWhen(row.startedAt).text}
                      </Link>{' '}
                      <RunStateBadge state={row.state} />
                    </td>
                    <td
                      className="td px-3 tabular-nums"
                      title={failed.length > 0 ? failed.map((check) => check.name).join(', ') : undefined}
                    >
                      {passed}/{runChecks.length}
                    </td>
                    <td className="td px-3">
                      {auditedTables.length > 0 ? auditedTables.join(', ') : '—'}
                    </td>
                    <td className="td px-3">
                      <code className="font-mono text-xs">{auditBranch}</code>
                    </td>
                    <td className="td px-3">
                      {rejecting === `${key}/${row.runId}` ? (
                        <div className="min-w-56 space-y-1.5">
                          <textarea
                            aria-label="Why are you rejecting this change?"
                            className="input min-h-[4rem] resize-y text-xs"
                            maxLength={1000}
                            value={rejectReason}
                            onChange={(event) => setRejectReason(event.target.value)}
                          />
                          <div className="flex flex-wrap gap-1.5">
                            <button
                              type="button"
                              className="btn-ghost px-2.5 py-1 text-xs"
                              disabled={rejectReason.trim() === '' || reject.isPending}
                              onClick={() =>
                                reject.mutate({ row, reason: rejectReason.trim() })
                              }
                            >
                              Reject and drop the branch
                            </button>
                            <button
                              type="button"
                              className="btn-ghost px-2.5 py-1 text-xs"
                              onClick={() => {
                                setRejecting(null)
                                setRejectReason('')
                              }}
                            >
                              Cancel
                            </button>
                          </div>
                        </div>
                      ) : (
                        <div className="flex flex-wrap items-center gap-1.5">
                          {mayEdit.get(key) !== true ? (
                            <button type="button" className="btn-ghost px-2.5 py-1 text-xs" disabled>
                              Only the owner group can approve.
                            </button>
                          ) : failedChecks.length > 0 ? (
                            <button
                              type="button"
                              className="btn-ghost px-2.5 py-1 text-xs"
                              disabled
                              title={failedChecks.map((check) => check.name).join(', ')}
                            >
                              The checks failed: {failedChecks.map((check) => check.name).join(', ')}.
                            </button>
                          ) : (
                            <button
                              type="button"
                              className="btn-ghost px-2.5 py-1 text-xs"
                              onClick={() => approve.mutate(row)}
                            >
                              Approve and publish
                            </button>
                          )}
                          <button
                            type="button"
                            className="btn-ghost px-2.5 py-1 text-xs"
                            disabled={mayEdit.get(key) !== true}
                            onClick={() => {
                              setRejecting(`${key}/${row.runId}`)
                              setRejectReason('')
                            }}
                          >
                            Reject
                          </button>
                        </div>
                      )}
                    </td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
      )}
    </div>
  )
}
