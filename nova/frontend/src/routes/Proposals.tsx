import { useQueries, useQuery } from '@tanstack/react-query'
import { Link } from 'react-router-dom'
import { api, type RunsListRow } from '../api'
import { EmptyState } from '../components/EmptyState'
import ErrorBox from '../components/ErrorBox'
import { RunStateBadge, formatWhen } from './Pipelines'

/**
 * Proposals: the changes waiting for a person (stardelt/stardelt#123 slice 1). A `wap` run
 * that did not publish left its audit branch behind; the branch, its declared checks and the
 * tables it wrote are the evidence a reviewer decides on. Read-only: Approve and Reject are
 * slice 2, so this page never writes.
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
  const pipelines = useQuery({ queryKey: ['pipelines'], queryFn: api.pipelines })
  const runs = useQuery({
    queryKey: ['runs', 'proposals'],
    queryFn: () => api.runs({ state: 'failed', limit: 100 }),
  })
  const wap = new Set(
    (pipelines.data?.pipelines ?? [])
      .filter((pipeline) => pipeline.publish === 'wap')
      .map((pipeline) => `${pipeline.namespace}/${pipeline.name}`),
  )
  const candidates = (runs.data?.runs ?? [])
    .filter((row) => wap.has(`${row.namespace}/${row.name}`))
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
  const loading = pipelines.isLoading || runs.isLoading || checks.some((query) => query.isLoading)
  const ready = pipelines.data !== undefined && runs.data !== undefined

  return (
    <div className="max-w-6xl space-y-5">
      <header className="min-w-0">
        <h1 className="text-2xl font-bold tracking-tight">Proposals</h1>
        <p className="text-text-dim text-sm mt-1">
          A proposal is a run that has not published. Approve and reject arrive in the next slice.
        </p>
      </header>

      {loading && <p className="text-sm text-text-mute">Loading…</p>}
      {pipelines.isError && (
        <ErrorBox error={pipelines.error} onRetry={() => void pipelines.refetch()} />
      )}
      {runs.isError && <ErrorBox error={runs.error} onRetry={() => void runs.refetch()} />}

      {ready && !loading && !pipelines.isError && !runs.isError && proposals.length === 0 && (
        <EmptyState icon="circle-check" title="No change is waiting for a person">
          A failed checked-publishing run leaves its audit branch here until someone decides.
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
              </tr>
            </thead>
            <tbody>
              {proposals.map(({ row, checks: runChecks, auditBranch, auditedTables }) => {
                const passed = runChecks.filter((check) => check.passed === true).length
                const failed = runChecks.filter((check) => check.passed !== true)
                return (
                  <tr key={`${row.namespace}/${row.name}/${row.runId}`}>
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
