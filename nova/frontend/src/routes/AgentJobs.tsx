import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Link } from 'react-router-dom'
import { api, type AskRunSummary } from '../api'
import { ASK_RUNS_KEY } from '../agentRuns'
import { EmptyState } from '../components/EmptyState'
import ErrorBox from '../components/ErrorBox'
import { StatusBadge, type StatusTone } from '../components/StatusBadge'
import { formatWhen } from './Pipelines'
import { Badge } from '@/components/ui/badge'
import { Button, buttonVariants } from '@/components/ui/button'
import { cn } from 'cn'

/** The tone of each `AskRunSummary.state` word; the word is shown as-is for other values. */
const STATE_TONES: Record<string, StatusTone> = {
  running: 'running',
  answered: 'ok',
  failed: 'bad',
  interrupted: 'bad',
}

function runTone(state: string): StatusTone {
  return STATE_TONES[state] ?? 'neutral'
}

/** Where a job came from, as the badge reads; any other value is shown as-is. */
const ORIGIN_LABELS: Record<string, string> = {
  ui: 'UI',
  mcp: 'MCP',
  autonomous: 'Autonomous',
}

function originLabel(origin: string): string {
  return ORIGIN_LABELS[origin] ?? origin
}

/** The Agent → Jobs page: the caller's running and recent Agent jobs. */
export default function AgentJobs() {
  const qc = useQueryClient()
  const jobs = useQuery({
    queryKey: ASK_RUNS_KEY,
    queryFn: api.askRuns,
    refetchInterval: 5_000,
    retry: false,
  })
  const cancel = useMutation({
    mutationFn: (id: string) => api.askRunCancel(id),
    onSuccess: () => qc.invalidateQueries({ queryKey: ASK_RUNS_KEY }),
  })
  const runs: AskRunSummary[] = Array.isArray(jobs.data?.runs) ? jobs.data.runs : []

  return (
    <div className="flex flex-col gap-4">
      <header className="min-w-0">
        <h1 className="text-2xl font-bold tracking-tight">Agent jobs</h1>
        <p className="text-sm text-text-dim">Running and recent Agent jobs you started.</p>
      </header>

      {jobs.isError && <ErrorBox error={jobs.error} onRetry={() => jobs.refetch()} />}
      {cancel.isError && <ErrorBox error={cancel.error} />}

      {jobs.data && runs.length === 0 && (
        <EmptyState icon="spark" title="No Agent jobs yet">
          Ask the Agent a question and its job appears here.
        </EmptyState>
      )}

      {runs.length > 0 && (
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <caption className="sr-only">Your running and recent Agent jobs.</caption>
            <thead>
              <tr className="border-b border-border text-left text-text-dim">
                <th className="py-2 pr-3 font-medium">Question</th>
                <th className="py-2 pr-3 font-medium">Origin</th>
                <th className="py-2 pr-3 font-medium">Status</th>
                <th className="py-2 pr-3 font-medium">Steps</th>
                <th className="py-2 pr-3 font-medium">Started</th>
                <th className="py-2 font-medium">Actions</th>
              </tr>
            </thead>
            <tbody>
              {runs.map((run) => {
                const when = formatWhen(run.startedAt)
                return (
                  <tr key={run.id} className="border-b border-border/60 align-top">
                    <td className="py-2 pr-3">
                      <span className="block max-w-md truncate" title={run.question}>
                        {run.question}
                      </span>
                    </td>
                    <td className="py-2 pr-3">
                      <div className="flex flex-wrap items-center gap-1.5">
                        <Badge variant="outline">{originLabel(run.origin)}</Badge>
                        {run.executor === 'pod' && <Badge variant="outline">Pod</Badge>}
                      </div>
                    </td>
                    <td className="py-2 pr-3">
                      {run.state === 'running' && run.pendingAction ? (
                        <StatusBadge tone="warn" label="Awaiting approval" />
                      ) : (
                        <StatusBadge tone={runTone(run.state)} label={run.state} />
                      )}
                    </td>
                    <td className="py-2 pr-3">{run.stepCount}</td>
                    <td className="py-2 pr-3">
                      <span title={when.title}>{when.text}</span>
                    </td>
                    <td className="py-2">
                      <div className="flex flex-wrap items-center gap-1.5">
                        <Link
                          to={run.conversation ? `/agent?conversation=${run.conversation}` : '/agent'}
                          className={cn(buttonVariants({ variant: 'outline', size: 'sm' }))}
                        >
                          Open
                        </Link>
                        {run.state === 'running' && run.pendingAction && (
                          <Link
                            to="/proposals"
                            className={cn(buttonVariants({ variant: 'outline', size: 'sm' }))}
                          >
                            Review approval
                          </Link>
                        )}
                        {run.state === 'running' && (
                          <Button
                            type="button"
                            variant="outline"
                            size="sm"
                            disabled={cancel.isPending}
                            onClick={() => cancel.mutate(run.id)}
                          >
                            Cancel
                          </Button>
                        )}
                      </div>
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
