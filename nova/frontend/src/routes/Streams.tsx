import { useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Link } from 'react-router-dom'
import { api, errorMessage, type StreamView } from '../api'
import { StatusBadge } from '../components/StatusBadge'
import { EmptyState } from '../components/EmptyState'
import ErrorBox from '../components/ErrorBox'
import { Icon } from '../components/Icon'
import { NewStreamDialog } from '../components/StreamDialog'
import { formatWhen } from './Pipelines'
import { Button } from '@/components/ui/button'

/** The tone of each `StreamView.phase` word; the word is shown as-is for unknown values. */
const PHASE_TONES: Record<string, 'running' | 'neutral' | 'bad'> = {
  Running: 'running',
  Stopped: 'neutral',
  Failed: 'bad',
  Pending: 'running',
}

/** The operator's own window: `Restarting` lasts ten minutes after a submission. */
const RESTART_WINDOW_MS = 10 * 60 * 1000

/** True when the last submission is inside the operator's restart window. */
function restartedRecently(iso: string | null): boolean {
  if (!iso) return false
  const then = Date.parse(iso)
  return !Number.isNaN(then) && Date.now() - then < RESTART_WINDOW_MS
}

function PhaseBadge({ phase, reason }: { phase: string; reason: string | null }) {
  return (
    <span className="inline-flex items-center gap-1">
      <StatusBadge tone={PHASE_TONES[phase] ?? 'neutral'} label={phase || 'Unknown'} />
      {reason && reason !== phase && <StatusBadge tone="running" label={reason} />}
    </span>
  )
}

export default function Streams() {
  const qc = useQueryClient()
  const [creating, setCreating] = useState(false)
  const streams = useQuery({ queryKey: ['streams'], queryFn: api.streams, refetchInterval: 15_000 })
  const mutation = useMutation({
    mutationFn: ({ s, stopped }: { s: StreamView; stopped: boolean }) =>
      api.setStreamState(s.namespace, s.name, stopped),
    onMutate: async ({ s, stopped }) => {
      await qc.cancelQueries({ queryKey: ['streams'] })
      const previous = qc.getQueryData<{ namespace: string; streams: StreamView[] }>(['streams'])
      qc.setQueryData<{ namespace: string; streams: StreamView[] }>(['streams'], (old) =>
        old
          ? {
              ...old,
              streams: old.streams.map((row) =>
                row.namespace === s.namespace && row.name === s.name
                  ? { ...row, stopped, phase: stopped ? 'Stopped' : 'Running' }
                  : row,
              ),
            }
          : old,
      )
      return { previous }
    },
    onError: (_error, _vars, context) => {
      if (context?.previous) qc.setQueryData(['streams'], context.previous)
    },
    onSettled: () => qc.invalidateQueries({ queryKey: ['streams'] }),
  })

  return (
    <div className="flex flex-col gap-4">
      <header className="flex flex-wrap items-start justify-between gap-4">
        <div className="min-w-0">
          <h1 className="text-2xl font-bold tracking-tight">Streams</h1>
          <p className="text-sm text-text-dim">
            Jobs that read a stream topic and write it into a table, without stopping.
          </p>
        </div>
        <Button type="button" onClick={() => setCreating(true)}>
          <Icon name="plus" className="w-4 h-4" />
          New stream
        </Button>
      </header>

      {creating && (
        <NewStreamDialog
          namespace={streams.data?.namespace ?? 'stardelt'}
          onClose={() => setCreating(false)}
          onSaved={() => {
            setCreating(false)
            void qc.invalidateQueries({ queryKey: ['streams'] })
          }}
        />
      )}

      {streams.isError && <ErrorBox error={streams.error} onRetry={() => streams.refetch()} />}

      {streams.data && streams.data.streams.length === 0 && (
        <EmptyState icon="spark" title="No streams yet">
          Create one to read a topic into a table.
        </EmptyState>
      )}

      {streams.data && streams.data.streams.length > 0 && (
        <>
          {mutation.isError && (
            <p role="alert" className="text-sm text-bad">
              {errorMessage(mutation.error)}
            </p>
          )}
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <caption className="sr-only">Streams that read a topic into a table.</caption>
              <thead>
                <tr className="border-b border-border text-left text-text-dim">
                  <th className="py-2 pr-3 font-medium">Name</th>
                  <th className="py-2 pr-3 font-medium">Phase</th>
                  <th className="py-2 pr-3 font-medium">Source</th>
                  <th className="py-2 pr-3 font-medium">Sink</th>
                  <th className="py-2 pr-3 font-medium">Last error</th>
                  <th className="py-2 font-medium">Actions</th>
                </tr>
              </thead>
              <tbody>
                {streams.data.streams.map((s) => (
                  <tr key={s.namespace + '/' + s.name} className="border-b border-border/60 align-top">
                    <td className="py-2 pr-3">
                      <Link
                        to={`/streams/${s.namespace}/${s.name}`}
                        className="font-mono underline break-words"
                      >
                        {s.name}
                      </Link>
                      <div className="text-text-dim text-xs">{s.owner_group}</div>
                    </td>
                    <td className="py-2 pr-3">
                      <PhaseBadge phase={s.phase} reason={s.reason} />
                      {typeof s.attempts === 'number' && s.attempts > 1 && (
                        <span className="ml-1">
                          <StatusBadge
                            tone={restartedRecently(s.last_submitted_at) ? 'running' : 'neutral'}
                            label={`${s.attempts}× ${restartedRecently(s.last_submitted_at) ? 'restarted' : 'submissions'}`}
                            reason={
                              s.last_submitted_at
                                ? `last submitted ${formatWhen(s.last_submitted_at).text}`
                                : `${s.attempts} submissions since the stream was created`
                            }
                          />
                        </span>
                      )}
                    </td>
                    <td className="py-2 pr-3">
                      {s.source_connection ? `${s.source_connection} · ${s.source_topic}` : s.source_topic}
                    </td>
                    <td className="py-2 pr-3">
                      <div>
                        {s.sink_catalog}.{s.sink_table}
                      </div>
                      {s.sink_mode && <div className="text-xs text-text-dim">{s.sink_mode}</div>}
                    </td>
                    <td className="py-2 pr-3 text-bad text-xs break-words">{s.last_error ?? '—'}</td>
                    <td className="py-2">
                      <button
                        type="button"
                        aria-label={`${s.stopped ? 'Resume' : 'Stop'} ${s.name}`}
                        disabled={mutation.isPending && mutation.variables?.s.name === s.name}
                        onClick={() => mutation.mutate({ s, stopped: !s.stopped })}
                        className="rounded border border-border bg-bg-soft px-2 py-1 text-xs text-text hover:bg-bg disabled:opacity-50"
                      >
                        {s.stopped ? 'Resume' : 'Stop'}
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </>
      )}
    </div>
  )
}
