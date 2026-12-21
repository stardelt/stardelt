/**
 * The Agent runs this person has, shared by the panel, the page and the shell
 * (stardelt/stardelt#3723 slice 3): one query key, one polling rule, and the browser-tab
 * channel that tells other tabs a run just started.
 */
import { useQuery } from '@tanstack/react-query'
import { api, type AskRunStart, type AskRunSummary } from './api'

/** The query key every surface reads `GET /api/ask/runs` under. */
export const ASK_RUNS_KEY = ['ask-runs'] as const

/** The channel name tabs of the same browser share run starts over. */
const RUNS_CHANNEL = 'nova-agent-runs'

/**
 * The caller's running and recently finished Agent runs, as `GET /api/ask/runs` lists them.
 * An answer that is not `{ runs: [...] }` (a stub or an old backend answering `[]`) reads as
 * no runs rather than taking a page down.
 */
export function useAskRuns(intervalMs: number, enabled = true): AskRunSummary[] {
  const query = useQuery({
    queryKey: ASK_RUNS_KEY,
    queryFn: api.askRuns,
    retry: false,
    enabled,
    refetchInterval: enabled ? intervalMs : false,
  })
  return Array.isArray(query.data?.runs) ? query.data.runs : []
}

/** Tell other tabs of this browser that a question just started a run. */
export function broadcastRunStarted(run: AskRunStart): void {
  if (typeof BroadcastChannel === 'undefined') return
  const channel = new BroadcastChannel(RUNS_CHANNEL)
  try {
    channel.postMessage({
      type: 'run-started',
      id: run.id,
      conversation: run.conversation,
      startedAt: run.startedAt,
    })
  } finally {
    channel.close()
  }
}

/** Hear a run start from another tab; returns the unsubscribe function. */
export function subscribeRunStarted(onRun: (run: AskRunStart) => void): () => void {
  if (typeof BroadcastChannel === 'undefined') return () => {}
  const channel = new BroadcastChannel(RUNS_CHANNEL)
  channel.onmessage = (event: MessageEvent) => {
    const message = event.data as Partial<AskRunStart> & { type?: string } | null
    if (message?.type !== 'run-started') return
    if (typeof message.id !== 'string' || typeof message.startedAt !== 'string') return
    onRun({
      id: message.id,
      conversation: typeof message.conversation === 'number' ? message.conversation : null,
      startedAt: message.startedAt,
    })
  }
  return () => channel.close()
}
