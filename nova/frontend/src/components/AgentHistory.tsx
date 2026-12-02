/**
 * The Agent's History list, shared by the surfaces that offer it (stardelt/stardelt#2418
 * D3, extracted from the panel): the caller's own conversations, pinned first, then by
 * their last turn, newest first (stardelt/stardelt#2466 D5).
 *
 * A row is a conversation, not a question: its first question, how many turns it holds and
 * when it last changed. Opening it restores every turn. Pinning keeps a conversation for
 * good; deleting removes one (maintainer, 2026-11-28). Both act on the caller's own rows
 * only — the API answers a foreign id with a 404.
 */
import { useState } from 'react'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { api, errorMessage, type AskConversationSummary } from '../api'
import { formatTime } from '../format'
import { Button } from '@/components/ui/button'

/** The query key the panel reads its History list by, so an action here refreshes it. */
export const CONVERSATIONS_KEY = ['ask', 'conversations'] as const

/** How long ago a conversation last changed, in words; an old one keeps its date. */
function relativeTime(iso: string): string {
  const then = new Date(iso).getTime()
  if (Number.isNaN(then)) return formatTime(iso)
  const minutes = Math.floor((Date.now() - then) / 60_000)
  if (minutes < 1) return 'just now'
  if (minutes < 60) return `${minutes} min ago`
  const hours = Math.floor(minutes / 60)
  if (hours < 24) return `${hours} h ago`
  const days = Math.floor(hours / 24)
  if (days < 30) return `${days} day${days === 1 ? '' : 's'} ago`
  return formatTime(iso)
}

/** `1 turn`, `3 turns`. */
function turnsLabel(turns: number): string {
  return `${turns} turn${turns === 1 ? '' : 's'}`
}

/** The list, its pin and delete actions, and the sentences that say what went wrong. */
export function AgentHistory({ conversations, error, onOpen }: {
  /** The caller's own conversations, pinned first, then newest first. */
  conversations: AskConversationSummary[]
  /** Why the list is not there, when the query failed. */
  error?: unknown
  /** Open one stored conversation with every turn; the model is never asked again. */
  onOpen: (conversation: AskConversationSummary) => void
}) {
  const queryClient = useQueryClient()
  const [confirmId, setConfirmId] = useState<number | null>(null)
  const [historyError, setHistoryError] = useState<string | null>(null)
  const refreshHistory = () => {
    void queryClient.invalidateQueries({ queryKey: CONVERSATIONS_KEY })
  }
  const pin = useMutation({
    mutationFn: ({ id, pinned }: { id: number; pinned: boolean }) => api.askConversationPin(id, pinned),
    onSuccess: () => {
      setHistoryError(null)
      refreshHistory()
    },
    onError: e => setHistoryError(errorMessage(e)),
  })
  const remove = useMutation({
    mutationFn: (id: number) => api.askConversationDelete(id),
    onSuccess: () => {
      setConfirmId(null)
      setHistoryError(null)
      refreshHistory()
    },
    onError: e => setHistoryError(errorMessage(e)),
  })
  const pinned = conversations.filter(c => c.pinned)
  const unpinned = conversations.filter(c => !c.pinned)

  /** One History row: opening it, pinning it and deleting it are siblings (#2396). */
  function historyRow(c: AskConversationSummary) {
    return (
      <div key={c.id} className="flex items-start gap-1">
        <Button
          type="button"
          variant="raised"
          className="min-w-0 flex-1 flex-col items-stretch text-left"
          data-testid="history-open"
          onClick={() => onOpen(c)}
        >
          <span className="block w-full truncate text-sm" title={c.title}>{c.title}</span>
          <span className="block w-full text-xs text-text-mute">
            {turnsLabel(c.turns)} · {relativeTime(c.updatedAt)}
          </span>
        </Button>
        {confirmId === c.id ? (
          <span className="flex items-center gap-1 py-1">
            <span className="text-xs text-text-dim">Delete this conversation?</span>
            <Button type="button" variant="raised" className="px-2 py-1 text-xs" onClick={() => remove.mutate(c.id)}>Delete</Button>
            <Button type="button" variant="raised" className="px-2 py-1 text-xs" onClick={() => setConfirmId(null)}>Cancel</Button>
          </span>
        ) : (
          <>
            <Button
              type="button"
              variant="raised"
              className={`px-2 py-1${c.pinned ? '' : ' opacity-40'}`}
              aria-label={c.pinned ? 'Unpin' : 'Pin'}
              aria-pressed={c.pinned}
              onClick={() => pin.mutate({ id: c.id, pinned: !c.pinned })}
            >📌</Button>
            <Button
              type="button"
              variant="raised"
              className="px-2 py-1"
              aria-label="Delete"
              onClick={() => setConfirmId(c.id)}
            >✕</Button>
          </>
        )}
      </div>
    )
  }

  return (
    <div id="ask-history" className="space-y-1">
      {conversations.length === 0 && error == null && (
        <p className="text-sm text-text-dim">No questions yet.</p>
      )}
      {error != null && (
        <p role="status" className="text-sm text-text-dim">{errorMessage(error)}</p>
      )}
      {historyError != null && (
        <p role="status" className="text-sm text-text-dim">{historyError}</p>
      )}
      {pinned.length > 0 && (
        <p className="px-1 pt-1 text-xs text-text-mute">Pinned</p>
      )}
      {pinned.map(historyRow)}
      {unpinned.map(historyRow)}
    </div>
  )
}
