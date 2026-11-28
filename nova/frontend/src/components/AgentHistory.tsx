/**
 * The Agent's History list, shared by the surfaces that offer it (stardelt/stardelt#2418
 * D3, extracted from the panel): the caller's own last 20 conversations, newest first, the
 * pinned ones first.
 *
 * Pinning keeps a conversation for good; deleting removes one (maintainer, 2026-11-28).
 * Both act on the caller's own rows only — the API answers a foreign id with a 404.
 */
import { useState } from 'react'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { api, errorMessage, type AskConversation } from '../api'
import { formatTime } from '../format'

/** The list, its pin and delete actions, and the sentences that say what went wrong. */
export function AgentHistory({ conversations, error, onOpen }: {
  /** The caller's own conversations, newest first. */
  conversations: AskConversation[]
  /** Why the list is not there, when the query failed. */
  error?: unknown
  /** Show one stored conversation as it was; the model is never asked again. */
  onOpen: (conversation: AskConversation) => void
}) {
  const queryClient = useQueryClient()
  const [confirmId, setConfirmId] = useState<number | null>(null)
  const [historyError, setHistoryError] = useState<string | null>(null)
  const refreshHistory = () => {
    void queryClient.invalidateQueries({ queryKey: ['ask', 'history'] })
  }
  const pin = useMutation({
    mutationFn: ({ id, pinned }: { id: number; pinned: boolean }) => api.askHistoryPin(id, pinned),
    onSuccess: () => {
      setHistoryError(null)
      refreshHistory()
    },
    onError: e => setHistoryError(errorMessage(e)),
  })
  const remove = useMutation({
    mutationFn: (id: number) => api.askHistoryDelete(id),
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
  function historyRow(c: AskConversation) {
    return (
      <div key={c.id} className="flex items-start gap-1">
        <button
          type="button"
          className="btn-ghost min-w-0 flex-1 text-left"
          data-testid="history-open"
          onClick={() => onOpen(c)}
        >
          <span className="block truncate text-sm">{c.question}</span>
          <span className="block text-xs text-text-mute">
            {formatTime(c.createdAt)}
            {c.explain === 'passed' && ' ✓ checked'}
            {c.explain === 'failed' && ' ✕ not runnable'}
          </span>
        </button>
        {confirmId === c.id ? (
          <span className="flex items-center gap-1 py-1">
            <span className="text-xs text-text-dim">Delete this conversation?</span>
            <button type="button" className="btn-ghost px-2 py-1 text-xs" onClick={() => remove.mutate(c.id)}>Delete</button>
            <button type="button" className="btn-ghost px-2 py-1 text-xs" onClick={() => setConfirmId(null)}>Cancel</button>
          </span>
        ) : (
          <>
            <button
              type="button"
              className={`btn-ghost px-2 py-1${c.pinned ? '' : ' opacity-40'}`}
              aria-label={c.pinned ? 'Unpin' : 'Pin'}
              aria-pressed={c.pinned}
              onClick={() => pin.mutate({ id: c.id, pinned: !c.pinned })}
            >📌</button>
            <button
              type="button"
              className="btn-ghost px-2 py-1"
              aria-label="Delete"
              onClick={() => setConfirmId(c.id)}
            >✕</button>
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
