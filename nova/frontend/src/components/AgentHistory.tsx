/**
 * The Agent's History list, shared by the surfaces that offer it (stardelt/stardelt#2418
 * D3, extracted from the panel): the caller's own conversations, pinned first, then by
 * their last turn, newest first (stardelt/stardelt#2466 D5), and grouped by local day
 * (stardelt/stardelt#3610).
 *
 * A row is a conversation, not a question: its first question, with the turn count and
 * when it last changed in its tooltip. Opening it restores every turn. Pinning keeps a
 * conversation for good; deleting removes one (maintainer, 2026-11-28). Both act on the
 * caller's own rows only — the API answers a foreign id with a 404.
 */
import { useState } from 'react'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { api, errorMessage, type AskConversationSummary, type AskRunSummary } from '../api'
import { formatTime } from '../format'
import { Button, buttonVariants } from '@/components/ui/button'
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu'
import { Input } from '@/components/ui/input'

/** The query key the panel reads its History list by, so an action here refreshes it. */
export const CONVERSATIONS_KEY = ['ask', 'conversations'] as const

const GROUP_ORDER = ['Today', 'Yesterday', 'Previous 7 days', 'Previous 30 days', 'Older'] as const

/** Which date heading a conversation belongs under, by local calendar day. */
export function historyGroup(
  updatedAt: string,
  now: Date,
): 'Today' | 'Yesterday' | 'Previous 7 days' | 'Previous 30 days' | 'Older' {
  const then = new Date(updatedAt)
  if (Number.isNaN(then.getTime())) return 'Older'
  const localDay = (date: Date) => Date.UTC(date.getFullYear(), date.getMonth(), date.getDate())
  const days = Math.round((localDay(now) - localDay(then)) / 86_400_000)
  if (days === 0) return 'Today'
  if (days === 1) return 'Yesterday'
  if (days >= 2 && days <= 7) return 'Previous 7 days'
  if (days >= 8 && days <= 30) return 'Previous 30 days'
  return 'Older'
}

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

/** `1 step`, `3 steps`. */
function stepsLabel(steps: number): string {
  return `${steps} step${steps === 1 ? '' : 's'}`
}

/** The list, its pin and delete actions, and the sentences that say what went wrong. */
export function AgentHistory({ conversations, error, onOpen, currentId, runs = [] }: {
  /** The caller's own conversations, pinned first, then newest first. */
  conversations: AskConversationSummary[]
  /** Why the list is not there, when the query failed. */
  error?: unknown
  /** Open one stored conversation with every turn; the model is never asked again. */
  onOpen: (conversation: AskConversationSummary) => void
  /** The conversation open beside the list, if any. */
  currentId?: number | null
  /** The caller's Agent runs, so a running conversation shows it (#3723 slice 3). */
  runs?: AskRunSummary[]
}) {
  const queryClient = useQueryClient()
  const [confirmId, setConfirmId] = useState<number | null>(null)
  const [historyError, setHistoryError] = useState<string | null>(null)
  const [filter, setFilter] = useState('')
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
  const canFilter = conversations.length > 8
  const needle = filter.trim().toLowerCase()
  const visible = canFilter && needle !== ''
    ? conversations.filter(c => c.title.toLowerCase().includes(needle))
    : conversations
  const pinned = visible.filter(c => c.pinned)
  const unpinned = visible.filter(c => !c.pinned)
  const now = new Date()
  const datedGroups = GROUP_ORDER
    .map(name => ({ name, rows: unpinned.filter(c => historyGroup(c.updatedAt, now) === name) }))
    .filter(group => group.rows.length > 0)

  /** One History row: opening it, pinning it and deleting it are siblings (#2396). */
  function historyRow(c: AskConversationSummary) {
    const current = currentId != null && c.id === currentId
    const running = runs.find(run => run.conversation === c.id && run.state === 'running')
    return (
      <div key={c.id}>
        <div data-testid="history-row" className="group flex items-center">
          <div className="min-w-0 flex-1">
            <button
              type="button"
              data-testid="history-open"
              aria-current={current ? 'true' : undefined}
              className={`w-full min-w-0 truncate rounded px-2 py-1 text-left text-sm hover:bg-bg-soft${current ? ' bg-bg-soft font-medium' : ''}`}
              title={`${c.title} — ${turnsLabel(c.turns)}, ${relativeTime(c.updatedAt)}`}
              onClick={() => onOpen(c)}
            >
              {c.title}
            </button>
            {running && (
              <p
                data-testid="history-running"
                className="flex items-center gap-1.5 px-2 pb-1 text-xs text-text-mute"
              >
                <span className="inline-block h-1.5 w-1.5 shrink-0 animate-pulse rounded-full bg-accent" aria-hidden="true" />
                Running · {stepsLabel(running.stepCount)}
              </p>
            )}
          </div>
          <DropdownMenu>
            <DropdownMenuTrigger
              type="button"
              className={buttonVariants({
                variant: 'ghost',
                size: 'icon-xs',
                className: 'shrink-0 text-text-dim opacity-0 group-hover:opacity-100 focus-visible:opacity-100 data-popup-open:opacity-100 [@media(hover:none)]:opacity-100',
              })}
              aria-label="Conversation actions"
            >
              …
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              <DropdownMenuItem onClick={() => pin.mutate({ id: c.id, pinned: !c.pinned })}>
                {c.pinned ? 'Unpin' : 'Pin'}
              </DropdownMenuItem>
              <DropdownMenuItem variant="destructive" onClick={() => setConfirmId(c.id)}>
                Delete
              </DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
        </div>
        {confirmId === c.id && (
          <span className="flex items-center gap-1 py-1 pl-2">
            <span className="text-xs text-text-dim">Delete this conversation?</span>
            <Button type="button" variant="raised" className="px-2 py-1 text-xs" onClick={() => remove.mutate(c.id)}>Delete</Button>
            <Button type="button" variant="raised" className="px-2 py-1 text-xs" onClick={() => setConfirmId(null)}>Cancel</Button>
          </span>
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
      {canFilter && (
        <Input
          aria-label="Filter conversations"
          placeholder="Filter"
          value={filter}
          onChange={e => setFilter(e.target.value)}
          className="h-8 text-sm"
        />
      )}
      {conversations.length > 0 && visible.length === 0 && (
        <p className="px-2 py-1 text-sm text-text-dim">No conversation matches.</p>
      )}
      {pinned.length > 0 && (
        <>
          <h3 className="px-2 pt-3 pb-1 text-xs font-medium text-text-mute">Pinned</h3>
          {pinned.map(historyRow)}
        </>
      )}
      {datedGroups.map(group => (
        <div key={group.name}>
          <h3 className="px-2 pt-3 pb-1 text-xs font-medium text-text-mute">{group.name}</h3>
          {group.rows.map(historyRow)}
        </div>
      ))}
    </div>
  )
}
