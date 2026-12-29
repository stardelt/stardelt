// Hooks more than one screen uses. A read that many pages share has its query key here, once.

import { useQuery } from '@tanstack/react-query'
import { useEffect, useRef, useState } from 'react'
import { api } from './api'
import {
  POLL_LIMIT_MS,
  POLL_MS,
  UNKNOWN_GROUP_SENTENCE,
  omit,
  type Outcome,
  type Pending,
} from './components/adminCatalogs'
import type { NavBadges } from './nav'

/** The signed-in person (`GET /api/me`): one query key for every page and component. */
export function useMe() {
  return useQuery({ queryKey: ['me'], queryFn: api.me })
}

/**
 * The navigation's badges (#3093): the proposals waiting for the person's decision, read once a
 * minute. A failed or odd answer shows no badge: the navigation never shows an error for it.
 */
export function useNavBadges(): NavBadges {
  const proposals = useQuery({
    queryKey: ['proposal-count'],
    queryFn: api.proposalCount,
    staleTime: 30_000,
    refetchInterval: 60_000,
    retry: false,
  })
  const review = proposals.data?.review
  return typeof review === 'number'
    ? { proposals: { count: review, capped: proposals.data?.capped === true } }
    : {}
}

/** A value typed into a box, applied once the person stops typing for `ms` milliseconds. */
export function useDebounced<T>(value: T, ms: number): T {
  const [debounced, setDebounced] = useState(value)
  useEffect(() => {
    const timer = setTimeout(() => setDebounced(value), ms)
    return () => clearTimeout(timer)
  }, [value, ms])
  return debounced
}

/**
 * The first menu item takes focus when a menu opens by pointer (stardelt/stardelt#2866).
 * A keyboard open already focused an item, so leave that one where it is.
 */
export function useMenuFirstItemFocus<T extends HTMLElement>() {
  const ref = useRef<T>(null)
  const onOpenChange = (open: boolean) => {
    if (!open) return
    requestAnimationFrame(() => {
      const el = ref.current
      if (el && !el.querySelector('[role="menuitem"]:focus')) {
        el.querySelector<HTMLElement>('[role="menuitem"]')?.focus()
      }
    })
  }
  return { ref, onOpenChange }
}

/** The fields a catalog row needs for the access-sync pending poll: the admin and owner
 * pages read the same two shapes (`AdminCatalog` and `Catalog`). */
export type CatalogSyncCondition = {
  type: string
  status: string
  reason?: string | null
  message?: string | null
}
export type CatalogSyncRow = {
  name: string
  generation?: number | null
  observedGeneration?: number | null
  conditions?: CatalogSyncCondition[]
}

/**
 * The one pending/outcome poll both catalog pages use (admin and owner): while a change
 * waits for the access-sync job, ask the list every 5 s; at three minutes the honest answer
 * is that the sync has not reported back, not a spinner. A change is applied when the sync
 * ran and `observedGeneration` equals the generation the save answered; `GrantsReady` is the
 * sync's verdict on the grants themselves.
 */
export function useCatalogApply<T extends CatalogSyncRow>(
  rows: T[] | undefined,
  refetch: () => unknown,
) {
  const [pending, setPending] = useState<Record<string, Pending>>({})
  const [outcomes, setOutcomes] = useState<Record<string, Outcome>>({})
  const pendingCount = Object.keys(pending).length

  useEffect(() => {
    if (pendingCount === 0) return
    const timer = window.setInterval(() => {
      const now = Date.now()
      const expired = Object.entries(pending)
        .filter(([, state]) => now - state.startedAt >= POLL_LIMIT_MS)
        .map(([name]) => name)
      if (expired.length > 0) {
        setPending((current) => omit(current, expired))
        setOutcomes((current) => ({
          ...current,
          ...Object.fromEntries(expired.map((name) => [name, { kind: 'waiting' as const }])),
        }))
      }
      void refetch()
    }, POLL_MS)
    return () => window.clearInterval(timer)
  }, [pending, pendingCount, refetch])

  useEffect(() => {
    if (!rows || pendingCount === 0) return
    const done: Record<string, Outcome> = {}
    for (const [name, state] of Object.entries(pending)) {
      const row = rows.find((catalog) => catalog.name === name)
      if (!row || row.generation !== state.generation) continue
      if (row.observedGeneration !== state.generation) continue
      const grants = (row.conditions ?? []).find((condition) => condition.type === 'GrantsReady')
      if (grants?.status === 'True') {
        done[name] = { kind: 'applied' }
      } else if (grants?.reason === 'UnknownGroup') {
        done[name] = { kind: 'alert', message: UNKNOWN_GROUP_SENTENCE }
      } else {
        done[name] = {
          kind: 'alert',
          message:
            grants?.message ??
            'The access-sync job could not apply this change; its conditions show why.',
        }
      }
    }
    if (Object.keys(done).length > 0) {
      setPending((current) => omit(current, Object.keys(done)))
      setOutcomes((current) => ({ ...current, ...done }))
    }
  }, [rows, pending, pendingCount])

  const markPending = (name: string, generation: number) => {
    setPending((current) => ({
      ...current,
      [name]: { generation, startedAt: Date.now() },
    }))
  }
  const clearOutcome = (name: string) => {
    setOutcomes((current) => omit(current, [name]))
  }
  return { pending, outcomes, markPending, clearOutcome }
}
