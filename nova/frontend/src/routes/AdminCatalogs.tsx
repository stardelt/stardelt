import { useEffect, useMemo, useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { api, type AdminCatalog } from '../api'
import ErrorBox from '../components/ErrorBox'
import { Button } from '@/components/ui/button'
import { ViewChoice, ByCatalog, Matrix } from '../components/AdminCatalogViews'
import { EditCatalogDialog } from '../components/EditCatalogDialog'
import { NewTeamDialog } from '../components/NewTeamDialog'
import {
  POLL_LIMIT_MS,
  POLL_MS,
  UNKNOWN_GROUP_SENTENCE,
  andList,
  omit,
  type Outcome,
  type Pending,
  type View,
} from '../components/adminCatalogs'

// Administrator view of every catalog and its grants (stardelt-nova#251), and the one
// write (stardelt-nova#253): an administrator changes the owner, managed access, grants and
// tags in the Edit dialog, which sends a merge patch on the Catalog resource. The
// resource stays the source of truth; the access-sync job applies the new spec to
// Lakekeeper within about two minutes, and the page polls until it reports back.
//
// There is one answer behind both views: `GET /api/admin/catalogs` holds the Catalog
// resources of the platform namespace. The page only arranges that answer two ways —
// one catalog per row (what a catalog allows and what its last sync reported), or one
// group per row (who holds what, catalog by catalog). The Matrix is read from the same
// rows, so the two views cannot disagree.

export default function AdminCatalogs() {
  const queryClient = useQueryClient()
  const catalogs = useQuery({ queryKey: ['admin-catalogs'], queryFn: api.adminCatalogs })
  const [view, setView] = useState<View>('by-catalog')
  const [filter, setFilter] = useState('')
  const [editing, setEditing] = useState<AdminCatalog | null>(null)
  const [creatingTeam, setCreatingTeam] = useState(false)
  const [notice, setNotice] = useState<string | null>(null)
  // The names a just-created team space made, until the list has a row for each: the rows
  // join the same pending poll as an edited catalog, so the sync's GrantsReady appears
  // without a reload.
  const [awaitingCreate, setAwaitingCreate] = useState<string[]>([])
  const [pending, setPending] = useState<Record<string, Pending>>({})
  const [outcomes, setOutcomes] = useState<Record<string, Outcome>>({})

  // The API orders the rows (stardelt-nova#109): configured layers first, then
  // alphabetically. Both views use that order, so a list the API already sorted is never
  // rearranged here.
  const rows = catalogs.data ?? []

  // Every group the page knows, for both datalists in the dialog: owners and grantees.
  const knownGroups = useMemo(() => {
    const all = new Set<string>()
    for (const catalog of rows) {
      if (catalog.owner) all.add(catalog.owner)
      for (const grant of catalog.grants) all.add(grant.group)
    }
    return [...all].sort((a, b) => a.localeCompare(b))
  }, [rows])

  const pendingCount = Object.keys(pending).length
  const refetch = catalogs.refetch

  // While a change waits for the access-sync job, ask the list every 5 s. At three
  // minutes the honest answer is that the sync has not reported back, not a spinner.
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

  // A change is applied when the sync ran and `observedGeneration` equals the generation
  // the save answered. GrantsReady is the sync's verdict on the grants themselves.
  useEffect(() => {
    const answer = catalogs.data
    if (!answer || pendingCount === 0) return
    const done: Record<string, Outcome> = {}
    for (const [name, state] of Object.entries(pending)) {
      const row = answer.find((catalog) => catalog.name === name)
      if (!row || row.generation !== state.generation) continue
      if (row.observedGeneration !== state.generation) continue
      const grants = row.conditions.find((condition) => condition.type === 'GrantsReady')
      if (grants?.status === 'True') {
        done[name] = { kind: 'applied' }
      } else if (grants?.reason === 'UnknownGroup') {
        done[name] = { kind: 'alert', message: UNKNOWN_GROUP_SENTENCE }
      } else {
        done[name] = {
          kind: 'alert',
          message:
            grants?.message ?? 'The access-sync job could not apply this change; its conditions show why.',
        }
      }
    }
    if (Object.keys(done).length > 0) {
      setPending((current) => omit(current, Object.keys(done)))
      setOutcomes((current) => ({ ...current, ...done }))
    }
  }, [catalogs.data, pending, pendingCount])

  // A new team space's rows arrive with the refetch the create triggered; each one joins
  // the same pending poll as an edited catalog, so the sync's GrantsReady shows on the row.
  useEffect(() => {
    const answer = catalogs.data
    if (!answer || awaitingCreate.length === 0) return
    const now = Date.now()
    const ready = awaitingCreate.flatMap((name) => {
      const row = answer.find((catalog) => catalog.name === name)
      return row && typeof row.generation === 'number'
        ? [{ name, generation: row.generation }]
        : []
    })
    if (ready.length === 0) return
    setPending((current) => {
      const next = { ...current }
      for (const { name, generation } of ready) {
        if (!next[name]) next[name] = { generation, startedAt: now }
      }
      return next
    })
    setAwaitingCreate((current) => current.filter((name) => !ready.some((row) => row.name === name)))
  }, [catalogs.data, awaitingCreate])

  /** A successful save: show the returned row at once, then wait for the sync to catch up. */
  function saved(row: AdminCatalog) {
    queryClient.setQueryData<AdminCatalog[]>(['admin-catalogs'], (current) =>
      current ? current.map((catalog) => (catalog.name === row.name ? row : catalog)) : [row],
    )
    setOutcomes((current) => omit(current, [row.name]))
    setEditing(null)
    if (typeof row.generation === 'number') {
      setPending((current) => ({
        ...current,
        [row.name]: { generation: row.generation as number, startedAt: Date.now() },
      }))
    }
  }

  /** A successful create: say what was made, then refresh both lists and watch the sync. */
  function created(names: string[]) {
    setCreatingTeam(false)
    setNotice(`Created ${andList(names)}.`)
    setAwaitingCreate(names)
    void queryClient.invalidateQueries({ queryKey: ['admin-catalogs'] })
    void queryClient.invalidateQueries({ queryKey: ['catalog', 'catalogs'] })
  }

  return (
    <div className="max-w-6xl space-y-5">
      <header className="flex flex-wrap items-start justify-between gap-3">
        <div>
          <h1 className="text-2xl font-bold tracking-tight">Catalogs</h1>
          <p className="text-text-mute text-sm mt-1">
            Platform administrators can do everything in every catalog; they are not listed.
            Permissions are catalog-wide today.
          </p>
        </div>
        <Button type="button" onClick={() => setCreatingTeam(true)}>
          New team space
        </Button>
      </header>

      {notice && (
        <p className="text-sm text-ok" role="status">{notice}</p>
      )}

      {catalogs.isLoading && <div className="text-text-mute text-sm">loading…</div>}
      {catalogs.isError && (
        <ErrorBox error={catalogs.error} onRetry={() => catalogs.refetch()} />
      )}

      {catalogs.isSuccess && (
        <>
          <fieldset>
            <legend className="label mb-1.5">View</legend>
            <div className="inline-flex max-w-full flex-wrap rounded-[10px] border border-border bg-bg-soft/40 p-0.5">
              <ViewChoice
                value="by-catalog"
                label="By catalog"
                checked={view === 'by-catalog'}
                onChange={() => setView('by-catalog')}
              />
              <ViewChoice
                value="matrix"
                label="Matrix"
                checked={view === 'matrix'}
                onChange={() => setView('matrix')}
              />
            </div>
          </fieldset>

          {view === 'by-catalog'
            ? (
              <ByCatalog
                rows={rows}
                pending={pending}
                outcomes={outcomes}
                onEdit={setEditing}
              />
            )
            : <Matrix rows={rows} filter={filter} onFilter={setFilter} />}
        </>
      )}

      {editing && (
        <EditCatalogDialog
          catalog={editing}
          knownGroups={knownGroups}
          onClose={() => setEditing(null)}
          onSaved={saved}
        />
      )}

      {creatingTeam && (
        <NewTeamDialog
          knownGroups={knownGroups}
          onClose={() => setCreatingTeam(false)}
          onCreated={created}
        />
      )}
    </div>
  )
}
