import { useEffect, useMemo, useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { api, type AdminCatalog } from '../api'
import ErrorBox from '../components/ErrorBox'
import { Button } from '@/components/ui/button'
import { ViewChoice, ByCatalog, Matrix } from '../components/AdminCatalogViews'
import { EditCatalogDialog } from '../components/EditCatalogDialog'
import { NewTeamDialog } from '../components/NewTeamDialog'
import { andList, type View } from '../components/adminCatalogs'
import { useCatalogApply } from '../hooks'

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

  const { pending, outcomes, markPending, clearOutcome } = useCatalogApply(
    catalogs.data ?? [],
    catalogs.refetch,
  )

  // A new team space's rows arrive with the refetch the create triggered; each one joins
  // the same pending poll as an edited catalog, so the sync's GrantsReady shows on the row.
  useEffect(() => {
    const answer = catalogs.data
    if (!answer || awaitingCreate.length === 0) return
    const ready = awaitingCreate.flatMap((name) => {
      const row = answer.find((catalog) => catalog.name === name)
      return row && typeof row.generation === 'number'
        ? [{ name, generation: row.generation }]
        : []
    })
    if (ready.length === 0) return
    for (const { name, generation } of ready) {
      if (!pending[name]) markPending(name, generation)
    }
    setAwaitingCreate((current) => current.filter((name) => !ready.some((row) => row.name === name)))
    // `pending` is intentionally read at the moment the rows arrive; adding it to the
    // dependencies would re-run the effect on every poll.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [catalogs.data, awaitingCreate])

  /** A successful save: show the returned row at once, then wait for the sync to catch up. */
  function saved(row: AdminCatalog) {
    queryClient.setQueryData<AdminCatalog[]>(['admin-catalogs'], (current) =>
      current ? current.map((catalog) => (catalog.name === row.name ? row : catalog)) : [row],
    )
    clearOutcome(row.name)
    setEditing(null)
    if (typeof row.generation === 'number') {
      markPending(row.name, row.generation)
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
