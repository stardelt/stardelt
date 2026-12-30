import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Link, useSearchParams } from 'react-router-dom'
import { ApiError, api, type Catalog, type CatalogList, type SampleLoaded } from '../api'
import { useState } from 'react'
import { useCatalogApply } from '../hooks'
import { useCatalogs } from '../catalogList'
import EditCatalogGrantsDialog from './EditCatalogGrantsDialog'
import { WAITING_SENTENCE } from './adminCatalogs'
import ErrorBox from './ErrorBox'
import EnvironmentBadge from './EnvironmentBadge'
import ExternalBadge from './ExternalBadge'
import LayerBadge from './LayerBadge'
import ObjectIcon from './ObjectIcon'
import SupervisionBadge from './SupervisionBadge'
import { formatCount, relativeTime } from '../format'
import { Button, buttonVariants } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { cn } from 'cn'

/** A 403 says no: the person's grants do not change by asking again. */
function forbidden(error: unknown): boolean {
  if (error instanceof ApiError) return error.status === 403
  return !!error && typeof error === 'object' && 'status' in error && (error as { status?: unknown }).status === 403
}

/** The verbs a group reads with, and the ones it writes with (`VERBS` in `AdminCatalogs.tsx`
 * is the full set). */
const READ_VERBS = ['browse', 'select']
const WRITE_VERBS = ['write', 'create', 'manage']

/** "2 h ago · 3 tables optimized" / "· 1 failed" / "—". */
function maintenanceLine(m?: Catalog['maintenance']): string {
  if (!m?.lastRun) return '—'
  const when = relativeTime(Date.parse(m.lastRun))
  const done = m.tablesDone != null ? `${m.tablesDone} tables optimized` : 'run finished'
  const failed = m.tablesFailed ? ` · ${m.tablesFailed} failed` : ''
  return `${when} · ${done}${failed}`
}

/**
 * The right pane's page for a catalog (stardelt-nova#584): what the catalog is and who may
 * use it, then its schemas. The left pane is navigation only, so the description, the owner
 * and the grants belong here, next to the object they describe.
 *
 * The owner, the description and the grants are the catalog's `Catalog` resource (the API
 * sends them with the catalog list). A person who may not write is told whom to ask only
 * when there is an owner to ask.
 */
export default function CatalogOverview({ catalog }: { catalog: Catalog }) {
  const [, setParams] = useSearchParams()
  const grants = catalog.grants ?? []
  const tags = catalog.tags ?? []
  const groupsWith = (verbs: string[]) =>
    [...new Set(grants.filter((grant) => verbs.includes(grant.verb)).map((grant) => grant.group))]
  const read = groupsWith(READ_VERBS)
  const write = groupsWith(WRITE_VERBS)
  const owner = catalog.owner || undefined
  const description = catalog.description || undefined
  const isExternal = catalog.source === 'external'
  const canWrite = catalog.canWrite === true && !isExternal
  // The API decides whether this caller may change the grants as the owner group; the
  // resourceVersion check keeps a catalog without a Catalog resource from opening a
  // dialog whose Save could only be refused.
  const canEditAccess = catalog.canEditGrants === true && catalog.resourceVersion != null
  const queryClient = useQueryClient()
  const catalogs = useCatalogs()
  const knownGroups = [
    ...new Set(
      (catalogs.data?.catalogs ?? []).flatMap((row) => [
        ...(row.owner ? [row.owner] : []),
        ...(row.grants ?? []).map((grant) => grant.group),
      ]),
    ),
  ].sort((a, b) => a.localeCompare(b))
  const { pending, outcomes, markPending, clearOutcome } = useCatalogApply(
    catalogs.data?.catalogs ?? [],
    catalogs.refetch,
  )
  const accessOutcome = outcomes[catalog.name]
  const accessPending = pending[catalog.name] != null
  const [loaded, setLoaded] = useState<SampleLoaded | null>(null)
  const [editingAccess, setEditingAccess] = useState(false)
  const [savedWithoutGeneration, setSavedWithoutGeneration] = useState(false)
  // The sample is created as the caller, into <catalog>.samples.trips; a read-only person
  // would get a 403, so the button is offered only where they may write.
  const loadSample = useMutation({
    mutationFn: () => api.loadSample('trips', catalog.name),
    onSuccess: (answer) => {
      setLoaded(answer)
      void queryClient.invalidateQueries({ queryKey: ['catalog', 'namespaces', catalog.name] })
      void queryClient.invalidateQueries({ queryKey: ['catalog', 'catalogs'] })
    },
  })

  const namespaces = useQuery({
    queryKey: ['catalog', 'namespaces', catalog.name],
    queryFn: () => api.namespaces(catalog.name),
  })
  const schemas = namespaces.data?.namespaces ?? []

  // The catalog's eval score (#125 point 4): the same rule the Evals page uses — the
  // questions that have a run, passed over run. A catalog with no run yet shows nothing.
  const evals = useQuery({ queryKey: ['evals', catalog.name], queryFn: () => api.evals(catalog.name) })
  // A body that is not a list is an error like any other: the score line stays out and the
  // page still shows its schemas.
  const evalRows = Array.isArray(evals.data) ? evals.data : []
  const evalRuns = evalRows.filter((row) => row.lastRun)
  const evalPassed = evalRuns.filter((row) => row.lastRun?.passed).length

  /** Opens a schema. The tree reads the same params; the schema page follows in its own ticket. */
  const openSchema = (schema: string) => {
    const next = new URLSearchParams({ catalog: catalog.name, ns: schema })
    setParams(next)
  }

  return (
    <div className="card p-5 space-y-5">
      <header className="space-y-2">
        <h1 className="text-xl font-semibold flex items-center gap-2 flex-wrap">
          <ObjectIcon kind="catalog" />
          <span className="font-mono break-words">{catalog.name}</span>
          <LayerBadge layer={catalog.layer} />
          <EnvironmentBadge environment={catalog.environment} />
          <SupervisionBadge supervision={catalog.supervision} />
          <ExternalBadge external={catalog.external} />
        </h1>
        {description ? (
          <p className="text-text-dim break-words">{description}</p>
        ) : (
          <p className="text-text-mute text-sm">No description yet.</p>
        )}
        {tags.length > 0 && (
          <ul className="flex flex-wrap gap-1.5" aria-label="Tags">
            {tags.map((tag) => (
              <li key={tag} className="min-w-0 max-w-full">
                <Badge variant="outline" className="h-auto whitespace-normal break-words text-text-dim">
                  {tag}
                </Badge>
              </li>
            ))}
          </ul>
        )}
      </header>

      {evalRuns.length > 0 && (
        <p className="text-sm">
          <Link
            className="text-accent hover:underline"
            to={`/evals?catalog=${encodeURIComponent(catalog.name)}`}
          >
            {evalPassed} of {evalRuns.length} evals passed
          </Link>
        </p>
      )}

      <dl className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-5 gap-x-6 gap-y-3 text-sm">
        <div>
          <dt className="text-[11px] uppercase tracking-widest text-text-mute">Owner</dt>
          <dd className="break-words">{owner ?? '—'}</dd>
        </div>
        <div>
          <dt className="text-[11px] uppercase tracking-widest text-text-mute">Read</dt>
          <dd className="break-words">{read.length > 0 ? read.join(', ') : '—'}</dd>
        </div>
        {!isExternal && (
          <div>
            <dt className="text-[11px] uppercase tracking-widest text-text-mute">Write</dt>
            <dd className="break-words">{write.length > 0 ? write.join(', ') : '—'}</dd>
          </div>
        )}
        <div>
          <dt className="text-[11px] uppercase tracking-widest text-text-mute">Your access</dt>
          <dd>{canWrite ? 'Read and write' : 'Read only'}</dd>
        </div>
        {!isExternal && (
          <div>
            <dt className="text-[11px] uppercase tracking-widest text-text-mute">Last maintenance</dt>
            <dd className="break-words">{maintenanceLine(catalog.maintenance)}</dd>
          </div>
        )}
      </dl>

      {(catalog.managedAccess || catalog.managedBy) && (
        <div className="space-y-1 text-xs text-text-mute">
          {catalog.managedAccess && <p>Managed by the platform administrators.</p>}
          {catalog.managedBy && (
            <p>Managed by {catalog.managedBy}; change its grants in Git.</p>
          )}
        </div>
      )}

      <div className="flex flex-wrap items-start justify-between gap-3">
        <div className="min-w-0 flex-1 space-y-1">
          {isExternal ? (
            <p className="text-xs text-text-mute">
              This catalog is external and read-only: writes are refused even for administrators.
            </p>
          ) : (
            !canWrite && owner && (
              <p className="text-xs text-text-mute">To write here, ask {owner} or an administrator to add your group.</p>
            )
          )}
        </div>
        {canEditAccess && (
          <Button
            type="button"
            variant="raised"
            size="sm"
            onClick={() => {
              clearOutcome(catalog.name)
              setSavedWithoutGeneration(false)
              setEditingAccess(true)
            }}
          >
            Edit access
          </Button>
        )}
      </div>

      {accessOutcome?.kind === 'applied' && (
        <p role="status" className="text-xs text-text-mute">Grants saved and applied.</p>
      )}
      {accessOutcome?.kind === 'waiting' && (
        <p role="status" className="text-xs text-text-mute">
          Grants saved, but the access-sync job has not reported back yet; reload to check.
        </p>
      )}
      {accessOutcome?.kind === 'alert' && (
        <ErrorBox error={new ApiError(accessOutcome.message, 502)} />
      )}
      {!accessOutcome && (accessPending || savedWithoutGeneration) && (
        <p role="status" className="text-xs text-text-mute">
          Grants saved. {WAITING_SENTENCE}
        </p>
      )}

      <section className="space-y-2">
        <h2 className="text-sm font-semibold">Schemas ({schemas.length})</h2>
        {namespaces.isLoading ? (
          <p className="text-text-mute text-sm">loading…</p>
        ) : namespaces.isError ? (
          <ErrorBox
            error={namespaces.error}
            onRetry={forbidden(namespaces.error) ? undefined : () => void namespaces.refetch()}
          />
        ) : schemas.length === 0 ? (
          <div className="space-y-3">
            <p className="text-text-mute text-sm">This catalog has no schemas yet.</p>
            {loaded ? (
              <p role="status" className="text-sm">
                Loaded {formatCount(loaded.rows)} rows into <span className="font-mono">{loaded.namespace}.{loaded.table}</span>.
              </p>
            ) : null}
            <div className="flex flex-wrap items-center gap-3">
              {canWrite && !isExternal && !loaded && (
                <Button
                  type="button"
                  disabled={loadSample.isPending}
                  onClick={() => loadSample.mutate()}
                >
                  {loadSample.isPending ? 'Loading the sample…' : 'Load sample data'}
                </Button>
              )}
              {!isExternal && (
                <Link to="/data" className={cn(buttonVariants({ variant: 'raised' }))}>Load data</Link>
              )}
            </div>
            {loadSample.isError && <ErrorBox error={loadSample.error} />}
          </div>
        ) : (
          <ul className="space-y-0.5">
            {schemas.map((parts) => {
              const ns = parts.join('.')
              return (
                <li key={ns}>
                  <button
                    type="button"
                    onClick={() => openSchema(ns)}
                    className="w-full flex items-center gap-2 text-left px-2 py-1.5 rounded-[8px] text-sm hover:bg-bg-soft/40 border border-transparent"
                  >
                    <ObjectIcon kind="schema" />
                    <span className="min-w-0 flex-1 truncate">{ns}</span>
                    <span aria-hidden="true" className="text-text-mute">→</span>
                  </button>
                </li>
              )
            })}
          </ul>
        )}
      </section>

      {editingAccess && (
        <EditCatalogGrantsDialog
          catalog={catalog}
          knownGroups={knownGroups}
          onClose={() => setEditingAccess(false)}
          onSaved={(answer) => {
            setEditingAccess(false)
            clearOutcome(answer.name)
            queryClient.setQueryData<CatalogList>(['catalog', 'catalogs'], (current) =>
              current
                ? {
                    ...current,
                    catalogs: current.catalogs.map((row) =>
                      row.name === answer.name
                        ? {
                            ...row,
                            owner: answer.owner,
                            managedAccess: answer.managedAccess,
                            grants: answer.grants,
                            resourceVersion: answer.resourceVersion ?? row.resourceVersion,
                            generation: answer.generation ?? row.generation,
                          }
                        : row,
                    ),
                  }
                : current,
            )
            void queryClient.invalidateQueries({ queryKey: ['catalog', 'catalogs'] })
            if (typeof answer.generation === 'number') {
              setSavedWithoutGeneration(false)
              markPending(answer.name, answer.generation)
            } else {
              setSavedWithoutGeneration(true)
            }
          }}
        />
      )}
    </div>
  )
}
