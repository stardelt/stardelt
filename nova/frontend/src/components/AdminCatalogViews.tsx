import { useMemo } from 'react'
import { Link } from 'react-router-dom'
import type { AdminCatalog, AdminCatalogCondition } from '../api'
import EnvironmentBadge from './EnvironmentBadge'
import ExternalBadge from './ExternalBadge'
import LayerBadge from './LayerBadge'
import SupervisionBadge from './SupervisionBadge'
import { StatusBadge } from './StatusBadge'
import { Badge } from '@/components/ui/badge'
import {
  WAITING_SENTENCE,
  cellFor,
  conditionOk,
  groupedGrants,
  orderOf,
  phaseReason,
  type Outcome,
  type Pending,
  type View,
} from './adminCatalogs'

/**
 * One segment of the view control. A native radio carries the choice and the keyboard
 * behaviour; the visible span is the segment, and its focus ring is the one a person sees.
 * The input keeps `focus-visible` outline utilities too, so the focused element is the
 * element with the ring rather than only its label.
 */
export function ViewChoice({
  value,
  label,
  checked,
  onChange,
}: {
  value: View
  label: string
  checked: boolean
  onChange: () => void
}) {
  return (
    <label className="relative">
      <input
        type="radio"
        className="peer sr-only focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent"
        name="catalog-view"
        value={value}
        checked={checked}
        onChange={onChange}
      />
      <span className="inline-flex cursor-pointer items-center rounded-[8px] px-3 py-1.5 text-sm text-text-dim peer-checked:bg-accent/15 peer-checked:text-text peer-checked:shadow-sm peer-focus-visible:outline-2 peer-focus-visible:outline-offset-2 peer-focus-visible:outline-accent">
        {label}
      </span>
    </label>
  )
}

/** The catalog per row: owner, phase, the access summary and the last sync's conditions. */
export function ByCatalog({
  rows,
  pending,
  outcomes,
  onEdit,
}: {
  rows: AdminCatalog[]
  pending: Record<string, Pending>
  outcomes: Record<string, Outcome>
  onEdit: (catalog: AdminCatalog) => void
}) {
  return (
    <div className="card relative overflow-x-auto">
      <table className="w-full min-w-[46rem] text-sm">
        <caption className="sr-only">All catalogs</caption>
        <thead className="bg-bg-soft/50">
          <tr>
            <th scope="col" className="th px-5 py-2.5">Catalog</th>
            <th scope="col" className="th px-3 py-2.5">Owner</th>
            <th scope="col" className="th px-3 py-2.5">Phase</th>
            <th scope="col" className="th px-3 py-2.5">Access</th>
            <th scope="col" className="th px-3 py-2.5">Conditions</th>
            <th scope="col" className="th px-3 py-2.5"><span className="sr-only">Actions</span></th>
          </tr>
        </thead>
        <tbody>
          {rows.length === 0 && (
            <tr>
              <td className="px-5 py-4 text-text-mute" colSpan={6}>
                No catalogs. The cluster holds no Catalog resource in Nova&rsquo;s namespace.
              </td>
            </tr>
          )}
          {rows.map((catalog) => {
            const groups = groupedGrants(catalog)
            return (
              <tr key={catalog.name} className="border-t border-border/70">
                <td className="td px-5 py-3">
                  <div className="flex flex-wrap items-center gap-2">
                    <span className="font-mono font-medium break-words">{catalog.name}</span>
                    <LayerBadge layer={catalog.layer} />
                    <EnvironmentBadge environment={catalog.environment} />
                    <SupervisionBadge supervision={catalog.supervision} />
                    <ExternalBadge external={catalog.external} />
                  </div>
                  {catalog.displayName && (
                    <div className="text-xs text-text-mute break-words">{catalog.displayName}</div>
                  )}
                  {(catalog.tags ?? []).length > 0 && (
                    <ul className="mt-1 flex flex-wrap gap-1.5">
                      {(catalog.tags ?? []).map((tag) => (
                        <li key={tag} className="min-w-0 max-w-full">
                          <Badge
                            variant="outline"
                            className="h-auto whitespace-normal break-words text-text-dim"
                          >
                            {tag}
                          </Badge>
                        </li>
                      ))}
                    </ul>
                  )}
                </td>
                <td className="td px-3 py-3 break-words">
                  {catalog.owner ?? <span className="text-text-mute">—</span>}
                </td>
                <td className="td px-3 py-3">
                  <PhaseBadge catalog={catalog} />
                </td>
                <td className="td px-3 py-3">
                  <div className="flex flex-wrap items-center gap-2">
                    <span>{groups.size === 1 ? '1 group' : `${groups.size} groups`}</span>
                    {catalog.managedAccess && (
                      <span className="badge border-border bg-bg-soft text-text-dim">Managed access</span>
                    )}
                  </div>
                  {groups.size > 0 && (
                    <details className="mt-1">
                      <summary className="cursor-pointer text-xs text-accent">Grants</summary>
                      <ul className="mt-1 space-y-0.5">
                        {[...groups].map(([group, verbs]) => (
                          <li key={group} className="text-xs text-text-dim break-words">
                            <span className="font-mono">{group}</span>: {verbs.join(', ')}
                          </li>
                        ))}
                      </ul>
                    </details>
                  )}
                  <ApplyStatus pending={pending[catalog.name]} outcome={outcomes[catalog.name]} />
                </td>
                <td className="td px-3 py-3">
                  <Conditions conditions={catalog.conditions} />
                </td>
                <td className="td px-3 py-3">
                  <div className="flex flex-col items-start gap-1.5">
                    <Link
                      to={`/catalog?catalog=${encodeURIComponent(catalog.name)}`}
                      className="text-xs text-accent hover:underline whitespace-nowrap"
                      aria-label={`Browse catalog ${catalog.name}`}
                    >
                      Browse catalog →
                    </Link>
                    <button
                      type="button"
                      className="text-xs text-accent hover:underline whitespace-nowrap disabled:text-text-mute disabled:no-underline"
                      onClick={() => onEdit(catalog)}
                      disabled={!catalog.resourceVersion || Boolean(catalog.managedBy)}
                      title={
                        catalog.managedBy
                          ? `Managed by ${catalog.managedBy}. Change the grants in Git.`
                          : undefined
                      }
                      aria-label={`Edit permissions for ${catalog.name}`}
                    >
                      Edit
                    </button>
                    {catalog.managedBy && (
                      <span className="text-[11px] text-text-mute">{catalog.managedBy}</span>
                    )}
                  </div>
                </td>
              </tr>
            )
          })}
        </tbody>
      </table>
    </div>
  )
}

/**
 * What happened to this row's last save: the wait, the sync's verdict, or the honest
 * "not yet". An error is `role="alert"` because it is the answer to the person's click.
 */
export function ApplyStatus({ pending, outcome }: { pending?: Pending; outcome?: Outcome }) {
  if (pending) {
    return (
      <p className="mt-2 text-xs" role="status">
        <StatusBadge tone="running" label="Applying…" />
      </p>
    )
  }
  if (!outcome) return null
  if (outcome.kind === 'applied') {
    return (
      <p className="mt-2 text-xs" role="status">
        <StatusBadge tone="ok" label="Applied" />
      </p>
    )
  }
  if (outcome.kind === 'waiting') {
    return (
      <p className="mt-2 text-xs" role="status">
        <StatusBadge tone="neutral" label={WAITING_SENTENCE} />
      </p>
    )
  }
  return (
    <p className="mt-2 text-xs" role="alert">
      <StatusBadge tone="bad" label={outcome.message} />
    </p>
  )
}

export function PhaseBadge({ catalog }: { catalog: AdminCatalog }) {
  return (
    <StatusBadge
      tone={catalog.phase === 'Ready' ? 'ok' : 'warn'}
      label={catalog.phase}
      reason={phaseReason(catalog)}
    />
  )
}

/**
 * The three condition badges. The reason is the text (a person recognises
 * `UnknownGroup` faster than `False`); the sentence the job wrote is in `title`.
 */
export function Conditions({ conditions }: { conditions: AdminCatalogCondition[] }) {
  const ordered = [...conditions].sort(
    (a, b) => orderOf(a.type) - orderOf(b.type),
  )
  if (ordered.length === 0) return <span className="text-text-mute">—</span>
  return (
    <div className="flex flex-wrap gap-1">
      {ordered.map((condition) => (
        <StatusBadge
          key={`${condition.type}-${condition.status}-${condition.reason ?? ''}`}
          tone={conditionOk(condition) ? 'ok' : 'warn'}
          label={`${condition.type}: ${condition.reason ?? condition.status}`}
          reason={condition.message ?? undefined}
        />
      ))}
    </div>
  )
}

/**
 * The same rows transposed: groups down, catalogs across. An owner is prefixed `owner`
 * because owning is a permission the resource declares outside `spec.grants`; the cell
 * still lists the verbs the group holds explicitly. Empty cells are an em dash, not a
 * blank that could be mistaken for a rendering problem.
 */
export function Matrix({
  rows,
  filter,
  onFilter,
}: {
  rows: AdminCatalog[]
  filter: string
  onFilter: (value: string) => void
}) {
  const needle = filter.trim().toLowerCase()
  const groups = useMemo(() => {
    const all = new Set<string>()
    for (const catalog of rows) {
      if (catalog.owner) all.add(catalog.owner)
      for (const grant of catalog.grants) all.add(grant.group)
    }
    return [...all].sort((a, b) => a.localeCompare(b))
  }, [rows])

  const matchingGroups = needle ? groups.filter((group) => group.toLowerCase().includes(needle)) : groups
  const matchingCatalogs = needle
    ? rows.filter(
        (catalog) =>
          catalog.name.toLowerCase().includes(needle) ||
          (catalog.displayName ?? '').toLowerCase().includes(needle),
      )
    : rows

  const shownGroups = needle && matchingGroups.length > 0 ? matchingGroups : groups
  const shownCatalogs = needle && matchingCatalogs.length > 0 ? matchingCatalogs : rows
  // A needle that names neither a group nor a catalog matches nothing; the table would
  // otherwise show every row unchanged, which reads as if the filter were ignored.
  const nothingMatches = needle !== '' && matchingGroups.length === 0 && matchingCatalogs.length === 0

  return (
    <div className="space-y-3">
      <div>
        <label htmlFor="catalog-matrix-filter" className="label block mb-1.5">
          Filter groups or catalogs
        </label>
        <input
          id="catalog-matrix-filter"
          className="input w-full sm:w-72"
          value={filter}
          onChange={(event) => onFilter(event.target.value)}
          placeholder="finops, finance, …"
        />
      </div>

      <div className="card relative overflow-x-auto">
        {rows.length === 0 || nothingMatches || shownCatalogs.length === 0 || shownGroups.length === 0 ? (
          <p className="p-5 text-sm text-text-mute">
            {rows.length === 0
              ? 'No catalogs to arrange.'
              : 'No group or catalog matches that filter.'}
          </p>
        ) : (
          <table className="w-full min-w-[36rem] text-sm">
            <caption className="sr-only">Who holds what</caption>
            <thead className="bg-bg-soft/50">
              <tr>
                <th scope="col" className="th px-5 py-2.5">Group</th>
                {shownCatalogs.map((catalog) => (
                  <th key={catalog.name} scope="col" className="th px-3 py-2.5">
                    <span className="block break-words">{catalog.name}</span>
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {shownGroups.map((group) => (
                <tr key={group} className="border-t border-border/70">
                  <th scope="row" className="px-5 py-2 text-left text-xs font-normal font-mono text-text-dim break-words">
                    {group}
                  </th>
                  {shownCatalogs.map((catalog) => {
                    const parts = cellFor(catalog, group)
                    return (
                      <td key={catalog.name} className="td px-3 py-2 text-text-dim break-words">
                        {parts.length > 0 ? parts.join(', ') : <span className="text-text-mute">—</span>}
                      </td>
                    )
                  })}
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </div>
  )
}
