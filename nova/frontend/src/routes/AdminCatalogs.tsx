import { useEffect, useId, useMemo, useRef, useState, type FormEvent, type KeyboardEvent } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { Link } from 'react-router-dom'
import {
  api,
  errorMessage,
  type AdminCatalog,
  type AdminCatalogCondition,
  type AdminCatalogGrant,
} from '../api'
import ErrorBox from '../components/ErrorBox'
import EnvironmentBadge from '../components/EnvironmentBadge'
import LayerBadge from '../components/LayerBadge'
import { StatusBadge } from '../components/StatusBadge'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { Label } from '@/components/ui/label'
import { Alert } from '@/components/ui/alert'
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog'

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

/** The two arrangements of the same rows. */
type View = 'by-catalog' | 'matrix'

/** The five verbs, in the order the dialog and the API list them. */
const VERBS = ['browse', 'select', 'write', 'create', 'manage'] as const
type Verb = (typeof VERBS)[number]

/** The list shape the API accepts: one `(group, verb)` pair per grant. */
type Grant = { group: string; verb: Verb }

/** The CRD's group rule (1–64; a leading letter or digit, then letters, digits, `. _ -`). */
const GROUP_RE = /^[A-Za-z0-9][A-Za-z0-9._-]*$/
const GROUP_SENTENCE =
  'a group name is letters, digits, dots, dashes and underscores (up to 64)'

/** `POST /api/admin/teams`'s team rule: 2 to 21 lower-case letters and digits (#596). */
const TEAM_RE = /^[a-z][a-z0-9]{1,20}$/
const TEAM_SENTENCE =
  'a team name is 2 to 21 lower-case letters and digits, starting with a letter'
const DESCRIPTION_SENTENCE = 'the description is at most 500 characters'
const MAX_DESCRIPTION = 500

const OWNER_SENTENCE = 'the owner is one group name'
const TOO_MANY_GRANTS = 'at most 50 grants'
const MAX_GRANTS = 50
const MAX_TAGS = 20
const TAG_RULE =
  'Tags are key or key=value: each part lower-case letters, digits, dash and underscore, up to 32 characters'
/** The API's tag rule, `^[a-z0-9][a-z0-9_-]{0,31}(=[a-z0-9][a-z0-9_-]{0,31})?$`. */
const TAG_RE = /^[a-z0-9][a-z0-9_-]{0,31}(=[a-z0-9][a-z0-9_-]{0,31})?$/
const UNKNOWN_GROUP_SENTENCE =
  'One of the groups does not exist in the realm; nothing is granted for it.'
const WAITING_SENTENCE = 'Waiting for the sync; it runs every 2 minutes.'
const POLL_MS = 5_000
const POLL_LIMIT_MS = 3 * 60_000

/** What the page remembers about a catalog whose change is waiting for the sync. */
type Pending = { generation: number; startedAt: number }
type Outcome =
  | { kind: 'applied' }
  | { kind: 'waiting' }
  | { kind: 'alert'; message: string }

/** The conditions the access-sync job writes, in the order the page shows them. */
const CONDITION_ORDER = ['CatalogReady', 'GrantsReady', 'Drift']

/**
 * Reasons that mean the sync could not do its job. `Ready` and `Clean` are the good
 * answers; anything else the API sends makes the badge amber rather than guessing.
 */
const BAD_REASONS = new Set([
  'UnknownGroup',
  'RoleConflict',
  'RoleCreateFailed',
  'AssigneesFailed',
  'GrantsFailed',
  'ForeignGrants',
])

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

/** `a`, `a and b`, `a, b and c` — the notice names the three catalogs the API made. */
function andList(names: string[]): string {
  if (names.length <= 1) return names.join('')
  return `${names.slice(0, -1).join(', ')} and ${names[names.length - 1]}`
}

/** A new object without the named keys; used by every pending/outcome transition. */
function omit<T>(record: Record<string, T>, keys: string[]): Record<string, T> {
  const next = { ...record }
  for (const key of keys) delete next[key]
  return next
}

/**
 * One segment of the view control. A native radio carries the choice and the keyboard
 * behaviour; the visible span is the segment, and its focus ring is the one a person sees.
 * The input keeps `focus-visible` outline utilities too, so the focused element is the
 * element with the ring rather than only its label.
 */
function ViewChoice({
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
function ByCatalog({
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
function ApplyStatus({ pending, outcome }: { pending?: Pending; outcome?: Outcome }) {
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


/**
 * One editable grant row: a group and the verbs checked for it. A `Set` would be
 * shorter, but an array keeps the order the dialog and the request use.
 */
type GrantRow = { key: number; group: string; verbs: Verb[] }

/** The r`spec.grants` array as one row per group, verbs in the dialog's order. */
function grantRows(grants: AdminCatalogGrant[]): GrantRow[] {
  const groups = new Map<string, Verb[]>()
  for (const grant of grants) {
    if (!(VERBS as readonly string[]).includes(grant.verb)) continue
    const verb = grant.verb as Verb
    const verbs = groups.get(grant.group) ?? []
    if (!verbs.includes(verb)) verbs.push(verb)
    groups.set(grant.group, verbs)
  }
  return [...groups].map(([group, verbs], index) => ({
    key: index,
    group,
    verbs: VERBS.filter((verb) => verbs.includes(verb)),
  }))
}

/** One `(group, verb)` pair per checked box, in row order then verb order. */
function grantsOf(rows: GrantRow[]): Grant[] {
  return rows.flatMap((row) => row.verbs.map((verb) => ({ group: row.group, verb })))
}

function validGroup(group: string): boolean {
  return group.length > 0 && group.length <= 64 && GROUP_RE.test(group)
}

/**
 * The Edit dialog (stardelt-nova#253). The generated dialog traps focus, makes the page
 * behind inert, closes on Escape, ignores a press on the backdrop and returns focus to the
 * button that opened it. The body is exactly the PUT body: the owner, managed access, tags,
 * and one row per group with five checkboxes. The validation sentences are the API's own, so the
 * request cannot be refused for something the form did not say first.
 *
 * Two changes are destructive enough to need a second click (`Confirm`): removing every
 * grant, and taking `stardelt-users` (everybody signed in) off a catalog. The resource is still the source of
 * truth — the dialog only writes `spec`; the sync job applies it.
 */
function EditCatalogDialog({
  catalog,
  knownGroups,
  onClose,
  onSaved,
}: {
  catalog: AdminCatalog
  knownGroups: string[]
  onClose: () => void
  onSaved: (row: AdminCatalog) => void
}) {
  const titleId = useId()
  const listId = useId()
  const ownerId = useId()
  const addId = useId()
  const tagsId = useId()
  const ownerInput = useRef<HTMLInputElement>(null)
  const nextKey = useRef(catalog.grants.length)

  const [owner, setOwner] = useState(catalog.owner ?? '')
  const [managedAccess, setManagedAccess] = useState(catalog.managedAccess)
  const [rows, setRows] = useState<GrantRow[]>(() => grantRows(catalog.grants))
  const [tags, setTags] = useState<string[]>(() => catalog.tags ?? [])
  const [tagDraft, setTagDraft] = useState('')
  const [tagError, setTagError] = useState<string | null>(null)
  const [newGroup, setNewGroup] = useState('')
  const [confirming, setConfirming] = useState(false)
  const [saving, setSaving] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const ownerValue = owner.trim()
  const grants = grantsOf(rows)
  const problems: string[] = []
  if (!ownerValue) problems.push(OWNER_SENTENCE)
  else if (!validGroup(ownerValue)) problems.push(GROUP_SENTENCE)
  if (grants.length > MAX_GRANTS) problems.push(TOO_MANY_GRANTS)
  if (rows.some((row) => !validGroup(row.group))) problems.push(GROUP_SENTENCE)
  const uniqueProblems = [...new Set(problems)]

  function addTag() {
    const tag = tagDraft.trim()
    if (!tag) return
    if (!TAG_RE.test(tag)) {
      setTagError(TAG_RULE)
      return
    }
    if (tags.includes(tag)) {
      setTagDraft('')
      setTagError(null)
      return
    }
    if (tags.length >= MAX_TAGS) {
      setTagError(`At most ${MAX_TAGS} tags`)
      return
    }
    setTags((current) => [...current, tag].sort())
    setTagDraft('')
    setTagError(null)
  }

  function onTagKeyDown(event: KeyboardEvent<HTMLInputElement>) {
    if (event.key === 'Enter' || event.key === ',') {
      event.preventDefault()
      addTag()
    }
  }

  const removesAll = catalog.grants.length > 0 && grants.length === 0
  const removesUsers =
    catalog.grants.some((grant) => grant.group === 'stardelt-users') &&
    !grants.some((grant) => grant.group === 'stardelt-users')
  const confirmSentences = [
    ...(removesAll ? ['This hides the catalog from people who are not administrators.'] : []),
    ...(removesUsers
      ? ['This removes access for everybody who is not in another granted group.']
      : []),
  ]

  function toggle(key: number, verb: Verb, checked: boolean) {
    setConfirming(false)
    setRows((current) =>
      current.map((row) => {
        if (row.key !== key) return row
        const verbs = checked
          ? VERBS.filter((candidate) => candidate === verb || row.verbs.includes(candidate))
          : row.verbs.filter((candidate) => candidate !== verb)
        return { ...row, verbs }
      }),
    )
  }

  function removeGroup(key: number) {
    setConfirming(false)
    setRows((current) => current.filter((row) => row.key !== key))
  }

  function addGroup() {
    const group = newGroup.trim()
    if (!group) return
    setNewGroup('')
    setConfirming(false)
    setRows((current) => {
      if (current.some((row) => row.group === group)) return current
      const row = { key: nextKey.current, group, verbs: [] as Verb[] }
      nextKey.current += 1
      return [...current, row]
    })
  }

  async function save(finalTags: string[]) {
    setSaving(true)
    setError(null)
    try {
      const row = await api.putCatalogAccess(catalog.name, {
        resourceVersion: catalog.resourceVersion ?? '',
        owner: ownerValue,
        managedAccess,
        grants,
        tags: finalTags,
      })
      onSaved(row)
    } catch (e) {
      setSaving(false)
      setConfirming(false)
      setError(errorMessage(e))
    }
  }

  function submit(event: FormEvent) {
    event.preventDefault()
    if (saving) return
    if (uniqueProblems.length > 0) return
    const draftTag = tagDraft.trim()
    let finalTags = tags
    if (draftTag !== '') {
      if (!TAG_RE.test(draftTag)) {
        setTagError(TAG_RULE)
        return
      }
      if (!finalTags.includes(draftTag)) {
        if (finalTags.length >= MAX_TAGS) {
          setTagError(`At most ${MAX_TAGS} tags`)
          return
        }
        finalTags = [...finalTags, draftTag].sort()
        setTags(finalTags)
      }
      setTagDraft('')
      setTagError(null)
    }
    if (confirmSentences.length > 0 && !confirming) {
      setConfirming(true)
      return
    }
    void save(finalTags)
  }

  return (
    <Dialog open onOpenChange={(open) => { if (!open) onClose() }} disablePointerDismissal>
      <DialogContent
        aria-labelledby={titleId}
        showCloseButton={false}
        initialFocus={ownerInput}
        overlayClassName="bg-black/60 backdrop-blur-none!"
        className="sm:max-w-[min(44rem,calc(100vw-2rem))] gap-0 p-0"
      >
        <div className="flex max-h-[85vh] flex-col">
          <DialogHeader className="px-5 pt-5">
            <DialogTitle id={titleId} className="text-lg font-semibold break-words">
              Edit {catalog.name}
            </DialogTitle>
            <p className="text-xs text-text-mute">
              The Catalog resource is the source of truth. The access-sync job applies this
              within about two minutes.
            </p>
          </DialogHeader>

          <form onSubmit={submit} className="flex min-h-0 flex-1 flex-col">
            <div className="min-h-0 flex-1 space-y-4 overflow-y-auto px-5 py-4">
              <div>
                <label htmlFor={ownerId} className="label block mb-1.5">Owner</label>
                <input
                  id={ownerId}
                  ref={ownerInput}
                  className="input w-full"
                  value={owner}
                  list={listId}
                  autoComplete="off"
                  spellCheck={false}
                  onChange={(event) => setOwner(event.target.value)}
                />
                <p className="mt-1 text-xs text-text-mute">
                  One group. Ownership means manage, not select.
                </p>
              </div>

              <div>
                <label className="flex items-start gap-2 text-sm">
                  <input
                    type="checkbox"
                    className="mt-0.5 accent-accent"
                    checked={managedAccess}
                    onChange={(event) => setManagedAccess(event.target.checked)}
                  />
                  <span>Managed access</span>
                </label>
                <p className="mt-1 text-xs text-text-mute">
                  The owner cannot grant on this catalog; only administrators can.
                </p>
              </div>

              <div>
                <Label htmlFor={tagsId} className="mb-1.5">Tags</Label>
                <div className="flex flex-wrap items-center gap-1.5 rounded-md border border-input bg-transparent px-2.5 py-1">
                  {tags.map((tag) => (
                    <Badge key={tag} variant="outline" className="h-auto whitespace-normal break-words text-text-dim">
                      <span className="break-words">{tag}</span>
                      <button
                        type="button"
                        aria-label={`Remove tag ${tag}`}
                        className="text-text-mute hover:text-text"
                        onClick={() => setTags((current) => current.filter((value) => value !== tag))}
                      >
                        ×
                      </button>
                    </Badge>
                  ))}
                  <input
                    id={tagsId}
                    aria-label="Tags"
                    className="min-w-[8rem] flex-1 border-0 bg-transparent px-1 py-0.5 text-sm text-text outline-hidden placeholder:text-text-mute"
                    value={tagDraft}
                    onChange={(event) => {
                      setTagDraft(event.target.value)
                      if (tagError) setTagError(null)
                    }}
                    onKeyDown={onTagKeyDown}
                    onBlur={addTag}
                    placeholder={tags.length === 0 ? 'Add a tag or key=value…' : undefined}
                  />
                </div>
                {tagError && (
                  <Alert variant="destructive" className="mt-1 px-3 py-2 text-xs break-words">
                    {tagError}
                  </Alert>
                )}
                <p className="mt-1 text-xs text-text-mute">Press Enter or comma to add a tag. {MAX_TAGS} at most. {TAG_RULE}.</p>
              </div>

              <fieldset className="space-y-2">
                <legend className="label">Grants</legend>
                {rows.length === 0 && (
                  <p className="text-sm text-text-mute">
                    No grants. Only administrators can use this catalog.
                  </p>
                )}
                {rows.map((row) => (
                  <div key={row.key} className="rounded-[10px] border border-border/70 p-3">
                    <div className="flex flex-wrap items-start justify-between gap-2">
                      <span className="font-mono text-sm break-words">{row.group}</span>
                      <Button
                        type="button"
                        variant="raised"
                        className="px-2 py-1 text-xs"
                        aria-label={`Remove ${row.group}`}
                        onClick={() => removeGroup(row.key)}
                      >
                        Remove
                      </Button>
                    </div>
                    <div className="mt-2 flex flex-wrap gap-x-4 gap-y-1">
                      {VERBS.map((verb) => (
                        <label key={verb} className="inline-flex items-center gap-1.5 text-xs">
                          <input
                            type="checkbox"
                            className="accent-accent"
                            checked={row.verbs.includes(verb)}
                            aria-label={`${verb} for ${row.group}`}
                            onChange={(event) => toggle(row.key, verb, event.target.checked)}
                          />
                          <span>{verb}</span>
                          {verb === 'manage' && (
                            <span className="text-text-mute">(grant and revoke on this catalog)</span>
                          )}
                        </label>
                      ))}
                    </div>
                  </div>
                ))}

                <div>
                  <label htmlFor={addId} className="label block mb-1.5">Add group</label>
                  <div className="flex flex-wrap gap-2">
                    <input
                      id={addId}
                      className="input min-w-40 flex-1"
                      value={newGroup}
                      list={listId}
                      autoComplete="off"
                      spellCheck={false}
                      placeholder="Group name"
                      onChange={(event) => setNewGroup(event.target.value)}
                      onKeyDown={(event) => {
                        if (event.key === 'Enter') {
                          event.preventDefault()
                          addGroup()
                        }
                      }}
                    />
                    <Button type="button" variant="raised" onClick={addGroup}>Add group</Button>
                  </div>
                </div>

                <datalist id={listId}>
                  {knownGroups.map((group) => <option key={group} value={group} />)}
                </datalist>
              </fieldset>

              {uniqueProblems.length > 0 && (
                <div className="space-y-1">
                  {uniqueProblems.map((problem) => (
                    <p key={problem} className="text-xs text-warn">{problem}</p>
                  ))}
                </div>
              )}

              {confirmSentences.length > 0 && confirming && (
                <div className="space-y-1 rounded-[10px] border border-warn/40 bg-warn/10 p-3">
                  {confirmSentences.map((sentence) => (
                    <p key={sentence} className="text-sm text-warn">{sentence}</p>
                  ))}
                </div>
              )}

              {error && <p className="text-sm text-bad" role="alert">{error}</p>}
            </div>

            <DialogFooter className="flex-wrap items-center border-t border-border px-5 py-3">
              <Button type="button" variant="raised" onClick={onClose}>Cancel</Button>
              <Button
                type="submit"
                disabled={saving || uniqueProblems.length > 0}
              >
                {saving ? 'Saving…' : confirming ? 'Confirm' : 'Save'}
              </Button>
            </DialogFooter>
          </form>
        </div>
      </DialogContent>
    </Dialog>
  )
}

/**
 * The New team space dialog (stardelt-nova#597): the one-step create behind
 * `POST /api/admin/teams` (#596). The generated dialog supplies the focus trap, Escape and
 * the backdrop, and focus returns to the opener; the preview is
 * derived from the two names, so what it says is exactly what the request makes —
 * `<team>`, `<team>lab` and `<team>ref`, the principal `pipeline-<group>`, and one owner
 * and read/write line. The name rules are the API's, so a name the API would refuse is
 * already refused here.
 */
function NewTeamDialog({
  knownGroups,
  onClose,
  onCreated,
}: {
  knownGroups: string[]
  onClose: () => void
  onCreated: (names: string[]) => void
}) {
  const titleId = useId()
  const listId = useId()
  const teamId = useId()
  const groupId = useId()
  const descriptionId = useId()
  const teamInput = useRef<HTMLInputElement>(null)

  const [team, setTeam] = useState('')
  const [group, setGroup] = useState('')
  const [description, setDescription] = useState('')
  const [creating, setCreating] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const teamValue = team.trim()
  const groupValue = group.trim()
  const descriptionValue = description.trim()
  const teamProblem = teamValue && !TEAM_RE.test(teamValue) ? TEAM_SENTENCE : null
  const groupProblem = groupValue && !validGroup(groupValue) ? GROUP_SENTENCE : null
  const descriptionProblem =
    descriptionValue.length > MAX_DESCRIPTION ? DESCRIPTION_SENTENCE : null
  const canCreate =
    teamValue !== '' &&
    groupValue !== '' &&
    !teamProblem &&
    !groupProblem &&
    !descriptionProblem

  const catalogs: { name: string; layer: string }[] = [
    { name: teamValue || '<team>', layer: 'production' },
    { name: teamValue ? `${teamValue}lab` : '<team>lab', layer: 'sandbox' },
    { name: teamValue ? `${teamValue}ref` : '<team>ref', layer: 'reference data' },
  ]
  const principal = `pipeline-${groupValue || '<group>'}`

  async function create() {
    setCreating(true)
    setError(null)
    try {
      const answer = await api.createTeam({
        team: teamValue,
        group: groupValue,
        ...(descriptionValue ? { description: descriptionValue } : {}),
      })
      onCreated(answer.catalogs)
    } catch (e) {
      setCreating(false)
      setError(errorMessage(e))
    }
  }

  function submit(event: FormEvent) {
    event.preventDefault()
    if (creating || !canCreate) return
    void create()
  }

  return (
    <Dialog open onOpenChange={(open) => { if (!open) onClose() }} disablePointerDismissal>
      <DialogContent
        aria-labelledby={titleId}
        showCloseButton={false}
        initialFocus={teamInput}
        overlayClassName="bg-black/60 backdrop-blur-none!"
        className="sm:max-w-[min(44rem,calc(100vw-2rem))] gap-0 p-0"
      >
        <div className="flex max-h-[85vh] flex-col">
          <DialogHeader className="px-5 pt-5">
            <DialogTitle id={titleId} className="text-lg font-semibold break-words">New team space</DialogTitle>
            <p className="text-xs text-text-mute">
              One call creates the team&rsquo;s three catalogs and its pipeline principal.
              The group must already exist in the company&rsquo;s sign-in provider.
            </p>
          </DialogHeader>

          <form onSubmit={submit} className="flex min-h-0 flex-1 flex-col">
            <div className="min-h-0 flex-1 space-y-4 overflow-y-auto px-5 py-4">
              <div>
                <label htmlFor={teamId} className="label block mb-1.5">Team name</label>
                <input
                  id={teamId}
                  ref={teamInput}
                  className="input w-full"
                  value={team}
                  autoComplete="off"
                  spellCheck={false}
                  aria-invalid={teamProblem ? true : undefined}
                  aria-describedby={teamProblem ? `${teamId}-hint` : undefined}
                  onChange={(event) => setTeam(event.target.value)}
                />
                <p id={`${teamId}-hint`} className={teamProblem ? 'mt-1 text-xs text-bad' : 'mt-1 text-xs text-text-mute'}>
                  {teamProblem ?? 'lower-case letters and digits, e.g. energy'}
                </p>
              </div>

              <div>
                <label htmlFor={groupId} className="label block mb-1.5">Group</label>
                <input
                  id={groupId}
                  className="input w-full"
                  value={group}
                  list={listId}
                  autoComplete="off"
                  spellCheck={false}
                  aria-invalid={groupProblem ? true : undefined}
                  aria-describedby={groupProblem ? `${groupId}-hint` : undefined}
                  onChange={(event) => setGroup(event.target.value)}
                />
                <p id={`${groupId}-hint`} className={groupProblem ? 'mt-1 text-xs text-bad' : 'mt-1 text-xs text-text-mute'}>
                  {groupProblem ?? 'from your sign-in provider; stardelt does not create groups'}
                </p>
                <datalist id={listId}>
                  {knownGroups.map((known) => <option key={known} value={known} />)}
                </datalist>
              </div>

              <div>
                <label htmlFor={descriptionId} className="label block mb-1.5">
                  Description <span className="text-text-mute">(optional)</span>
                </label>
                <textarea
                  id={descriptionId}
                  className="input w-full min-h-20"
                  value={description}
                  onChange={(event) => setDescription(event.target.value)}
                />
                {descriptionProblem && (
                  <p className="mt-1 text-xs text-bad">{descriptionProblem}</p>
                )}
              </div>

              <div
                className="rounded-[10px] border border-border/70 bg-bg-soft/40 p-3"
                aria-label="What this creates"
              >
                <p className="text-xs font-medium text-text-dim">Creates</p>
                <ul className="mt-1.5 space-y-1 font-mono text-xs">
                  {catalogs.map((row) => (
                    <li key={row.layer} className="flex flex-wrap items-baseline gap-x-3">
                      <span aria-hidden="true">▣</span>
                      <span className="min-w-28 break-all">{row.name}</span>
                      <span className="font-sans text-text-mute">{row.layer}</span>
                    </li>
                  ))}
                  <li className="flex flex-wrap items-baseline gap-x-3">
                    <span aria-hidden="true">⚙</span>
                    <span className="break-all">{principal}</span>
                    <span className="font-sans text-text-mute">(kept if it already exists)</span>
                  </li>
                </ul>
                <p className="mt-2 font-mono text-xs text-text-dim break-words">
                  Owner and read/write: {groupValue || '<group>'}, stardelt-admins
                </p>
              </div>

              {error && <p className="text-sm text-bad" role="alert">{error}</p>}
            </div>

            <DialogFooter className="flex-wrap items-center border-t border-border px-5 py-3">
              <Button type="button" variant="raised" onClick={onClose}>Cancel</Button>
              <Button type="submit" disabled={creating || !canCreate}>
                {creating ? 'Creating…' : 'Create'}
              </Button>
            </DialogFooter>
          </form>
        </div>
      </DialogContent>
    </Dialog>
  )
}

function groupedGrants(catalog: AdminCatalog): Map<string, string[]> {  const groups = new Map<string, string[]>()
  for (const grant of catalog.grants) {
    const verbs = groups.get(grant.group) ?? []
    if (!verbs.includes(grant.verb)) verbs.push(grant.verb)
    groups.set(grant.group, verbs)
  }
  return groups
}

function PhaseBadge({ catalog }: { catalog: AdminCatalog }) {
  return (
    <StatusBadge
      tone={catalog.phase === 'Ready' ? 'ok' : 'warn'}
      label={catalog.phase}
      reason={phaseReason(catalog)}
    />
  )
}

/** The access-sync job's own words for the phase, when it wrote a condition that explains it. */
function phaseReason(catalog: AdminCatalog): string {
  const ready = catalog.conditions.find((condition) => condition.type === 'CatalogReady')
  if (ready) {
    const parts = [ready.reason, ready.message].filter((part): part is string => !!part)
    if (parts.length > 0) return parts.join(': ')
  }
  if (catalog.phase === 'Unknown') {
    return 'The access-sync job has not observed this catalog yet.'
  }
  return catalog.phase
}

/**
 * The three condition badges. The reason is the text (a person recognises
 * `UnknownGroup` faster than `False`); the sentence the job wrote is in `title`.
 */
function Conditions({ conditions }: { conditions: AdminCatalogCondition[] }) {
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

function orderOf(type: string): number {
  const index = CONDITION_ORDER.indexOf(type)
  return index === -1 ? CONDITION_ORDER.length : index
}

/** `Clean` is Drift's good answer even though its status is `False`; a bad reason is never good. */
function conditionOk(condition: AdminCatalogCondition): boolean {
  if (condition.reason && BAD_REASONS.has(condition.reason)) return false
  return condition.status === 'True' || condition.reason === 'Clean'
}

/**
 * The same rows transposed: groups down, catalogs across. An owner is prefixed `owner`
 * because owning is a permission the resource declares outside `spec.grants`; the cell
 * still lists the verbs the group holds explicitly. Empty cells are an em dash, not a
 * blank that could be mistaken for a rendering problem.
 */
function Matrix({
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

/** What one group holds on one catalog, owner first, verbs in the order the resource declares them. */
function cellFor(catalog: AdminCatalog, group: string): string[] {
  const parts: string[] = []
  if (catalog.owner === group) parts.push('owner')
  for (const grant of catalog.grants) {
    if (grant.group === group && !parts.includes(grant.verb)) parts.push(grant.verb)
  }
  return parts
}
