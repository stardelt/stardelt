import type { AdminCatalog, AdminCatalogCondition, AdminCatalogGrant } from '../api'

/** The two arrangements of the same rows. */
export type View = 'by-catalog' | 'matrix'

/** The five verbs, in the order the dialog and the API list them. */
export const VERBS = ['browse', 'select', 'write', 'create', 'manage'] as const
export type Verb = (typeof VERBS)[number]

/** The list shape the API accepts: one `(group, verb)` pair per grant. */
export type Grant = { group: string; verb: Verb }

/** The CRD's group rule (1–64; a leading letter or digit, then letters, digits, `. _ -`). */
export const GROUP_RE = /^[A-Za-z0-9][A-Za-z0-9._-]*$/
export const GROUP_SENTENCE =
  'a group name is letters, digits, dots, dashes and underscores (up to 64)'

/** `POST /api/admin/teams`'s team rule: 2 to 21 lower-case letters and digits (#596). */
export const TEAM_RE = /^[a-z][a-z0-9]{1,20}$/
export const TEAM_SENTENCE =
  'a team name is 2 to 21 lower-case letters and digits, starting with a letter'
export const DESCRIPTION_SENTENCE = 'the description is at most 500 characters'
export const MAX_DESCRIPTION = 500

export const OWNER_SENTENCE = 'the owner is one group name'
export const TOO_MANY_GRANTS = 'at most 50 grants'
export const MAX_GRANTS = 50
export const MAX_TAGS = 20
export const TAG_RULE =
  'Tags are key or key=value: each part lower-case letters, digits, dash and underscore, up to 32 characters'
/** The API's tag rule, `^[a-z0-9][a-z0-9_-]{0,31}(=[a-z0-9][a-z0-9_-]{0,31})?$`. */
export const TAG_RE = /^[a-z0-9][a-z0-9_-]{0,31}(=[a-z0-9][a-z0-9_-]{0,31})?$/
export const UNKNOWN_GROUP_SENTENCE =
  'One of the groups does not exist in the realm; nothing is granted for it.'
export const WAITING_SENTENCE = 'Waiting for the sync; it runs every 2 minutes.'
export const POLL_MS = 5_000
export const POLL_LIMIT_MS = 3 * 60_000

/** What the page remembers about a catalog whose change is waiting for the sync. */
export type Pending = { generation: number; startedAt: number }
export type Outcome =
  | { kind: 'applied' }
  | { kind: 'waiting' }
  | { kind: 'alert'; message: string }

/** The conditions the access-sync job writes, in the order the page shows them. */
export const CONDITION_ORDER = ['CatalogReady', 'GrantsReady', 'Drift']

/**
 * Reasons that mean the sync could not do its job. `Ready` and `Clean` are the good
 * answers; anything else the API sends makes the badge amber rather than guessing.
 */
export const BAD_REASONS = new Set([
  'UnknownGroup',
  'RoleConflict',
  'RoleCreateFailed',
  'AssigneesFailed',
  'GrantsFailed',
  'ForeignGrants',
])

/** `a`, `a and b`, `a, b and c` — the notice names the three catalogs the API made. */
export function andList(names: string[]): string {
  if (names.length <= 1) return names.join('')
  return `${names.slice(0, -1).join(', ')} and ${names[names.length - 1]}`
}

/** A new object without the named keys; used by every pending/outcome transition. */
export function omit<T>(record: Record<string, T>, keys: string[]): Record<string, T> {
  const next = { ...record }
  for (const key of keys) delete next[key]
  return next
}

/**
 * One editable grant row: a group and the verbs checked for it. A `Set` would be
 * shorter, but an array keeps the order the dialog and the request use.
 */
export type GrantRow = { key: number; group: string; verbs: Verb[] }

/** The r`spec.grants` array as one row per group, verbs in the dialog's order. */
export function grantRows(grants: AdminCatalogGrant[]): GrantRow[] {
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
export function grantsOf(rows: GrantRow[]): Grant[] {
  return rows.flatMap((row) => row.verbs.map((verb) => ({ group: row.group, verb })))
}

export function validGroup(group: string): boolean {
  return group.length > 0 && group.length <= 64 && GROUP_RE.test(group)
}

/**
 * Whether a person's group is the group a grant names: the same string, or the last
 * segment of a directory path (`/org/demo` holds `demo`). Matches the API's
 * `catalog::group_matches`.
 */
export function groupMatches(personGroup: string, grantGroup: string): boolean {
  return personGroup === grantGroup || personGroup.endsWith(`/${grantGroup}`)
}

export function groupedGrants(catalog: AdminCatalog): Map<string, string[]> {  const groups = new Map<string, string[]>()
  for (const grant of catalog.grants) {
    const verbs = groups.get(grant.group) ?? []
    if (!verbs.includes(grant.verb)) verbs.push(grant.verb)
    groups.set(grant.group, verbs)
  }
  return groups
}

/** The access-sync job's own words for the phase, when it wrote a condition that explains it. */
export function phaseReason(catalog: AdminCatalog): string {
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

export function orderOf(type: string): number {
  const index = CONDITION_ORDER.indexOf(type)
  return index === -1 ? CONDITION_ORDER.length : index
}

/** `Clean` is Drift's good answer even though its status is `False`; a bad reason is never good. */
export function conditionOk(condition: AdminCatalogCondition): boolean {
  if (condition.reason && BAD_REASONS.has(condition.reason)) return false
  return condition.status === 'True' || condition.reason === 'Clean'
}

/** What one group holds on one catalog, owner first, verbs in the order the resource declares them. */
export function cellFor(catalog: AdminCatalog, group: string): string[] {
  const parts: string[] = []
  if (catalog.owner === group) parts.push('owner')
  for (const grant of catalog.grants) {
    if (grant.group === group && !parts.includes(grant.verb)) parts.push(grant.verb)
  }
  return parts
}
