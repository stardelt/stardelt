import { useId, useRef, useState, type FormEvent } from 'react'
import { useQueryClient } from '@tanstack/react-query'
import { ApiError, api, type Catalog, type CatalogGrantsResponse, type CatalogList } from '../api'
import ErrorBox from './ErrorBox'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog'
import {
  GROUP_SENTENCE,
  MAX_GRANTS,
  TOO_MANY_GRANTS,
  VERBS,
  grantRows,
  grantsOf,
  validGroup,
  type GrantRow,
  type Verb,
} from './adminCatalogs'

/** The verbs a catalog owner may change; every other verb stays with administrators. */
const OWNER_VERBS: readonly Verb[] = ['browse', 'select']
/** `resourceVersion` is an opaque string from the Kubernetes API; an empty or blank one
 * cannot be sent as a precondition. */
const STALE_VERSION_SENTENCE = 'This catalog is out of date; reload the page before changing access.'
/** The only 409 a reload can resolve: the catalog changed between the read and the save. */
const RELOADABLE_CONFLICT_SENTENCE = 'this catalog changed since you opened it; reload'

/**
 * The owner's access dialog (stardelt/stardelt#126 slice 1): only `browse` and `select`
 * on other groups can change. Grants for the configured administrator group and the
 * owner group are shown read-only, and a group's existing `write`, `create` or `manage`
 * grants stay administrator-managed. The body is the whole `spec.grants` array plus the
 * `resourceVersion` the page read.
 */
export default function EditCatalogGrantsDialog({
  catalog,
  knownGroups,
  onClose,
  onSaved,
}: {
  catalog: Catalog
  knownGroups: string[]
  onClose: () => void
  onSaved: (answer: CatalogGrantsResponse) => void
}) {
  const titleId = useId()
  const addId = useId()
  const listId = useId()
  const groupErrorId = useId()
  const queryClient = useQueryClient()
  const nextKey = useRef(catalog.grants.length)

  const [current, setCurrent] = useState<Catalog>(catalog)
  const [rows, setRows] = useState<GrantRow[]>(() => grantRows(catalog.grants))
  const [newGroup, setNewGroup] = useState('')
  const [groupError, setGroupError] = useState<string | null>(null)
  const [confirming, setConfirming] = useState(false)
  const [saving, setSaving] = useState(false)
  const [reloading, setReloading] = useState(false)
  const [error, setError] = useState<unknown>(null)

  const owner = current.owner ?? null
  const adminGroup = current.adminGroup ?? null
  const version = current.resourceVersion ?? ''
  const versionValid = version.trim() !== ''
  const grants = grantsOf(rows)
  const isLockedGroup = (group: string) =>
    (adminGroup !== null && group === adminGroup) || (owner !== null && group === owner)
  const editableGrant = (grant: { group: string; verb: string }) =>
    !isLockedGroup(grant.group) && (OWNER_VERBS as readonly string[]).includes(grant.verb)
  const problems: string[] = []
  if (rows.some((row) => !validGroup(row.group))) problems.push(GROUP_SENTENCE)
  if (grants.length > MAX_GRANTS) problems.push(TOO_MANY_GRANTS)
  if (!versionValid) problems.push(STALE_VERSION_SENTENCE)
  if (current.managedAccess) {
    problems.push('Access to this catalog is managed by the platform administrators.')
  } else if (current.managedBy) {
    problems.push(
      `Access to this catalog is managed by ${current.managedBy}; change its grants in Git.`,
    )
  } else if (current.canEditGrants !== true) {
    problems.push('You can no longer change access to this catalog.')
  }
  const removesAllEditable =
    (current.grants ?? []).some(editableGrant) && !grants.some(editableGrant)
  const removesUsers =
    (current.grants ?? []).some((grant) => grant.group === 'stardelt-users') &&
    !grants.some((grant) => grant.group === 'stardelt-users')
  const confirmSentences = [
    ...(removesAllEditable
      ? ['This removes every editable browse or select grant; only administrator-managed grants remain.']
      : []),
    ...(removesUsers
      ? ['This removes access for everybody who is not in another granted group.']
      : []),
  ]

  function lockedReason(group: string): string | null {
    if (adminGroup && group === adminGroup) return 'Administrators only.'
    if (owner && group === owner) {
      return "The owner group's grants are managed by administrators."
    }
    return null
  }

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
    if (!validGroup(group)) {
      setGroupError(GROUP_SENTENCE)
      return
    }
    if (adminGroup && group === adminGroup) {
      setGroupError(`Only administrators can change grants for ${group}.`)
      return
    }
    if (owner && group === owner) {
      setGroupError("Only administrators can change the owner group's grants.")
      return
    }
    if (rows.some((row) => row.group === group)) {
      setGroupError('That group is already listed.')
      return
    }
    setNewGroup('')
    setGroupError(null)
    setConfirming(false)
    setRows((current) => {
      const row = { key: nextKey.current, group, verbs: [] as Verb[] }
      nextKey.current += 1
      return [...current, row]
    })
  }

  async function reload() {
    setReloading(true)
    setConfirming(false)
    setError(null)
    try {
      await queryClient.refetchQueries({ queryKey: ['catalog', 'catalogs'] })
      const fresh = queryClient
        .getQueryData<CatalogList>(['catalog', 'catalogs'])
        ?.catalogs.find((row) => row.name === catalog.name)
      if (fresh) {
        setCurrent(fresh)
        setRows(grantRows(fresh.grants))
        nextKey.current = Math.max(nextKey.current, fresh.grants.length)
      } else {
        setError(new ApiError('this catalog is no longer open to you; reload the page', 409))
      }
    } catch (e) {
      setError(e)
    } finally {
      setReloading(false)
    }
  }

  async function submit(event: FormEvent) {
    event.preventDefault()
    if (saving || reloading || problems.length > 0 || conflict) return
    if (confirmSentences.length > 0 && !confirming) {
      setConfirming(true)
      return
    }
    setSaving(true)
    setError(null)
    try {
      const answer = await api.putCatalogGrants(catalog.name, {
        resourceVersion: version,
        grants,
      })
      onSaved(answer)
    } catch (e) {
      setSaving(false)
      setConfirming(false)
      setError(e)
    }
  }

  const conflict = error instanceof ApiError && error.status === 409
  const reloadableConflict =
    error instanceof ApiError &&
    error.status === 409 &&
    error.message === RELOADABLE_CONFLICT_SENTENCE
  const lockedRows = rows.filter((row) => lockedReason(row.group) !== null)
  const editableRows = rows.filter((row) => lockedReason(row.group) === null)

  return (
    <Dialog open onOpenChange={(open) => { if (!open) onClose() }} disablePointerDismissal>
      <DialogContent
        aria-labelledby={titleId}
        showCloseButton={false}
        className="max-h-dvh w-[calc(100vw-2rem)] max-w-lg overflow-y-auto"
      >
        <DialogHeader>
          <DialogTitle id={titleId} className="text-lg font-semibold break-words">
            Edit access to {current.name}
          </DialogTitle>
          <p className="text-xs text-text-mute">
            Grant or revoke browse and select for other groups. The access-sync job applies
            this within about two minutes.
          </p>
        </DialogHeader>

        <form onSubmit={submit} className="space-y-4">
          {lockedRows.length > 0 && (
            <section className="space-y-2" aria-label="Administrator-managed grants">
              <h3 className="text-sm font-medium">Administrator-managed grants</h3>
              {lockedRows.map((row) => {
                const hint = lockedReason(row.group)
                return (
                  <div
                    key={row.key}
                    className="rounded-[10px] border border-border/70 bg-bg-soft/30 p-3"
                  >
                    <div className="flex flex-wrap items-baseline gap-x-2">
                      <span className="min-w-0 font-mono text-sm break-words">{row.group}</span>
                      <span className="text-xs text-text-mute">
                        {row.verbs.length > 0 ? row.verbs.join(', ') : 'no grants'}
                      </span>
                    </div>
                    {hint && <p className="mt-1 text-xs text-text-mute">{hint}</p>}
                  </div>
                )
              })}
            </section>
          )}

          <fieldset className="space-y-2">
            <legend className="text-sm font-medium">Editable grants</legend>
            {editableRows.length === 0 && (
              <p className="text-sm text-text-mute">
                No groups to change yet. Add a group to grant browse or select.
              </p>
            )}
            {editableRows.map((row) => {
              const privileged = row.verbs.filter((verb) => !OWNER_VERBS.includes(verb))
              return (
                <div key={row.key} className="rounded-[10px] border border-border/70 p-3">
                  <div className="flex flex-wrap items-start justify-between gap-2">
                    <span className="min-w-0 font-mono text-sm break-words">{row.group}</span>
                    {privileged.length === 0 && (
                      <Button
                        type="button"
                        variant="raised"
                        size="xs"
                        aria-label={`Remove ${row.group}`}
                        onClick={() => removeGroup(row.key)}
                      >
                        Remove
                      </Button>
                    )}
                  </div>
                  {privileged.length > 0 && (
                    <p className="mt-1 text-xs text-text-mute break-words">
                      Administrator-managed: {privileged.join(', ')}.
                    </p>
                  )}
                  <div className="mt-2 flex flex-wrap gap-x-4 gap-y-1">
                    {OWNER_VERBS.map((verb) => (
                      <label key={verb} className="inline-flex items-center gap-1.5 text-xs">
                        <input
                          type="checkbox"
                          className="accent-accent"
                          checked={row.verbs.includes(verb)}
                          aria-label={`${verb} for ${row.group}`}
                          onChange={(event) => toggle(row.key, verb, event.target.checked)}
                        />
                        <span>{verb}</span>
                      </label>
                    ))}
                  </div>
                </div>
              )
            })}
          </fieldset>

          <div>
            <Label htmlFor={addId} className="mb-1.5">Add group</Label>
            <div className="flex flex-wrap gap-2">
              <Input
                id={addId}
                className="min-w-40 flex-1"
                value={newGroup}
                list={listId}
                autoComplete="off"
                spellCheck={false}
                placeholder="Group name"
                aria-invalid={groupError ? true : undefined}
                aria-describedby={groupError ? groupErrorId : undefined}
                onChange={(event) => {
                  setNewGroup(event.target.value)
                  if (groupError) setGroupError(null)
                }}
                onKeyDown={(event) => {
                  if (event.key === 'Enter') {
                    event.preventDefault()
                    addGroup()
                  }
                }}
              />
              <Button type="button" variant="raised" onClick={addGroup}>
                Add group
              </Button>
            </div>
            <datalist id={listId}>
              {knownGroups.map((group) => <option key={group} value={group} />)}
            </datalist>
            {groupError && (
              <p id={groupErrorId} className="mt-1 text-xs text-warn">
                {groupError}
              </p>
            )}
          </div>

          {problems.length > 0 && (
            <div className="space-y-1">
              {problems.map((problem) => (
                <p key={problem} className="text-xs text-warn">{problem}</p>
              ))}
              {problems.includes(STALE_VERSION_SENTENCE) && (
                <Button
                  type="button"
                  variant="raised"
                  size="sm"
                  disabled={reloading}
                  onClick={() => void reload()}
                >
                  {reloading ? 'Reloading…' : 'Reload'}
                </Button>
              )}
            </div>
          )}

          {confirmSentences.length > 0 && confirming && (
            <div className="space-y-1 rounded-[10px] border border-warn/40 bg-warn/10 p-3">
              {confirmSentences.map((sentence) => (
                <p key={sentence} className="text-sm text-warn">{sentence}</p>
              ))}
            </div>
          )}

          {error != null && (
            <div className="flex flex-wrap items-center gap-2">
              <div className="min-w-0 flex-1">
                <ErrorBox error={error} />
              </div>
              {reloadableConflict && (
                <Button type="button" variant="raised" size="sm" disabled={reloading} onClick={() => void reload()}>
                  {reloading ? 'Reloading…' : 'Reload'}
                </Button>
              )}
            </div>
          )}

          <DialogFooter className="flex-wrap items-center">
            <Button type="button" variant="raised" disabled={saving} onClick={onClose}>
              Cancel
            </Button>
            <Button type="submit" disabled={saving || reloading || problems.length > 0 || conflict}>
              {saving ? 'Saving…' : confirming ? 'Confirm' : 'Save'}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}
