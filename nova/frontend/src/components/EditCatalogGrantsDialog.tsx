import { useId, useRef, useState, type FormEvent } from 'react'
import { api, type Catalog, type CatalogGrantsResponse } from '../api'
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

/**
 * The owner's access dialog (stardelt/stardelt#126 slice 1): the same grants list as the
 * administrator's Edit dialog, without owner, managed access or tags. Grants for
 * `stardelt-admins` and the owner group stay locked, and only `browse` and `select` on
 * other groups can change. The body is the whole `spec.grants` array plus the
 * `resourceVersion` the page read.
 */
export default function EditCatalogGrantsDialog({
  catalog,
  onClose,
  onSaved,
}: {
  catalog: Catalog
  onClose: () => void
  onSaved: (answer: CatalogGrantsResponse) => void
}) {
  const titleId = useId()
  const addId = useId()
  const groupErrorId = useId()
  const addInput = useRef<HTMLInputElement>(null)
  const nextKey = useRef(catalog.grants.length)

  const [rows, setRows] = useState<GrantRow[]>(() => grantRows(catalog.grants))
  const [newGroup, setNewGroup] = useState('')
  const [groupError, setGroupError] = useState<string | null>(null)
  const [saving, setSaving] = useState(false)
  const [error, setError] = useState<unknown>(null)

  const owner = catalog.owner ?? null
  const grants = grantsOf(rows)
  const problems: string[] = []
  if (rows.some((row) => !validGroup(row.group))) problems.push(GROUP_SENTENCE)
  if (grants.length > MAX_GRANTS) problems.push(TOO_MANY_GRANTS)

  function lockedHint(group: string): string | null {
    if (group === 'stardelt-admins') return 'Platform administrators only.'
    if (owner && group === owner) {
      return "The owner group's grants are managed by platform administrators."
    }
    return null
  }

  function toggle(key: number, verb: Verb, checked: boolean) {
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
    setRows((current) => current.filter((row) => row.key !== key))
  }

  function addGroup() {
    const group = newGroup.trim()
    if (!group) return
    if (!validGroup(group)) {
      setGroupError(GROUP_SENTENCE)
      return
    }
    setNewGroup('')
    setGroupError(null)
    setRows((current) => {
      if (current.some((row) => row.group === group)) return current
      const row = { key: nextKey.current, group, verbs: [] as Verb[] }
      nextKey.current += 1
      return [...current, row]
    })
  }

  async function submit(event: FormEvent) {
    event.preventDefault()
    if (saving || problems.length > 0) return
    setSaving(true)
    setError(null)
    try {
      const answer = await api.putCatalogGrants(catalog.name, {
        resourceVersion: catalog.resourceVersion ?? '',
        grants,
      })
      onSaved(answer)
    } catch (e) {
      setSaving(false)
      setError(e)
    }
  }

  return (
    <Dialog open onOpenChange={(open) => { if (!open) onClose() }} disablePointerDismissal>
      <DialogContent
        aria-labelledby={titleId}
        showCloseButton={false}
        initialFocus={addInput}
        className="max-h-dvh overflow-y-auto sm:max-w-lg"
      >
        <DialogHeader>
          <DialogTitle id={titleId} className="text-lg font-semibold break-words">
            Edit access to {catalog.name}
          </DialogTitle>
          <p className="text-xs text-text-mute">
            Grant or revoke browse and select for other groups. The access-sync job applies
            this within about two minutes.
          </p>
        </DialogHeader>

        <form onSubmit={submit} className="space-y-4">
          <fieldset className="space-y-2">
            <legend className="text-sm font-medium">Grants</legend>
            {rows.length === 0 && (
              <p className="text-sm text-text-mute">
                No grants yet. Add a group to grant browse or select.
              </p>
            )}
            {rows.map((row) => {
              const locked = lockedHint(row.group)
              const privileged = row.verbs.some((verb) => !OWNER_VERBS.includes(verb))
              const hint =
                locked ?? 'Write, create and manage are managed by platform administrators.'
              const removable = !locked && !privileged
              return (
                <div key={row.key} className="rounded-[10px] border border-border/70 p-3">
                  <div className="flex flex-wrap items-start justify-between gap-2">
                    <span className="min-w-0 font-mono text-sm break-words">{row.group}</span>
                    {removable && (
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
                  <div className="mt-2 flex flex-wrap gap-x-4 gap-y-1">
                    {VERBS.map((verb) => {
                      const editable = !locked && OWNER_VERBS.includes(verb)
                      return (
                        <label key={verb} className="inline-flex items-center gap-1.5 text-xs">
                          <input
                            type="checkbox"
                            className="accent-accent"
                            checked={row.verbs.includes(verb)}
                            disabled={!editable}
                            aria-label={`${verb} for ${row.group}`}
                            onChange={(event) => toggle(row.key, verb, event.target.checked)}
                          />
                          <span>{verb}</span>
                        </label>
                      )
                    })}
                  </div>
                  {hint && <p className="mt-2 text-xs text-text-mute">{hint}</p>}
                </div>
              )
            })}
          </fieldset>

          <div>
            <Label htmlFor={addId} className="mb-1.5">Add group</Label>
            <div className="flex flex-wrap gap-2">
              <Input
                id={addId}
                ref={addInput}
                className="min-w-40 flex-1"
                value={newGroup}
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
            </div>
          )}

          {error != null && <ErrorBox error={error} />}

          <DialogFooter className="flex-wrap items-center">
            <Button type="button" variant="raised" onClick={onClose}>
              Cancel
            </Button>
            <Button type="submit" disabled={saving || problems.length > 0}>
              {saving ? 'Saving…' : 'Save'}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}
