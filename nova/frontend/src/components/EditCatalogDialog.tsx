import { useId, useRef, useState, type FormEvent, type KeyboardEvent } from 'react'
import { api, errorMessage, type AdminCatalog } from '../api'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { Label } from '@/components/ui/label'
import { Alert } from '@/components/ui/alert'
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import {
  SUPERVISION_TIERS,
  supervisionTier,
  type Supervision,
} from './SupervisionBadge'
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog'
import {
  MAX_GRANTS,
  MAX_TAGS,
  GROUP_SENTENCE,
  OWNER_SENTENCE,
  TAG_RE,
  TAG_RULE,
  TOO_MANY_GRANTS,
  VERBS,
  grantRows,
  grantsOf,
  validGroup,
  type GrantRow,
  type Verb,
} from './adminCatalogs'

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
export function EditCatalogDialog({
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
  const supervisionId = useId()
  const addId = useId()
  const tagsId = useId()
  const ownerInput = useRef<HTMLInputElement>(null)
  const nextKey = useRef(catalog.grants.length)

  const externalReadOnly = catalog.source === 'external' && catalog.external?.readOnly !== false
  const [owner, setOwner] = useState(catalog.owner ?? '')
  const [supervision, setSupervision] = useState<Supervision>(
    () => supervisionTier(catalog.supervision)?.value ?? 'sandbox',
  )
  const [managedAccess, setManagedAccess] = useState(catalog.managedAccess)
  const [rows, setRows] = useState<GrantRow[]>(() =>
    grantRows(
      externalReadOnly
        ? catalog.grants.filter((grant) => grant.verb !== 'write' && grant.verb !== 'create')
        : catalog.grants,
    ),
  )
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
    if (externalReadOnly && (verb === 'write' || verb === 'create')) return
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
        supervision,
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
                <Label htmlFor={supervisionId} className="mb-1.5">Supervision</Label>
                <Select
                  value={supervision}
                  onValueChange={(next) => {
                    if (next) setSupervision(next as Supervision)
                  }}
                  inputRef={(input) => input?.setAttribute('aria-label', 'Supervision')}
                  items={SUPERVISION_TIERS.map((tier) => ({
                    value: tier.value,
                    label: tier.label,
                  }))}
                >
                  <SelectTrigger id={supervisionId} size="sm" className="w-full sm:w-48">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    {SUPERVISION_TIERS.map((tier) => (
                      <SelectItem key={tier.value} value={tier.value}>
                        {tier.label}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
                <p className="mt-1 text-xs text-text-mute">
                  {supervisionTier(supervision)?.description}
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
                {externalReadOnly && (
                  <p className="text-xs text-text-mute">
                    This catalog is external and read-only: write and create cannot be granted.
                  </p>
                )}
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
                      {VERBS.map((verb) => {
                        const locked =
                          externalReadOnly && (verb === 'write' || verb === 'create')
                        return (
                          <label key={verb} className="inline-flex items-center gap-1.5 text-xs">
                            <input
                              type="checkbox"
                              className="accent-accent"
                              checked={row.verbs.includes(verb) && !locked}
                              disabled={locked}
                              aria-label={`${verb} for ${row.group}`}
                              onChange={(event) => toggle(row.key, verb, event.target.checked)}
                            />
                            <span>{verb}</span>
                            {locked && (
                              <span className="text-text-mute">(read-only catalog)</span>
                            )}
                            {verb === 'manage' && (
                              <span className="text-text-mute">(grant and revoke on this catalog)</span>
                            )}
                          </label>
                        )
                      })}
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
