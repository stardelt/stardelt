import { useId, useRef, useState, type FormEvent } from 'react'
import { api, errorMessage } from '../api'
import { Button } from '@/components/ui/button'
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog'
import {
  DESCRIPTION_SENTENCE,
  GROUP_SENTENCE,
  MAX_DESCRIPTION,
  TEAM_RE,
  TEAM_SENTENCE,
  validGroup,
} from './adminCatalogs'

/**
 * The New team space dialog (stardelt-nova#597): the one-step create behind
 * `POST /api/admin/teams` (#596). The generated dialog supplies the focus trap, Escape and
 * the backdrop, and focus returns to the opener; the preview is
 * derived from the two names, so what it says is exactly what the request makes —
 * `<team>`, `<team>lab` and `<team>ref`, the principal `pipeline-<group>`, and one owner
 * and read/write line. The name rules are the API's, so a name the API would refuse is
 * already refused here.
 */
export function NewTeamDialog({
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
