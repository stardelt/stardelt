import { useId, useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { toast } from 'sonner'
import {
  api,
  errorMessage,
  type RecipientView,
  type ShareRecipientToken,
  type ShareView,
} from '../api'
import { useMe } from '../hooks'
import { isAdmin } from '../roles'
import { EmptyState } from '../components/EmptyState'
import ErrorBox from '../components/ErrorBox'
import { Alert } from '@/components/ui/alert'
import { Button } from '@/components/ui/button'
import { Card } from '@/components/ui/card'
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog'
import {
  Table,
  TableBody,
  TableCaption,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'

/**
 * Shares (stardelt/stardelt#49 slices 4 and 5): the `Share` and `Recipient` resources the
 * signed-in person may see, and the one-time Delta Sharing profile an administrator or a
 * member of the recipient's owner group may issue. The profile lives only in the open
 * dialog's state — never in react-query, storage, the URL or the console.
 */

/** Confirm before replacing a recipient's profile; its bearer token stops working at once. */
function ConfirmIssueDialog({
  recipient,
  onClose,
  onIssued,
}: {
  recipient: RecipientView
  onClose: () => void
  onIssued: (profile: ShareRecipientToken) => void
}) {
  const cancel = useRef<HTMLButtonElement>(null)
  const inFlight = useRef(false)
  const id = useId()
  const titleId = `${id}-title`
  const [submitting, setSubmitting] = useState(false)
  const [error, setError] = useState<string | null>(null)

  async function confirm() {
    if (inFlight.current) return
    inFlight.current = true
    setSubmitting(true)
    setError(null)
    try {
      const profile = await api.issueRecipientToken(recipient.name)
      onIssued(profile)
    } catch (e: unknown) {
      setError(errorMessage(e))
      setSubmitting(false)
      inFlight.current = false
    }
  }

  return (
    <Dialog open onOpenChange={(open) => { if (!open) onClose() }} disablePointerDismissal>
      <DialogContent
        aria-labelledby={titleId}
        showCloseButton={false}
        initialFocus={cancel}
        overlayClassName="bg-black/60 backdrop-blur-none!"
        className="sm:max-w-[min(32rem,calc(100vw-2rem))] gap-0 p-0"
      >
        <div className="flex max-h-[85vh] flex-col">
          <DialogHeader className="px-5 pt-5">
            <DialogTitle id={titleId} className="text-lg font-semibold break-words">
              Issue a new profile for {recipient.name}?
            </DialogTitle>
          </DialogHeader>
          <div className="min-h-0 overflow-y-auto px-5 py-4 space-y-3 text-sm">
            <p className="text-text-dim">
              Issuing a profile replaces any earlier one for this recipient. The earlier bearer
              token stops working immediately.
            </p>
            {error && (
              <Alert variant="destructive" className="break-words">
                {error}
              </Alert>
            )}
          </div>
          <DialogFooter className="border-t border-border px-5 py-3">
            <Button type="button" disabled={submitting} onClick={() => void confirm()}>
              Issue profile
            </Button>
            <Button variant="raised" ref={cancel} type="button" onClick={onClose}>
              Cancel
            </Button>
          </DialogFooter>
        </div>
      </DialogContent>
    </Dialog>
  )
}

/** The one-time profile: kept in component state only and gone when this closes. */
function ProfileDialog({
  recipient,
  profile,
  onClose,
}: {
  recipient: string
  profile: ShareRecipientToken
  onClose: () => void
}) {
  const close = useRef<HTMLButtonElement>(null)
  const id = useId()
  const titleId = `${id}-title`
  const text = JSON.stringify(profile, null, 2)

  async function copy() {
    try {
      if (!navigator.clipboard) throw new Error('no clipboard')
      await navigator.clipboard.writeText(text)
      toast.success('Copied')
    } catch {
      // Clipboard access can be refused; the text stays selectable in the read-only area.
    }
  }

  return (
    <Dialog open onOpenChange={(open) => { if (!open) onClose() }} disablePointerDismissal>
      <DialogContent
        aria-labelledby={titleId}
        showCloseButton={false}
        initialFocus={close}
        overlayClassName="bg-black/60 backdrop-blur-none!"
        className="sm:max-w-[min(44rem,calc(100vw-2rem))] gap-0 p-0"
      >
        <div className="flex max-h-[85vh] flex-col">
          <DialogHeader className="px-5 pt-5">
            <DialogTitle id={titleId} className="text-lg font-semibold break-words">
              Profile for {recipient}
            </DialogTitle>
          </DialogHeader>
          <div className="min-h-0 overflow-y-auto px-5 py-4 space-y-3 text-sm">
            <p className="text-text-dim">
              This profile is shown once and cannot be read again. Issuing another profile
              replaces it.
            </p>
            <pre className="max-h-72 overflow-auto rounded-[10px] border border-border bg-bg-soft p-3 font-mono text-xs whitespace-pre-wrap break-all select-all">
              {text}
            </pre>
          </div>
          <DialogFooter className="border-t border-border px-5 py-3">
            <Button type="button" onClick={() => void copy()}>
              Copy
            </Button>
            <Button variant="raised" ref={close} type="button" onClick={onClose}>
              Close
            </Button>
          </DialogFooter>
        </div>
      </DialogContent>
    </Dialog>
  )
}

export default function Shares() {
  const shares = useQuery({ queryKey: ['shares'], queryFn: api.shares })
  const recipients = useQuery({ queryKey: ['recipients'], queryFn: api.recipients })
  const me = useMe()
  const shareRows: ShareView[] = shares.data ?? []
  const recipientRows: RecipientView[] = recipients.data ?? []
  const [confirmTarget, setConfirmTarget] = useState<RecipientView | null>(null)
  const [issued, setIssued] = useState<{ recipient: string; profile: ShareRecipientToken } | null>(null)

  const mayIssue = (recipient: RecipientView): boolean => {
    if (!me.data) return false
    return isAdmin(me.data) || (me.data.groups ?? []).includes(recipient.ownerGroup)
  }

  return (
    <div className="max-w-5xl space-y-5">
      <header className="min-w-0">
        <h1 className="text-2xl font-bold tracking-tight">Shares</h1>
        <p className="text-text-dim text-sm mt-1">
          Tables shared outside your account and the people who may read them. An administrator
          or a member of a recipient's owner group can issue a recipient's Delta Sharing
          profile, shown once and never stored.
        </p>
      </header>

      {shares.isLoading && <p className="text-sm text-text-mute">Loading…</p>}
      {shares.isError && <ErrorBox error={shares.error} onRetry={() => void shares.refetch()} />}

      {shares.data && shareRows.length === 0 && (
        <EmptyState icon="users" title="No shares yet">
          A Share names the tables you share and the Recipients who may read them.
        </EmptyState>
      )}

      {shareRows.length > 0 && (
        <Card className="py-0">
          <Table>
            <TableCaption className="sr-only">The shares you may see</TableCaption>
            <TableHeader>
              <TableRow>
                <TableHead scope="col">Name</TableHead>
                <TableHead scope="col">Owner group</TableHead>
                <TableHead scope="col">Tables</TableHead>
                <TableHead scope="col">Recipients</TableHead>
                <TableHead scope="col">Description</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {shareRows.map((share) => (
                <TableRow key={share.name}>
                  <TableCell className="font-mono text-xs">{share.name}</TableCell>
                  <TableCell>{share.ownerGroup}</TableCell>
                  <TableCell>{share.tables.join(', ')}</TableCell>
                  <TableCell>{share.recipients.join(', ')}</TableCell>
                  <TableCell>{share.description ?? ''}</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </Card>
      )}

      <h2 className="text-lg font-semibold tracking-tight">Recipients</h2>

      {recipients.isLoading && <p className="text-sm text-text-mute">Loading…</p>}
      {recipients.isError && (
        <ErrorBox error={recipients.error} onRetry={() => void recipients.refetch()} />
      )}

      {recipients.data && recipientRows.length === 0 && (
        <EmptyState icon="users" title="No recipients yet">
          A Recipient records who may read shared tables, until when, and from which addresses.
        </EmptyState>
      )}

      {recipientRows.length > 0 && (
        <Card className="py-0">
          <Table>
            <TableCaption className="sr-only">The recipients you may see</TableCaption>
            <TableHeader>
              <TableRow>
                <TableHead scope="col">Name</TableHead>
                <TableHead scope="col">Display name</TableHead>
                <TableHead scope="col">Owner group</TableHead>
                <TableHead scope="col">Expires</TableHead>
                <TableHead scope="col">Allowed IPs</TableHead>
                <TableHead scope="col">Actions</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {recipientRows.map((recipient) => (
                <TableRow key={recipient.name}>
                  <TableCell className="font-mono text-xs">{recipient.name}</TableCell>
                  <TableCell>{recipient.displayName ?? ''}</TableCell>
                  <TableCell>{recipient.ownerGroup}</TableCell>
                  <TableCell>{recipient.expiresAt}</TableCell>
                  <TableCell>{recipient.allowedIps.join(', ')}</TableCell>
                  <TableCell>
                    {mayIssue(recipient) && (
                      <Button
                        type="button"
                        variant="raised"
                        size="sm"
                        aria-label={`Issue profile for ${recipient.name}`}
                        onClick={() => setConfirmTarget(recipient)}
                      >
                        Issue profile
                      </Button>
                    )}
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </Card>
      )}

      {confirmTarget && (
        <ConfirmIssueDialog
          key={confirmTarget.name}
          recipient={confirmTarget}
          onClose={() => setConfirmTarget(null)}
          onIssued={(profile) => {
            setConfirmTarget(null)
            setIssued({ recipient: confirmTarget.name, profile })
          }}
        />
      )}

      {issued && (
        <ProfileDialog
          recipient={issued.recipient}
          profile={issued.profile}
          onClose={() => setIssued(null)}
        />
      )}
    </div>
  )
}
