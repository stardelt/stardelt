import { useQuery } from '@tanstack/react-query'
import { api, type RecipientView, type ShareView } from '../api'
import { EmptyState } from '../components/EmptyState'
import ErrorBox from '../components/ErrorBox'
import { Card } from '@/components/ui/card'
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
 * Shares (stardelt/stardelt#49 slice 4): the `Share` and `Recipient` resources the signed-in
 * person may see. Read-only. Issuing a recipient's profile is a separate slice and an
 * administrator action; this page never shows or asks for a token.
 */

export default function Shares() {
  const shares = useQuery({ queryKey: ['shares'], queryFn: api.shares })
  const recipients = useQuery({ queryKey: ['recipients'], queryFn: api.recipients })
  const shareRows: ShareView[] = shares.data ?? []
  const recipientRows: RecipientView[] = recipients.data ?? []

  return (
    <div className="max-w-5xl space-y-5">
      <header className="min-w-0">
        <h1 className="text-2xl font-bold tracking-tight">Shares</h1>
        <p className="text-text-dim text-sm mt-1">
          Tables shared outside your account, and the people who may read them. An administrator
          issues a recipient's profile with <code>POST /api/shares/recipients/{'{name}'}/token</code>;
          this page never shows or asks for a token.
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
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </Card>
      )}
    </div>
  )
}
