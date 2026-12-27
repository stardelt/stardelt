import { useEffect, useId, useRef, useState, type FormEvent, type ReactNode } from 'react'
import { useQuery } from '@tanstack/react-query'
import { api, ApiError, errorMessage, type StreamView, type StreamWriteBody } from '../api'
import { Button } from '@/components/ui/button'
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog'
import { NativeSelect, NativeSelectOption } from '@/components/ui/native-select'

/**
 * The create dialog of the Streams page (stardelt/stardelt#1977).
 *
 * It writes nothing until `POST /api/streams/validate` answers `ok`: the server's refusal
 * sentences are shown in place and the create is never sent. The generated dialog traps
 * focus, closes on Escape, keeps the page behind it inert and returns focus to the button
 * that opened it.
 */

const NAME_RE = /^[a-z][a-z0-9-]{0,39}$/
const NAME_RULE = '1 to 40 lower-case letters, digits and dashes, starting with a letter.'
const TOPIC_RE = /^[A-Za-z0-9._-]{1,249}$/
const TOPIC_RULE = '1 to 249 letters, digits, dot, underscore or dash.'
const TABLE_RULE = 'schema.table, both parts filled in.'

/** True when the value is `schema.table` with exactly one dot and both parts filled in. */
function tableOk(value: string): boolean {
  const parts = value.trim().split('.')
  return parts.length === 2 && parts[0] !== '' && parts[1] !== ''
}

/** The comma-separated field, split; blank entries are ignored. */
function splitList(value: string): string[] {
  return value.split(',').map((entry) => entry.trim()).filter((entry) => entry !== '')
}

/** The frame the dialog shares with the connection dialogs: heading, body, visible footer. */
function DialogFrame({
  title,
  titleId,
  initialFocus,
  onClose,
  children,
  footer,
}: {
  title: string
  titleId: string
  /** A CSS selector inside the dialog; the first match gets focus on open. */
  initialFocus: string
  onClose: () => void
  children: ReactNode
  footer: ReactNode
}) {
  const content = useRef<HTMLDivElement>(null)

  return (
    <Dialog open onOpenChange={(open) => { if (!open) onClose() }} disablePointerDismissal>
      <DialogContent
        ref={content}
        aria-labelledby={titleId}
        showCloseButton={false}
        initialFocus={() => content.current?.querySelector<HTMLElement>(initialFocus) ?? null}
        overlayClassName="bg-black/60 backdrop-blur-none!"
        className="sm:max-w-[min(44rem,calc(100vw-2rem))] gap-0 p-0"
      >
        <div className="flex max-h-[85vh] flex-col">
          <DialogHeader className="px-5 pt-5">
            <DialogTitle id={titleId} className="text-lg font-semibold break-words">{title}</DialogTitle>
          </DialogHeader>
          <div className="min-h-0 overflow-y-auto px-5 py-4">{children}</div>
          <DialogFooter className="border-t border-border px-5 py-3">
            {footer}
          </DialogFooter>
        </div>
      </DialogContent>
    </Dialog>
  )
}

/** One label and its control; the hint is described, not part of the control's name. */
function Field({
  id,
  label,
  hint,
  children,
}: {
  id: string
  label: string
  hint?: string
  children: ReactNode
}) {
  return (
    <div>
      <label htmlFor={id} className="label block mb-1.5">{label}</label>
      {children}
      {hint && (
        <p id={`${id}-hint`} className="mt-1 block text-xs text-text-dim">{hint}</p>
      )}
    </div>
  )
}

export function NewStreamDialog({
  namespace,
  onClose,
  onSaved,
}: {
  namespace: string
  onClose: () => void
  onSaved: (view: StreamView) => void
}) {
  const prefix = useId()
  const titleId = `${prefix}-title`
  const formId = `${prefix}-form`

  const principals = useQuery({ queryKey: ['pipeline-principals'], queryFn: api.pipelinePrincipals })
  const catalogs = useQuery({ queryKey: ['catalogs'], queryFn: api.catalogs })
  const connections = useQuery({ queryKey: ['connections'], queryFn: api.connections })

  const groups = principals.data?.groups ?? []
  const unusable = groups.filter((group) => !group.ready && group.message)
  const catalogNames = catalogs.data?.catalogs.map((catalog) => catalog.name) ?? []
  const kafkaConnections = (connections.data?.connections ?? []).filter((c) => c.type === 'kafka')

  const [name, setName] = useState('')
  const [ownerGroup, setOwnerGroup] = useState('')
  const [topic, setTopic] = useState('')
  const [connectionRef, setConnectionRef] = useState('')
  const [catalog, setCatalog] = useState('')
  const [table, setTable] = useState('')
  const [mode, setMode] = useState('merge')
  const [mergeKeys, setMergeKeys] = useState('')
  const [restartPolicy, setRestartPolicy] = useState('always')
  const [viewers, setViewers] = useState('')
  const [checkpointPrefix, setCheckpointPrefix] = useState('')
  const [submitting, setSubmitting] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [refusals, setRefusals] = useState<string[]>([])

  // The group and catalog options arrive after the dialog opens (their reads are async).
  useEffect(() => {
    if (!ownerGroup) setOwnerGroup(groups.find((group) => group.ready)?.group ?? '')
  }, [ownerGroup, groups])
  useEffect(() => {
    if (!catalog && catalogs.data) setCatalog(catalogs.data.default)
  }, [catalog, catalogs.data])

  const disabled = submitting || !NAME_RE.test(name) || !TOPIC_RE.test(topic) || !tableOk(table) || !ownerGroup || !catalog

  async function submit(event: FormEvent) {
    event.preventDefault()
    if (disabled) return
    setSubmitting(true)
    setError(null)
    setRefusals([])

    const [sinkSchema, sinkTable] = table.trim().split('.')
    try {
      await api.tableHistory(sinkSchema, sinkTable, catalog)
    } catch (e) {
      if (e instanceof ApiError && e.status === 404) {
        setRefusals([
          `the sink table ${catalog}.${table.trim()} does not exist — create it with SQL before the stream can write to it`,
        ])
      } else {
        setError(errorMessage(e))
      }
      setSubmitting(false)
      return
    }

    const prefixValue = checkpointPrefix.trim()
    const body: StreamWriteBody = {
      name,
      ownerGroup,
      source: { ...(connectionRef ? { connectionRef } : {}), topic },
      sink: {
        catalog,
        table,
        mode,
        ...(mode === 'merge' ? { mergeKeys: splitList(mergeKeys) } : {}),
        ...(prefixValue !== '' ? { checkpointPrefix: prefixValue } : {}),
      },
      restartPolicy,
      ...(splitList(viewers).length > 0 ? { viewers: splitList(viewers) } : {}),
    }

    try {
      const check = await api.validateStream(body)
      if (!check.ok) {
        setRefusals(check.errors.map((issue) => issue.message))
        setSubmitting(false)
        return
      }
      const view = await api.saveStream(namespace, body)
      onSaved(view)
      onClose()
    } catch (e: unknown) {
      setError(errorMessage(e))
      setSubmitting(false)
    }
  }

  return (
    <DialogFrame
      title="New stream"
      titleId={titleId}
      initialFocus="[data-autofocus]"
      onClose={onClose}
      footer={
        <>
          <Button type="submit" form={formId} disabled={disabled}>
            {submitting ? 'Creating…' : 'Create stream'}
          </Button>
          <Button type="button" variant="raised" onClick={onClose}>Cancel</Button>
        </>
      }
    >
      <form id={formId} className="space-y-4" onSubmit={(event) => void submit(event)}>
        {error && <p role="alert" className="text-sm text-bad break-words">{error}</p>}

        {refusals.length > 0 && (
          <ul role="alert" className="text-sm text-bad list-disc space-y-1 pl-5">
            {refusals.map((message) => (
              <li key={message} className="break-words">{message}</li>
            ))}
          </ul>
        )}

        <Field id={`${prefix}-name`} label="Name" hint={NAME_RULE}>
          <input
            id={`${prefix}-name`}
            className="input font-mono"
            autoComplete="off"
            spellCheck={false}
            data-autofocus
            pattern="[a-z][a-z0-9-]{0,39}"
            title={NAME_RULE}
            aria-describedby={`${prefix}-name-hint`}
            value={name}
            onChange={(event) => setName(event.target.value)}
          />
        </Field>

        <Field id={`${prefix}-group`} label="Owner group">
          <NativeSelect
            id={`${prefix}-group`}
            className="w-full"
            value={ownerGroup}
            onChange={(event) => setOwnerGroup(event.target.value)}
          >
            {!ownerGroup && <NativeSelectOption value="">Choose a group</NativeSelectOption>}
            {groups.map((group) => (
              <NativeSelectOption key={group.group} value={group.group} disabled={!group.ready}>
                {group.group}
              </NativeSelectOption>
            ))}
          </NativeSelect>
          {unusable.length > 0 && (
            <ul className="mt-1 space-y-0.5 text-xs text-text-dim">
              {unusable.map((group) => (
                <li key={group.group} className="break-words">
                  <span className="font-mono">{group.group}</span>: {group.message}
                </li>
              ))}
            </ul>
          )}
        </Field>

        <Field id={`${prefix}-topic`} label="Topic" hint={TOPIC_RULE}>
          <input
            id={`${prefix}-topic`}
            className="input font-mono"
            autoComplete="off"
            spellCheck={false}
            pattern="[A-Za-z0-9._-]{1,249}"
            title={TOPIC_RULE}
            aria-describedby={`${prefix}-topic-hint`}
            value={topic}
            onChange={(event) => setTopic(event.target.value)}
          />
        </Field>

        <Field id={`${prefix}-source`} label="Source connection">
          <NativeSelect
            id={`${prefix}-source`}
            className="w-full"
            value={connectionRef}
            onChange={(event) => setConnectionRef(event.target.value)}
          >
            <NativeSelectOption value="">the platform's own bus</NativeSelectOption>
            {kafkaConnections.map((connection) => (
              <NativeSelectOption key={connection.name} value={connection.name}>{connection.name}</NativeSelectOption>
            ))}
          </NativeSelect>
        </Field>

        <Field id={`${prefix}-catalog`} label="Catalog">
          <NativeSelect
            id={`${prefix}-catalog`}
            className="w-full"
            value={catalog}
            onChange={(event) => setCatalog(event.target.value)}
          >
            {catalogNames.map((catalogName) => (
              <NativeSelectOption key={catalogName} value={catalogName}>{catalogName}</NativeSelectOption>
            ))}
          </NativeSelect>
        </Field>

        <Field id={`${prefix}-table`} label="Table" hint={TABLE_RULE}>
          <input
            id={`${prefix}-table`}
            className="input font-mono"
            autoComplete="off"
            spellCheck={false}
            placeholder="schema.table"
            aria-describedby={`${prefix}-table-hint`}
            value={table}
            onChange={(event) => setTable(event.target.value)}
          />
        </Field>

        <Field id={`${prefix}-mode`} label="Write mode">
          <NativeSelect
            id={`${prefix}-mode`}
            className="w-full"
            value={mode}
            onChange={(event) => setMode(event.target.value)}
          >
            <NativeSelectOption value="merge">merge</NativeSelectOption>
            <NativeSelectOption value="append">append</NativeSelectOption>
          </NativeSelect>
        </Field>

        {mode === 'merge' && (
          <Field
            id={`${prefix}-merge-keys`}
            label="Merge keys"
            hint="Comma-separated column names; a merge sink needs 1 to 8 keys."
          >
            <input
              id={`${prefix}-merge-keys`}
              className="input font-mono"
              autoComplete="off"
              spellCheck={false}
              placeholder="id, region"
              aria-describedby={`${prefix}-merge-keys-hint`}
              value={mergeKeys}
              onChange={(event) => setMergeKeys(event.target.value)}
            />
          </Field>
        )}

        <Field id={`${prefix}-restart`} label="Restart policy">
          <NativeSelect
            id={`${prefix}-restart`}
            className="w-full"
            value={restartPolicy}
            onChange={(event) => setRestartPolicy(event.target.value)}
          >
            <NativeSelectOption value="always">always</NativeSelectOption>
            <NativeSelectOption value="on-failure">on-failure</NativeSelectOption>
          </NativeSelect>
        </Field>

        <Field
          id={`${prefix}-viewers`}
          label="Viewers"
          hint="Groups that may read the stream without being members. Comma-separated, optional."
        >
          <input
            id={`${prefix}-viewers`}
            className="input font-mono"
            autoComplete="off"
            spellCheck={false}
            placeholder="analysts, reporting"
            aria-describedby={`${prefix}-viewers-hint`}
            value={viewers}
            onChange={(event) => setViewers(event.target.value)}
          />
        </Field>

        <Field
          id={`${prefix}-checkpoint`}
          label="Checkpoint prefix"
          hint="Optional; blank uses the platform's default."
        >
          <input
            id={`${prefix}-checkpoint`}
            className="input font-mono"
            autoComplete="off"
            spellCheck={false}
            aria-describedby={`${prefix}-checkpoint-hint`}
            value={checkpointPrefix}
            onChange={(event) => setCheckpointPrefix(event.target.value)}
          />
        </Field>
      </form>
    </DialogFrame>
  )
}
