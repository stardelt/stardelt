import { useEffect, useId, useRef, useState, type FormEvent, type ReactNode } from 'react'
import { ApiError, api, errorMessage, type BreakGlassAnswer, type Connection, type Me } from '../api'
import { CONNECTION_TYPES, type Field, type TypeSpec } from '../connectionTypes'
import { isAdmin } from '../roles'
import { ConfirmNameField, useConfirmName } from './ConfirmName'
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
 * The four dialogs of the Connections page: create, rotate, delete and break-glass read.
 *
 * A secret value lives only in the state of the open dialog and in the one request that
 * sends it. Nothing here writes a value to storage, the URL, react-query or the console;
 * the dialog is unmounted on success, which takes every password input with it. The
 * break-glass answer is the one value the API ever returns, and only the step-2 state
 * holds it — masked until Show, dropped after its token's 60 seconds.
 *
 * The dialogs use the generated dialog component: focus trapping, Escape and the inert
 * background are the browser's job, not ours. Focus returns to the button that opened the
 * dialog when it closes.
 */

const NAME_RE = /^[a-z][a-z0-9-]{0,39}$/
const NAME_RULE = '1 to 40 lower-case letters, digits and dashes, starting with a letter.'
const SETTING_RE = /^[A-Za-z][A-Za-z0-9._-]{0,62}$/
const SECRET_KEY_RE = /^[A-Za-z][A-Za-z0-9_]{0,62}$/
const GROUP_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/
/** The words the backend refuses in a setting name: a secret belongs under Secret fields. */
const SECRET_WORD_RE = /password|secret|token|passphrase|credential/i
const SECRET_WORD_SENTENCE = 'That name holds a secret: put it under Secret fields'
const MAX_SETTINGS = 32
const MAX_SECRET_FIELDS = 16
/** Shown when the `generic` type is chosen: it is the type for a secret that fits none. */
const GENERIC_HINT =
  'For any secret that is not one of the types above: name the settings and secret fields yourself.'

/** `1m` to `24h`, the same rule the backend applies. */
function refreshOk(value: string): boolean {
  const match = /^(\d{1,4})([mh])$/.exec(value.trim())
  if (!match) return false
  const minutes = Number(match[1]) * (match[2] === 'h' ? 60 : 1)
  return minutes >= 1 && minutes <= 1440
}

/** A path in the enterprise's secret store (`spec.secrets.mode: external`). */
const REMOTE_REF_RE = /^[A-Za-z0-9][A-Za-z0-9_./-]*$/
/** One property name in a store entry. */
const STORE_KEY_RE = /^[A-Za-z][A-Za-z0-9_]*$/
/** The field names a type's first variant carries, as the store-key field starts out. */
function secretNames(spec: TypeSpec | undefined): string {
  return spec?.variants[0]?.secret.map((field) => field.name).join(', ') ?? ''
}
/** The comma-separated store-key field, split; blank entries are ignored. */
function splitStoreKeys(value: string): string[] {
  return value.split(',').map((key) => key.trim()).filter((key) => key !== '')
}

/** The route for one connection; `secret` appends the rotation suffix. */
function connectionPath(connection: Connection, secret = false): string {
  const name = encodeURIComponent(connection.name)
  const base = connection.scope === 'personal'
    ? `/api/connections/personal/${name}`
    : connection.scope === 'group'
      ? `/api/connections/group/${encodeURIComponent(connection.ownerGroup ?? '')}/${name}`
      : `/api/connections/managed/${name}`
  return secret ? `${base}/secret` : base
}

type Row = { name: string; value: string }

/** The frame every dialog shares: heading, scrollable body, footer that stays visible. */
function DialogFrame({
  title,
  titleId,
  initialFocus,
  open = true,
  onClose,
  children,
  footer,
}: {
  title: string
  titleId: string
  /** A CSS selector inside the dialog; the first match gets focus on open. */
  initialFocus: string
  /** False closes the dialog while keeping the component (and its cleared state) mounted. */
  open?: boolean
  onClose: () => void
  children: ReactNode
  footer: ReactNode
}) {
  const content = useRef<HTMLDivElement>(null)

  return (
    <Dialog open={open} onOpenChange={(next) => { if (!next) onClose() }} disablePointerDismissal>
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

/** One visible label and its control. Number fields keep the browser's numeric keyboard. */
function FieldInput({
  id,
  field,
  value,
  onChange,
  secret,
  autoFocus,
}: {
  id: string
  field: Field
  value: string
  onChange: (value: string) => void
  secret?: boolean
  autoFocus?: boolean
}) {
  if (secret && field.multiline) {
    return (
      <label htmlFor={id} className="block">
        <span className="label block mb-1.5">{field.label}</span>
        <textarea
          id={id}
          rows={4}
          className="input font-mono"
          autoComplete="off"
          spellCheck={false}
          placeholder={field.placeholder}
          data-autofocus={autoFocus ? '' : undefined}
          value={value}
          onChange={(event) => onChange(event.target.value)}
        />
      </label>
    )
  }
  return (
    <label htmlFor={id} className="block">
      <span className="label block mb-1.5">{field.label}</span>
      <input
        id={id}
        type={secret ? 'password' : field.number ? 'number' : 'text'}
        className="input"
        autoComplete={secret ? 'new-password' : undefined}
        spellCheck={secret ? false : undefined}
        inputMode={field.number ? 'numeric' : undefined}
        placeholder={field.placeholder}
        data-autofocus={autoFocus ? '' : undefined}
        value={value}
        onChange={(event) => onChange(event.target.value)}
      />
    </label>
  )
}

function ScopeOption({
  name,
  value,
  label,
  hint,
  checked,
  autoFocus,
  onChange,
}: {
  name: string
  value: string
  label: string
  hint: string
  checked: boolean
  autoFocus?: boolean
  onChange: () => void
}) {
  const id = useId()
  return (
    <label htmlFor={id} className="flex items-start gap-2 text-sm">
      <input
        id={id}
        type="radio"
        name={name}
        value={value}
        className="mt-1"
        checked={checked}
        aria-label={label}
        data-autofocus={autoFocus ? '' : undefined}
        onChange={onChange}
      />
      <span>
        <span className="block">{label}</span>
        <span className="block text-xs text-text-mute">{hint}</span>
      </span>
    </label>
  )
}

/** The rows of the `generic` type: settings (name and value) and secret fields. */
function GenericRows({
  rows,
  onChange,
  secret,
}: {
  rows: Row[]
  onChange: (rows: Row[]) => void
  secret?: boolean
}) {
  const limit = secret ? MAX_SECRET_FIELDS : MAX_SETTINGS
  const update = (index: number, patch: Partial<Row>) =>
    onChange(rows.map((row, i) => (i === index ? { ...row, ...patch } : row)))
  const secretWord = !secret && rows.some((row) => row.name.trim() !== '' && SECRET_WORD_RE.test(row.name))
  return (
    <div className="space-y-3">
      {rows.map((row, index) => (
        <div key={index} className="flex flex-wrap items-end gap-2">
          <label htmlFor={`${secret ? 'secret-row' : 'setting-row'}-${index}-name`} className="block min-w-40 flex-1">
            <span className="label block mb-1.5">{secret ? 'Secret field name' : 'Setting name'}</span>
            <input
              id={`${secret ? 'secret-row' : 'setting-row'}-${index}-name`}
              className="input font-mono"
              value={row.name}
              spellCheck={false}
              autoComplete="off"
              onChange={(event) => update(index, { name: event.target.value })}
            />
          </label>
          <label htmlFor={`${secret ? 'secret-row' : 'setting-row'}-${index}-value`} className="block min-w-40 flex-1">
            <span className="label block mb-1.5">{secret ? 'Secret value' : 'Setting value'}</span>
            <input
              id={`${secret ? 'secret-row' : 'setting-row'}-${index}-value`}
              className="input"
              type={secret ? 'password' : 'text'}
              autoComplete={secret ? 'new-password' : 'off'}
              spellCheck={secret ? false : undefined}
              value={row.value}
              onChange={(event) => update(index, { value: event.target.value })}
            />
          </label>
          <Button
            type="button"
            variant="raised"
            aria-label={`Remove ${secret ? 'secret field' : 'setting'} ${index + 1}`}
            onClick={() => onChange(rows.filter((_, i) => i !== index))}
          >
            Remove
          </Button>
        </div>
      ))}
      {secretWord && <p className="text-xs text-bad">{SECRET_WORD_SENTENCE}</p>}
      {rows.length < limit && (
        <Button
          type="button"
          variant="raised"
          onClick={() => onChange([...rows, { name: '', value: '' }])}
        >
          Add {secret ? 'secret field' : 'setting'}
        </Button>
      )}
    </div>
  )
}

// ---------------------------------------------------------------------------
// New connection
// ---------------------------------------------------------------------------

export function NewConnectionDialog({
  me,
  external,
  onClose,
  onCreated,
}: {
  me?: Me
  external?: boolean
  onClose: () => void
  onCreated: (name: string) => void
}) {
  const prefix = useId()
  const titleId = `${prefix}-title`
  const formId = `${prefix}-form`
  const groups = me?.groups ?? []
  const admin = isAdmin(me)

  const [scope, setScope] = useState<Connection['scope']>(external ? 'group' : 'personal')
  const [ownerGroup, setOwnerGroup] = useState(groups[0] ?? '')
  const [usableBy, setUsableBy] = useState<string[]>([])
  const [usableInput, setUsableInput] = useState('')
  const [usableError, setUsableError] = useState<string | null>(null)
  const [type, setType] = useState('postgresql')
  const [name, setName] = useState('')
  const [nameTouched, setNameTouched] = useState(false)
  const [config, setConfig] = useState<Record<string, string>>({})
  const [secrets, setSecrets] = useState<Record<string, string>>({})
  const [variantId, setVariantId] = useState(CONNECTION_TYPES.postgresql.variants[0].id)
  const [refresh, setRefresh] = useState('15m')
  const [refreshTouched, setRefreshTouched] = useState(false)
  const [readable, setReadable] = useState(false)
  const [genericConfig, setGenericConfig] = useState<Row[]>([{ name: '', value: '' }])
  const [genericSecrets, setGenericSecrets] = useState<Row[]>([{ name: '', value: '' }])
  const [remoteRef, setRemoteRef] = useState('')
  const [secretKeysDraft, setSecretKeysDraft] = useState(() =>
    external ? secretNames(CONNECTION_TYPES.postgresql) : '',
  )
  const [submitting, setSubmitting] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const spec = CONNECTION_TYPES[type]
  const variant = spec?.variants.find((v) => v.id === variantId) ?? spec?.variants[0]
  const generic = type === 'generic'

  // The group options can arrive after the dialog opened (the `/api/me` read is async).
  useEffect(() => {
    if (scope === 'group' && !ownerGroup && groups.length > 0) setOwnerGroup(groups[0])
  }, [scope, ownerGroup, groups])

  // The readable-catalog box shows only for a group PostgreSQL connection with a database, a
  // group iceberg-rest connection with a URI and warehouse, or a group delta connection with a
  // Hive metastore URI, S3 endpoint and its own S3 credentials, and only to an administrator;
  // leaving that shape unticks it so a hidden box sends nothing.
  const deltaKeysReady = external
    ? splitStoreKeys(secretKeysDraft).includes('accessKey')
      && splitStoreKeys(secretKeysDraft).includes('secretKey')
    : (secrets.accessKey ?? '') !== '' && (secrets.secretKey ?? '') !== ''
  const showReadable =
    scope === 'group' && admin && (
      (type === 'postgresql' && (config.database ?? '').trim() !== '')
      || (type === 'iceberg-rest'
        && (config.uri ?? '').trim() !== ''
        && (config.warehouse ?? '').trim() !== '')
      || (type === 'delta'
        && (config.hiveMetastoreUri ?? '').trim() !== ''
        && (config.s3Endpoint ?? '').trim() !== ''
        && deltaKeysReady)
    )
  useEffect(() => {
    if (!showReadable) setReadable(false)
  }, [showReadable])

  function changeType(next: string) {
    const nextSpec = CONNECTION_TYPES[next]
    setType(next)
    setConfig({})
    setSecrets({})
    setVariantId(nextSpec?.variants[0]?.id ?? '')
    setGenericConfig([{ name: '', value: '' }])
    setGenericSecrets([{ name: '', value: '' }])
    setSecretKeysDraft(secretNames(nextSpec))
    setError(null)
  }

  function addGroup() {
    const group = usableInput.trim()
    if (!group) return
    if (!GROUP_RE.test(group)) {
      setUsableError('Use a group name: letters, digits, dots, dashes and underscores, starting with a letter or digit.')
      return
    }
    if (usableBy.includes(group)) {
      setUsableError('That group is already on the list.')
      return
    }
    if (usableBy.length >= 20) {
      setUsableError('At most 20 groups.')
      return
    }
    setUsableBy([...usableBy, group])
    setUsableInput('')
    setUsableError(null)
  }

  const genericSettingsIncomplete = generic && (
    genericConfig.some((row) => {
      const filled = row.name.trim() !== '' || row.value !== ''
      return filled && (row.name.trim() === '' || row.value === '' || !SETTING_RE.test(row.name.trim()))
    })
    || genericConfig.some((row) => row.name.trim() !== '' && SECRET_WORD_RE.test(row.name))
  )

  const genericSecretsIncomplete = generic && (
    !genericSecrets.some((row) => row.name.trim() !== '' && row.value !== '')
    || genericSecrets.some((row) => {
      const filled = row.name.trim() !== '' || row.value !== ''
      return filled && (row.name.trim() === '' || row.value === '' || !SECRET_KEY_RE.test(row.name.trim()))
    })
  )

  const fixedSettingsIncomplete = !generic && (
    !spec
    || (spec.variants.length > 0 && !variant)
    || spec.config.some((field) => field.required && !config[field.name]?.trim())
  )

  const fixedSecretsIncomplete = !generic
    && !!variant
    && variant.secret.some((field) => field.required && !secrets[field.name])

  const storeKeys = splitStoreKeys(secretKeysDraft)
  const storeIncomplete = external && (
    !REMOTE_REF_RE.test(remoteRef.trim())
    || remoteRef.trim().length > 200
    || storeKeys.length < 1
    || storeKeys.length > MAX_SECRET_FIELDS
    || storeKeys.some((key) => !STORE_KEY_RE.test(key))
  )

  const disabled = submitting
    || !NAME_RE.test(name)
    || (scope === 'group' && groups.length === 0)
    || (scope === 'group' && !ownerGroup)
    || (scope === 'managed' && usableBy.length === 0)
    || (scope !== 'personal' && !refreshOk(refresh))
    || genericSettingsIncomplete
    || fixedSettingsIncomplete
    || (!external && (genericSecretsIncomplete || fixedSecretsIncomplete))
    || storeIncomplete

  async function submit(event: FormEvent) {
    event.preventDefault()
    if (disabled) return
    setSubmitting(true)
    setError(null)

    const configPayload: Record<string, string> = {}
    if (generic) {
      for (const row of genericConfig) {
        if (row.name.trim() !== '' && row.value !== '') configPayload[row.name.trim()] = row.value
      }
    } else if (spec) {
      for (const field of spec.config) {
        const value = config[field.name]?.trim() ?? ''
        if (value !== '') configPayload[field.name] = value
      }
    }

    const secretPayload: Record<string, string> = {}
    if (generic) {
      for (const row of genericSecrets) {
        if (row.name.trim() !== '' && row.value !== '') secretPayload[row.name.trim()] = row.value
      }
    } else if (variant) {
      for (const field of variant.secret) {
        const value = secrets[field.name] ?? ''
        if (value !== '') secretPayload[field.name] = value
      }
    }

    try {
      if (external) {
        await api.createConnection({
          name,
          type,
          scope: 'group',
          ownerGroup,
          config: configPayload,
          secret: {},
          remoteRef: remoteRef.trim(),
          secretKeys: splitStoreKeys(secretKeysDraft),
          refreshInterval: refresh.trim(),
          readableAsCatalog: readable || undefined,
        })
      } else {
        await api.createConnection({
          name,
          type,
          scope,
          ...(scope === 'group' ? { ownerGroup } : {}),
          ...(scope === 'managed' ? { usableBy } : {}),
          config: configPayload,
          secret: secretPayload,
          ...(scope !== 'personal' ? { refreshInterval: refresh.trim() } : {}),
          readableAsCatalog: readable || undefined,
        })
      }
      onCreated(name)
    } catch (e: unknown) {
      setError(errorMessage(e))
      setSubmitting(false)
    }
  }

  return (
    <DialogFrame
      title="New connection"
      titleId={titleId}
      initialFocus="[data-autofocus]"
      onClose={onClose}
      footer={
        <>
          <Button type="submit" form={formId} disabled={disabled}>
            {submitting ? 'Creating…' : 'Create connection'}
          </Button>
          <Button type="button" variant="raised" onClick={onClose}>Cancel</Button>
        </>
      }
    >
      <form id={formId} className="space-y-5" onSubmit={(event) => void submit(event)}>
        {external ? (
          <p className="text-sm text-text-dim">Group connection, synced from your enterprise's secret store.</p>
        ) : (
          <fieldset>
            <legend className="label mb-2">Scope</legend>
            <div className="space-y-2">
              <ScopeOption
                name={`${prefix}-scope`}
                value="personal"
                label="Personal"
                hint="Only you"
                checked={scope === 'personal'}
                autoFocus
                onChange={() => setScope('personal')}
              />
              <ScopeOption
                name={`${prefix}-scope`}
                value="group"
                label="Group"
                hint="Everyone in a group you belong to"
                checked={scope === 'group'}
                onChange={() => setScope('group')}
              />
              {admin && (
                <ScopeOption
                  name={`${prefix}-scope`}
                  value="managed"
                  label="Managed"
                  hint="Platform services only. Administrators only."
                  checked={scope === 'managed'}
                  onChange={() => setScope('managed')}
                />
              )}
            </div>
          </fieldset>
        )}

        {scope === 'group' && (
          <div className="space-y-2">
            {groups.length === 0 ? (
              <p className="text-sm text-bad">You are not a member of any group.</p>
            ) : (
              <label htmlFor={`${prefix}-owner`} className="block">
                <span className="label block mb-1.5">Owner group</span>
                <NativeSelect
                  id={`${prefix}-owner`}
                  className="w-full"
                  value={ownerGroup}
                  onChange={(event) => setOwnerGroup(event.target.value)}
                >
                  {groups.map((group) => <NativeSelectOption key={group} value={group}>{group}</NativeSelectOption>)}
                </NativeSelect>
              </label>
            )}
          </div>
        )}

        {scope === 'managed' && (
          <div className="space-y-2">
            <label htmlFor={`${prefix}-usable`} className="block">
              <span className="label block mb-1.5">Used by</span>
              <div className="flex flex-wrap gap-2">
                <input
                  id={`${prefix}-usable`}
                  className="input min-w-40 flex-1"
                  value={usableInput}
                  placeholder="Group name"
                  autoComplete="off"
                  spellCheck={false}
                  onChange={(event) => { setUsableInput(event.target.value); setUsableError(null) }}
                  onKeyDown={(event) => {
                    if (event.key === 'Enter') {
                      event.preventDefault()
                      addGroup()
                    }
                  }}
                />
                <Button type="button" variant="raised" onClick={addGroup}>Add group</Button>
              </div>
            </label>
            <p className="text-xs text-text-mute">Type a group name and press Enter. At least one.</p>
            {usableBy.length > 0 && (
              <ul className="flex flex-wrap gap-2" aria-label="Groups that may use the connection">
                {usableBy.map((group) => (
                  <li key={group} className="badge border-border bg-bg-soft text-text-dim">
                    <span className="font-mono">{group}</span>
                    <button
                      type="button"
                      aria-label={`Remove ${group}`}
                      onClick={() => setUsableBy(usableBy.filter((g) => g !== group))}
                      className="ml-1"
                    >
                      ×
                    </button>
                  </li>
                ))}
              </ul>
            )}
            {usableError && <p className="text-xs text-bad" role="alert">{usableError}</p>}
          </div>
        )}

        <div className="grid gap-4 sm:grid-cols-2">
          <div>
            <label htmlFor={`${prefix}-type`} className="block">
              <span className="label block mb-1.5">Type</span>
              <NativeSelect
                id={`${prefix}-type`}
                className="w-full"
                value={type}
                aria-describedby={generic ? `${prefix}-type-hint` : undefined}
                onChange={(event) => changeType(event.target.value)}
              >
                {Object.entries(CONNECTION_TYPES).map(([id, typeSpec]) => (
                  <NativeSelectOption key={id} value={id}>{typeSpec.label}</NativeSelectOption>
                ))}
              </NativeSelect>
            </label>
            {generic && (
              <p id={`${prefix}-type-hint`} className="mt-1 text-xs text-text-mute">{GENERIC_HINT}</p>
            )}
          </div>

          <div>
            <label htmlFor={`${prefix}-name`} className="block">
              <span className="label block mb-1.5">Name</span>
              <input
                id={`${prefix}-name`}
                className="input font-mono"
                value={name}
                autoComplete="off"
                spellCheck={false}
                aria-describedby={`${prefix}-name-hint`}
                onChange={(event) => setName(event.target.value)}
                onBlur={() => setNameTouched(true)}
              />
            </label>
            <p id={`${prefix}-name-hint`} className="mt-1 text-xs text-text-mute">{NAME_RULE}</p>
            {nameTouched && !NAME_RE.test(name) && (
              <p className="mt-1 text-xs text-bad">Use {NAME_RULE}</p>
            )}
          </div>
        </div>

        {generic ? (
          <>
            <fieldset>
              <legend className="label mb-2">Settings</legend>
              <GenericRows rows={genericConfig} onChange={setGenericConfig} />
            </fieldset>
            {!external && (
              <fieldset>
                <legend className="label mb-2">Secret fields</legend>
                <GenericRows rows={genericSecrets} onChange={setGenericSecrets} secret />
              </fieldset>
            )}
          </>
        ) : (
          <>
            {spec && spec.config.length > 0 && (
              <fieldset className="space-y-3">
                <legend className="label mb-2">Settings</legend>
                {spec.config.map((field) => (
                  <FieldInput
                    key={field.name}
                    id={`${prefix}-config-${field.name}`}
                    field={field}
                    value={config[field.name] ?? ''}
                    onChange={(value) => setConfig((current) => ({ ...current, [field.name]: value }))}
                  />
                ))}
              </fieldset>
            )}

            {spec && spec.variants.length > 1 && (
              <fieldset>
                <legend className="label mb-2">Credentials</legend>
                <div className="flex flex-wrap gap-x-5 gap-y-2">
                  {spec.variants.map((option) => (
                    <label key={option.id} className="flex items-center gap-2 text-sm">
                      <input
                        type="radio"
                        name={`${prefix}-variant`}
                        value={option.id}
                        checked={variant?.id === option.id}
                        onChange={() => { setVariantId(option.id); setSecrets({}) }}
                      />
                      {option.label}
                    </label>
                  ))}
                </div>
              </fieldset>
            )}

            {variant && !external && (
              <fieldset className="space-y-3">
                <legend className="label mb-2">Secret fields</legend>
                {variant.secret.map((field) => (
                  <FieldInput
                    key={field.name}
                    id={`${prefix}-secret-${field.name}`}
                    field={field}
                    value={secrets[field.name] ?? ''}
                    secret
                    onChange={(value) => setSecrets((current) => ({ ...current, [field.name]: value }))}
                  />
                ))}
              </fieldset>
            )}
          </>
        )}

        {showReadable && (
          <div className="space-y-1">
            <label className="flex items-center gap-2 text-sm">
              <input
                type="checkbox"
                checked={readable}
                onChange={(event) => setReadable(event.target.checked)}
              />
              Readable from SQL
            </label>
            <p className="text-xs text-text-mute">Admins only: adds src_&lt;name&gt; for this group and restarts running queries</p>
          </div>
        )}

        {external && (
          <fieldset className="space-y-3">
            <legend className="label mb-2">Store entry</legend>
            <label htmlFor={`${prefix}-remote-ref`} className="block">
              <span className="label block mb-1.5">Path in the store</span>
              <input
                id={`${prefix}-remote-ref`}
                className="input font-mono"
                value={remoteRef}
                placeholder="apps/shop/db"
                autoComplete="off"
                spellCheck={false}
                onChange={(event) => setRemoteRef(event.target.value)}
              />
            </label>
            <label htmlFor={`${prefix}-secret-keys`} className="block">
              <span className="label block mb-1.5">Field names in the store</span>
              <input
                id={`${prefix}-secret-keys`}
                className="input font-mono"
                value={secretKeysDraft}
                autoComplete="off"
                spellCheck={false}
                aria-describedby={`${prefix}-secret-keys-hint`}
                onChange={(event) => setSecretKeysDraft(event.target.value)}
              />
            </label>
            <p id={`${prefix}-secret-keys-hint`} className="text-xs text-text-mute">
              The store entry must carry these property names.
            </p>
          </fieldset>
        )}

        {scope !== 'personal' && (
          <details className="rounded-[10px] border border-border/70 px-3 py-2">
            <summary className="cursor-pointer text-sm">Advanced</summary>
            <div className="mt-3">
              <label htmlFor={`${prefix}-refresh`} className="block">
                <span className="label block mb-1.5">Refresh interval</span>
                <input
                  id={`${prefix}-refresh`}
                  className="input"
                  value={refresh}
                  autoComplete="off"
                  spellCheck={false}
                  aria-describedby={`${prefix}-refresh-hint`}
                  onChange={(event) => setRefresh(event.target.value)}
                  onBlur={() => setRefreshTouched(true)}
                />
              </label>
              <p id={`${prefix}-refresh-hint`} className="mt-1 text-xs text-text-mute">1m to 24h</p>
              {refreshTouched && !refreshOk(refresh) && (
                <p className="mt-1 text-xs text-bad">Use a number and m or h, for example 15m.</p>
              )}
            </div>
          </details>
        )}

        {error && (
          <div role="alert" className="rounded-[10px] border border-bad/40 bg-bad/10 p-3 text-sm text-bad break-words">
            {error}
          </div>
        )}
      </form>
    </DialogFrame>
  )
}

// ---------------------------------------------------------------------------
// Rotate
// ---------------------------------------------------------------------------

export function RotateConnectionDialog({
  connection,
  onClose,
  onRotated,
}: {
  connection: Connection
  onClose: () => void
  onRotated: (name: string) => void
}) {
  const prefix = useId()
  const titleId = `${prefix}-title`
  const formId = `${prefix}-form`
  const keys = connection.secretKeys
  const managed = connection.scope === 'managed'
  const [secret, setSecret] = useState<Record<string, string>>(() =>
    Object.fromEntries(keys.map((key) => [key, ''])),
  )
  const [submitting, setSubmitting] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const filled = keys.filter((key) => (secret[key] ?? '') !== '')
  const disabled = submitting || keys.length === 0 || (managed ? filled.length !== keys.length : filled.length === 0)

  async function submit(event: FormEvent) {
    event.preventDefault()
    if (disabled) return
    setSubmitting(true)
    setError(null)
    const patch: Record<string, string> = {}
    for (const key of filled) patch[key] = secret[key]
    try {
      await api.rotateConnection(connectionPath(connection, true), patch)
      onRotated(connection.name)
    } catch (e: unknown) {
      setError(errorMessage(e))
      setSubmitting(false)
    }
  }

  return (
    <DialogFrame
      title={`Rotate ${connection.name}`}
      titleId={titleId}
      initialFocus="[data-autofocus]"
      onClose={onClose}
      footer={
        <>
          <Button type="submit" form={formId} disabled={disabled}>
            {submitting ? 'Rotating…' : 'Rotate connection'}
          </Button>
          <Button type="button" variant="raised" onClick={onClose} data-autofocus={keys.length === 0 ? '' : undefined}>
            Cancel
          </Button>
        </>
      }
    >
      <form id={formId} className="space-y-4" onSubmit={(event) => void submit(event)}>
        {managed && (
          <p className="text-sm text-text-dim">A managed connection cannot be read back, so enter every field.</p>
        )}
        {keys.length === 0 ? (
          <p className="text-sm text-text-mute">This connection has no secret fields to rotate.</p>
        ) : (
          <>
            {!managed && <p className="text-sm text-text-mute">Enter the new value of at least one field.</p>}
            {keys.map((key, index) => (
              <label key={key} htmlFor={`${prefix}-${key}`} className="block">
                <span className="block mb-1.5 text-xs font-mono text-text-mute">{key}</span>
                <input
                  id={`${prefix}-${key}`}
                  type="password"
                  className="input"
                  autoComplete="new-password"
                  spellCheck={false}
                  data-autofocus={index === 0 ? '' : undefined}
                  value={secret[key] ?? ''}
                  onChange={(event) => setSecret((current) => ({ ...current, [key]: event.target.value }))}
                />
              </label>
            ))}
          </>
        )}
        {error && (
          <div role="alert" className="rounded-[10px] border border-bad/40 bg-bad/10 p-3 text-sm text-bad break-words">
            {error}
          </div>
        )}
      </form>
    </DialogFrame>
  )
}

// ---------------------------------------------------------------------------
// Delete
// ---------------------------------------------------------------------------

export function DeleteConnectionDialog({
  connection,
  onClose,
  onDeleted,
}: {
  connection: Connection
  onClose: () => void
  onDeleted: (name: string) => void
}) {
  const prefix = useId()
  const titleId = `${prefix}-title`
  const [submitting, setSubmitting] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const confirm = useConfirmName(connection.name)

  // Only notebooks consume a connection today (no pipeline, SQL or catalog does — the page copy
  // says so). A managed connection has no consumer at all yet, so deleting one breaks nothing today.
  const consequence = connection.scope === 'managed'
    ? 'No platform service uses connections yet, so nothing breaks today.'
    : 'Notebooks that use it will fail.'
  // The administrator's incident case (#204): say plainly that this row belongs to someone else.
  const otherGroup = connection.scope === 'group' && connection.member === false

  async function remove() {
    if (submitting) return
    setSubmitting(true)
    setError(null)
    try {
      await api.deleteConnection(connectionPath(connection))
      onDeleted(connection.name)
    } catch (e: unknown) {
      setError(errorMessage(e))
      setSubmitting(false)
    }
  }

  return (
    <DialogFrame
      title={`Delete ${connection.name}?`}
      titleId={titleId}
      initialFocus="[data-autofocus]"
      onClose={onClose}
      footer={
        <>
          <Button type="button" variant="destructive" disabled={submitting || !confirm.ok} onClick={() => void remove()}>
            {submitting ? 'Deleting…' : 'Delete connection'}
          </Button>
          <Button type="button" variant="raised" onClick={onClose} data-autofocus>Cancel</Button>
        </>
      }
    >
      <div className="space-y-2">
        {otherGroup && (
          <p className="text-sm text-text-dim">You are deleting a connection of a group you are not in.</p>
        )}
        <p className="text-sm text-text-dim">{consequence}</p>
      </div>
      {confirm.needed && <ConfirmNameField name={connection.name} typed={confirm.typed} setTyped={confirm.setTyped} />}
      {error && (
        <div role="alert" className="mt-3 rounded-[10px] border border-bad/40 bg-bad/10 p-3 text-sm text-bad break-words">
          {error}
        </div>
      )}
    </DialogFrame>
  )
}

// ---------------------------------------------------------------------------
// Break-glass read
// ---------------------------------------------------------------------------

/** How long a revealed credential stays on screen; the notice's token lives that long. */
const BREAK_GLASS_TTL_MS = 60_000
/** The countdown moves every ten seconds, not every second: a timer does not need to chatter. */
const BREAK_GLASS_TICK_MS = 10_000
/** A tab hidden for longer than this has been away: close and forget the answer. */
const BREAK_GLASS_HIDDEN_MS = 10_000
const BREAK_GLASS_MIN_REASON = 20
const BREAK_GLASS_MAX_REASON = 500
/** Eight dots whatever the value's length: a mask must not leak how long the value is. */
const MASK = '••••••••'
const COPY_FAILED = 'Copy failed: select the value and copy it'

/**
 * The emergency read of a group connection: a reason first, then the fields once, for
 * sixty seconds.
 *
 * The answer lives in this component's `answer` state and nowhere else: not in
 * react-query (the request is a plain function, not a query or mutation), not in a URL,
 * storage or the clipboard except when the person presses Copy. Closing, Escape, the
 * tab being hidden for ten seconds, leaving the page (which unmounts this component)
 * and the sixty-second expiry all drop that state and read the list again.
 */
export function BreakGlassDialog({
  connection,
  onClose,
}: {
  connection: Connection
  onClose: () => void
}) {
  const prefix = useId()
  const titleId = `${prefix}-title`
  const formId = `${prefix}-form`
  const reasonId = `${prefix}-reason`
  const hintId = `${prefix}-hint`
  const countId = `${prefix}-count`
  const [reason, setReason] = useState('')
  const [submitting, setSubmitting] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [answer, setAnswer] = useState<BreakGlassAnswer | null>(null)
  const [shown, setShown] = useState<Record<string, boolean>>({})
  const [copyError, setCopyError] = useState<string | null>(null)
  const [remaining, setRemaining] = useState(BREAK_GLASS_TTL_MS / 1000)
  const [closed, setClosed] = useState(false)

  /** Drop the only copy the page holds, close the dialog and let the page read the list. */
  function dropAndClose() {
    setAnswer(null)
    setShown({})
    setCopyError(null)
    setClosed(true)
    onClose()
  }
  // The timers are set up once per answer; a ref keeps them from restarting when the
  // page re-renders and hands down a new `onClose` identity.
  const close = useRef(dropAndClose)
  close.current = dropAndClose

  // The answer's time-to-live: the dialog closes itself after sixty seconds.
  useEffect(() => {
    if (!answer) return
    const closeAt = Date.now() + BREAK_GLASS_TTL_MS
    const update = () => setRemaining(Math.max(0, Math.ceil((closeAt - Date.now()) / 1000)))
    update()
    const tick = window.setInterval(update, BREAK_GLASS_TICK_MS)
    const expire = window.setTimeout(() => close.current(), BREAK_GLASS_TTL_MS)
    return () => {
      window.clearInterval(tick)
      window.clearTimeout(expire)
    }
  }, [answer])

  // A tab that was hidden for more than ten seconds is a person who walked away.
  useEffect(() => {
    if (!answer) return
    let hiddenAt: number | null = null
    const onVisibility = () => {
      if (document.hidden) {
        hiddenAt = Date.now()
        return
      }
      if (hiddenAt !== null && Date.now() - hiddenAt > BREAK_GLASS_HIDDEN_MS) close.current()
      hiddenAt = null
    }
    document.addEventListener('visibilitychange', onVisibility)
    return () => document.removeEventListener('visibilitychange', onVisibility)
  }, [answer])

  const trimmed = reason.trim()
  // Count characters the way the backend does (Unicode scalar values), not UTF-16 code units.
  const tooShort = Array.from(trimmed).length < BREAK_GLASS_MIN_REASON

  async function submit(event: FormEvent) {
    event.preventDefault()
    if (submitting || tooShort) return
    setSubmitting(true)
    setError(null)
    try {
      const result = await api.breakGlassRead(connection.ownerGroup ?? '', connection.name, trimmed)
      setShown({})
      setCopyError(null)
      setAnswer(result)
      setSubmitting(false)
    } catch (e: unknown) {
      setError(e instanceof ApiError && e.status === 429
        ? 'Too many break-glass reads. Wait ten minutes.'
        : errorMessage(e))
      setSubmitting(false)
    }
  }

  async function copy(value: string) {
    setCopyError(null)
    try {
      if (!navigator.clipboard) throw new Error('no clipboard')
      await navigator.clipboard.writeText(value)
    } catch {
      setCopyError(COPY_FAILED)
    }
  }

  const fields = answer ? Object.entries(answer.fields) : []

  return (
    <DialogFrame
      title={answer ? `Credential ${connection.name}` : `Read ${connection.name} as admin (logged)`}
      titleId={titleId}
      initialFocus="[data-autofocus]"
      open={!closed}
      onClose={dropAndClose}
      footer={answer ? (
        <Button type="button" autoFocus onClick={dropAndClose}>Close</Button>
      ) : (
        <>
          <Button type="submit" form={formId} disabled={submitting || tooShort}>
            {submitting ? 'Reading…' : 'Read the credential'}
          </Button>
          <Button type="button" variant="raised" onClick={dropAndClose}>Cancel</Button>
        </>
      )}
    >
      {answer ? (
        <div className="space-y-4">
          <ul className="space-y-3">
            {fields.map(([key, value]) => (
              <li key={key} className="rounded-[10px] border border-border/70 p-3">
                <div className="flex flex-wrap items-center gap-2">
                  <span className="font-mono text-xs text-text-mute break-all">{key}</span>
                  <div className="ml-auto flex gap-2">
                    <Button
                      type="button"
                      variant="raised"
                      className="py-1 px-2 text-xs"
                      aria-pressed={!!shown[key]}
                      onClick={() => setShown((current) => ({ ...current, [key]: !current[key] }))}
                    >
                      {shown[key] ? 'Hide' : 'Show'}
                    </Button>
                    <Button
                      type="button"
                      variant="raised"
                      className="py-1 px-2 text-xs"
                      onClick={() => void copy(value)}
                    >
                      Copy
                    </Button>
                  </div>
                </div>
                <div className="mt-2 font-mono text-sm break-all">
                  {shown[key]
                    ? <span>{value}</span>
                    : <><span aria-hidden="true">{MASK}</span><span className="sr-only">Hidden</span></>}
                </div>
              </li>
            ))}
          </ul>
          <p className="text-sm text-text-dim">
            Shown once. This window closes itself in 60 seconds.{' '}
            <span role="timer">Closes in {remaining} seconds.</span>
          </p>
          {copyError && (
            <div role="alert" className="rounded-[10px] border border-bad/40 bg-bad/10 p-3 text-sm text-bad break-words">
              {copyError}
            </div>
          )}
        </div>
      ) : (
        <form id={formId} className="space-y-4" onSubmit={(event) => void submit(event)}>
          <ul className="list-disc space-y-1 pl-5 text-sm text-text-dim">
            <li>
              The group <span className="font-mono break-all">{connection.ownerGroup ?? ''}</span> is
              told that you read this credential, with your reason.
            </li>
            <li>The read is recorded in the audit log.</li>
            <li>Rotate the credential afterwards.</li>
          </ul>
          <div>
            <label htmlFor={reasonId} className="block">
              <span className="label block mb-1.5">Reason</span>
              <textarea
                id={reasonId}
                className="input"
                rows={3}
                maxLength={BREAK_GLASS_MAX_REASON}
                value={reason}
                data-autofocus
                aria-describedby={`${hintId} ${countId}`}
                onChange={(event) => setReason(event.target.value)}
              />
            </label>
            <div className="mt-1 flex flex-wrap items-start justify-between gap-2">
              <p id={hintId} className="text-xs text-text-mute">At least 20 characters. The group will see this.</p>
              <p id={countId} className="text-xs text-text-mute">{reason.length} / {BREAK_GLASS_MAX_REASON}</p>
            </div>
          </div>
          {error && (
            <div role="alert" className="rounded-[10px] border border-bad/40 bg-bad/10 p-3 text-sm text-bad break-words">
              {error}
            </div>
          )}
        </form>
      )}
    </DialogFrame>
  )
}
