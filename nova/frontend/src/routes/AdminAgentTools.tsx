import { useEffect, useMemo, useState } from 'react'
import { Link } from 'react-router-dom'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { toast } from 'sonner'
import {
  api,
  type AgentToolEntry,
  type AgentToolsResponse,
  type UpdateAgentToolsRequest,
  type WebFetchMode,
} from '../api'
import ErrorBox from '../components/ErrorBox'
import { formatDurationMs, formatTime, relativeTime } from '../format'
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardFooter, CardHeader, CardTitle } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import { Switch } from '@/components/ui/switch'
import {
  Table,
  TableBody,
  TableCaption,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'
import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group'

// The administrator's view of the platform-wide Agent tool policy (#4139–#4141). The
// backend owns validation; this page keeps a draft so a save replaces the whole policy in
// one PUT, and every enabled switch is derived from that draft so the table and the
// web_fetch policy can never disagree.

type Draft = {
  disabledTools: string[]
  mode: WebFetchMode
  domains: string[]
}

const MODE_LABELS: Record<WebFetchMode, string> = {
  off: 'Off',
  allowlist: 'Allowlist',
  public_https: 'Public HTTPS',
}

/** The built-in allowlist from the backend (nova/backend/src/agent_tools.rs). */
const DEFAULT_DOMAINS = [
  'stardelt.io',
  'docs.python.org',
  'pypi.org',
  'trino.io',
  'iceberg.apache.org',
  'github.com',
  'raw.githubusercontent.com',
  'kaggle.com',
]

const PRESETS: { label: string; domains: string[] }[] = [
  { label: 'Default', domains: DEFAULT_DOMAINS },
  { label: 'Docs only', domains: ['stardelt.io', 'docs.python.org', 'trino.io', 'iceberg.apache.org'] },
  { label: 'Data & ML', domains: ['pypi.org', 'github.com', 'raw.githubusercontent.com', 'kaggle.com'] },
  { label: 'Clear', domains: [] },
]

/** The same rules the backend applies to a bare hostname (agent_tools.rs). */
function normalizeDomain(raw: string): { ok: true; value: string } | { ok: false; error: string } {
  const value = raw.trim().toLowerCase()
  if (!value) return { ok: false, error: 'Enter a domain.' }
  if (value.length > 253) return { ok: false, error: 'A domain may be at most 253 characters.' }
  if (/:\/\/|[/:*\s]/.test(value)) {
    return { ok: false, error: 'Give a bare hostname without scheme, path, port or wildcard.' }
  }
  if (value === 'localhost' || ['.local', '.internal', '.svc', '.cluster.local'].some((s) => value.endsWith(s))) {
    return { ok: false, error: 'Internal hostnames are not allowed.' }
  }
  if (!value.includes('.')) return { ok: false, error: 'A domain must contain a dot.' }
  for (const label of value.split('.')) {
    if (!label || label.length > 63) return { ok: false, error: 'Every part must be 1 to 63 characters.' }
    if (!/^[a-z0-9-]+$/.test(label)) {
      return { ok: false, error: "A hostname may only contain letters, digits, '-' and '.'." }
    }
    if (label.startsWith('-') || label.endsWith('-')) {
      return { ok: false, error: 'A part must start and end with a letter or digit.' }
    }
  }
  if (/^\d+$/.test(value.split('.').at(-1) ?? '') && value.split('.').every((p) => /^\d+$/.test(p))) {
    return { ok: false, error: 'IP addresses are not allowed.' }
  }
  return { ok: true, value }
}

function draftFrom(data: AgentToolsResponse): Draft {
  return {
    disabledTools: data.policy.disabledTools.filter((name) => name !== 'web_fetch'),
    mode: data.policy.webFetch.mode,
    domains: [...data.policy.webFetch.domains],
  }
}

function toolEnabled(tool: AgentToolEntry, draft: Draft): boolean {
  if (tool.locked) return true
  if (tool.name === 'web_fetch') return draft.mode !== 'off'
  return !draft.disabledTools.includes(tool.name)
}

export default function AdminAgentTools() {
  const queryClient = useQueryClient()
  const policy = useQuery({
    queryKey: ['admin-agent-tools'],
    queryFn: api.adminAgentTools,
  })
  const [draft, setDraft] = useState<Draft | null>(null)
  const [filter, setFilter] = useState('')
  const [domainInput, setDomainInput] = useState('')
  const [domainError, setDomainError] = useState<string | null>(null)

  useEffect(() => {
    if (policy.data) setDraft(draftFrom(policy.data))
  }, [policy.data])

  const save = useMutation({
    mutationFn: (body: UpdateAgentToolsRequest) => api.saveAdminAgentTools(body),
    onSuccess: (answer) => {
      queryClient.setQueryData(['admin-agent-tools'], answer)
      setDraft(draftFrom(answer))
      toast.success('Saved')
    },
  })

  const calls = useQuery({
    queryKey: ['mcp-audit', 'web_fetch', 25],
    queryFn: () => api.mcpAudit({ tool: 'web_fetch', limit: 25 }),
  })

  const data = policy.data
  const saved = useMemo(() => (data ? draftFrom(data) : null), [data])
  const dirty = draft !== null && saved !== null && JSON.stringify(draft) !== JSON.stringify(saved)

  const tools = data?.tools ?? []
  const shownTools = useMemo(() => {
    const q = filter.trim().toLowerCase()
    if (!q) return tools
    return tools.filter(
      (tool) =>
        tool.name.toLowerCase().includes(q) ||
        tool.class.toLowerCase().includes(q) ||
        tool.description.toLowerCase().includes(q),
    )
  }, [tools, filter])

  const enabledCount = draft ? tools.filter((tool) => toolEnabled(tool, draft)).length : 0

  function setMode(mode: WebFetchMode) {
    setDraft((current) => (current ? { ...current, mode } : current))
  }

  function toggleTool(tool: AgentToolEntry, enabled: boolean) {
    if (tool.locked) return
    setDraft((current) => {
      if (!current) return current
      if (tool.name === 'web_fetch') {
        const mode: WebFetchMode = enabled
          ? (current.mode === 'off' ? 'allowlist' : current.mode)
          : 'off'
        return { ...current, mode }
      }
      const disabled = new Set(current.disabledTools)
      if (enabled) disabled.delete(tool.name)
      else disabled.add(tool.name)
      return { ...current, disabledTools: [...disabled] }
    })
  }

  function addDomain() {
    const result = normalizeDomain(domainInput)
    if (!result.ok) {
      setDomainError(result.error)
      return
    }
    if (draft?.domains.includes(result.value)) {
      setDomainError('That domain is already on the list.')
      return
    }
    setDraft((current) => (current ? { ...current, domains: [...current.domains, result.value] } : current))
    setDomainInput('')
    setDomainError(null)
  }

  function removeDomain(domain: string) {
    setDraft((current) =>
      current ? { ...current, domains: current.domains.filter((item) => item !== domain) } : current,
    )
  }

  function applyPreset(domains: string[]) {
    setDraft((current) => (current ? { ...current, domains: [...domains] } : current))
    setDomainError(null)
  }

  function reset() {
    if (!data) return
    setDraft(draftFrom(data))
    setDomainInput('')
    setDomainError(null)
    save.reset()
  }

  function saveChanges() {
    if (!draft) return
    save.mutate({
      disabledTools: draft.disabledTools,
      webFetch: { mode: draft.mode, domains: draft.domains },
    })
  }

  const callRows = calls.data?.calls ?? []

  return (
    <div className="max-w-6xl space-y-5">
      <header>
        <h1 className="text-2xl font-bold tracking-tight">Agent tools</h1>
        <p className="mt-1 text-sm text-text-dim">
          Platform-wide policy for the hosted MCP endpoint, the inline Agent, and managed agent
          pods via <code className="font-mono text-xs">harness_config</code>.
        </p>
        {data && (
          <p className="mt-1 text-xs text-text-mute">
            {data.updatedAt != null
              ? `Last saved by ${data.updatedBy ?? 'an administrator'} · ${relativeTime(data.updatedAt)}`
              : 'Built-in defaults apply; no policy has been saved yet.'}
          </p>
        )}
      </header>

      {policy.isLoading && <p className="text-sm text-text-mute">Loading…</p>}
      {policy.isError && <ErrorBox error={policy.error} onRetry={() => void policy.refetch()} />}

      {data && draft && (
        <>
          <Card>
            <CardHeader>
              <CardTitle>
                <h2 className="text-base font-medium">Web fetch</h2>
              </CardTitle>
            </CardHeader>
            <CardContent>
              <div className="space-y-2">
                <Label id="web-fetch-mode-label">Mode</Label>
                <ToggleGroup
                  value={[draft.mode]}
                  onValueChange={(values) => {
                    const next = values[0]
                    if (next === 'off' || next === 'allowlist' || next === 'public_https') setMode(next)
                  }}
                  aria-labelledby="web-fetch-mode-label"
                >
                  {(['off', 'allowlist', 'public_https'] as const).map((mode) => (
                    <ToggleGroupItem key={mode} value={mode} variant="outline">
                      {MODE_LABELS[mode]}
                    </ToggleGroupItem>
                  ))}
                </ToggleGroup>
              </div>

              {draft.mode === 'public_https' && (
                <Alert>
                  <AlertTitle>Public HTTPS</AlertTitle>
                  <AlertDescription>
                    Any public HTTPS hostname may be fetched. Internal names and private language
                    remain blocked, but the allowlist no longer limits where the Agent reads from.
                  </AlertDescription>
                </Alert>
              )}

              {draft.mode === 'allowlist' && (
                <div className="space-y-4">
                  <div>
                    <p className="mb-1.5 text-sm font-medium">Allowed domains</p>
                    {draft.domains.length === 0 ? (
                      <p className="text-sm text-text-mute">
                        No domains are allowed. Add one below or choose a preset.
                      </p>
                    ) : (
                      <ul className="flex flex-wrap gap-2" aria-label="Allowed domains">
                        {draft.domains.map((domain) => (
                          <li key={domain}>
                            <Badge variant="outline" className="h-6 gap-1 font-mono text-xs">
                              {domain}
                              <Button
                                type="button"
                                variant="ghost"
                                size="icon-xs"
                                aria-label={`Remove ${domain}`}
                                onClick={() => removeDomain(domain)}
                              >
                                ×
                              </Button>
                            </Badge>
                          </li>
                        ))}
                      </ul>
                    )}
                  </div>

                  <div>
                    <Label htmlFor="agent-tools-domain" className="mb-1.5 block">
                      Add a domain
                    </Label>
                    <div className="flex flex-wrap items-start gap-2">
                      <div className="min-w-56 flex-1">
                        <Input
                          id="agent-tools-domain"
                          value={domainInput}
                          autoComplete="off"
                          spellCheck={false}
                          placeholder="docs.example.com"
                          aria-invalid={domainError ? true : undefined}
                          aria-describedby={domainError ? 'agent-tools-domain-error' : undefined}
                          onChange={(event) => {
                            setDomainInput(event.target.value)
                            if (domainError) setDomainError(null)
                          }}
                          onKeyDown={(event) => {
                            if (event.key === 'Enter') {
                              event.preventDefault()
                              addDomain()
                            }
                          }}
                        />
                        {domainError && (
                          <p id="agent-tools-domain-error" className="mt-1 text-xs text-bad">
                            {domainError}
                          </p>
                        )}
                      </div>
                      <Button type="button" variant="outline" onClick={addDomain}>
                        Add domain
                      </Button>
                    </div>
                  </div>

                  <div>
                    <p className="mb-1.5 text-sm font-medium">Presets</p>
                    <div className="flex flex-wrap gap-2">
                      {PRESETS.map((preset) => (
                        <Button
                          key={preset.label}
                          type="button"
                          variant="raised"
                          size="sm"
                          onClick={() => applyPreset(preset.domains)}
                        >
                          {preset.label}
                        </Button>
                      ))}
                    </div>
                  </div>
                </div>
              )}
            </CardContent>
          </Card>

          <Card>
            <CardHeader>
              <CardTitle>
                <h2 className="text-base font-medium">Platform MCP tools</h2>
              </CardTitle>
              <p className="text-sm text-text-dim" role="status">
                {enabledCount} of {tools.length} tools enabled
              </p>
            </CardHeader>
            <CardContent>
              <div>
                <Label htmlFor="agent-tools-filter" className="mb-1.5 block">
                  Filter tools
                </Label>
                <Input
                  id="agent-tools-filter"
                  type="search"
                  className="max-w-sm"
                  placeholder="Name, class or description"
                  value={filter}
                  autoComplete="off"
                  spellCheck={false}
                  onChange={(event) => setFilter(event.target.value)}
                />
              </div>
              <Table>
                <TableCaption className="sr-only">Managed MCP tools and their enabled state</TableCaption>
                <TableHeader>
                  <TableRow>
                    <TableHead scope="col">Tool</TableHead>
                    <TableHead scope="col">Class</TableHead>
                    <TableHead scope="col">Description</TableHead>
                    <TableHead scope="col">Enabled</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {shownTools.length === 0 && (
                    <TableRow>
                      <TableCell colSpan={4} className="text-text-mute">
                        No tools match this filter.
                      </TableCell>
                    </TableRow>
                  )}
                  {shownTools.map((tool) => (
                    <TableRow key={tool.name}>
                      <TableCell className="align-top">
                        <div className="flex flex-wrap items-center gap-2">
                          <span className="font-mono text-xs">{tool.name}</span>
                          {tool.name === 'web_fetch' && (
                            <Badge variant="outline">{MODE_LABELS[draft.mode]}</Badge>
                          )}
                        </div>
                      </TableCell>
                      <TableCell className="align-top text-text-dim">{tool.class}</TableCell>
                      <TableCell className="min-w-64 whitespace-normal align-top text-text-dim">
                        {tool.description}
                      </TableCell>
                      <TableCell className="align-top">
                        <Switch
                          checked={toolEnabled(tool, draft)}
                          disabled={tool.locked}
                          aria-label={`Enable ${tool.name}`}
                          onCheckedChange={(checked) => toggleTool(tool, checked)}
                        />
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
              {save.isError && <ErrorBox error={save.error} />}
            </CardContent>
            <CardFooter className="justify-end gap-2 border-t">
              <Button type="button" variant="outline" disabled={!dirty || save.isPending} onClick={reset}>
                Reset
              </Button>
              <Button type="button" disabled={!dirty || save.isPending} onClick={saveChanges}>
                {save.isPending ? 'Saving…' : 'Save changes'}
              </Button>
            </CardFooter>
          </Card>
        </>
      )}

      {data && (
        <Card>
          <CardHeader className="flex flex-wrap items-start justify-between gap-2">
            <CardTitle>
              <h2 className="text-base font-medium">Recent web_fetch calls</h2>
            </CardTitle>
            <Link to="/admin/agent-calls" className="text-sm text-accent hover:underline">
              View all agent calls
            </Link>
          </CardHeader>
          <CardContent>
            {calls.isLoading && <p className="text-sm text-text-mute">Loading…</p>}
            {calls.isError && <ErrorBox error={calls.error} onRetry={() => void calls.refetch()} />}
            {calls.isSuccess && (
              <Table>
                <TableCaption className="sr-only">Recent web_fetch calls, newest first</TableCaption>
                <TableHeader>
                  <TableRow>
                    <TableHead scope="col">When</TableHead>
                    <TableHead scope="col">Person</TableHead>
                    <TableHead scope="col">Client</TableHead>
                    <TableHead scope="col">Target</TableHead>
                    <TableHead scope="col">Status</TableHead>
                    <TableHead scope="col" className="text-right">Duration</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {callRows.length === 0 && (
                    <TableRow>
                      <TableCell colSpan={6} className="text-text-mute">
                        No web_fetch calls yet.
                      </TableCell>
                    </TableRow>
                  )}
                  {callRows.map((call) => (
                    <TableRow key={`${call.atMs}-${call.sub}-${call.tool}-${call.argumentsSha256}`}>
                      <TableCell className="text-text-dim whitespace-nowrap" title={formatTime(call.atMs)}>
                        {relativeTime(call.atMs)}
                      </TableCell>
                      <TableCell className="font-mono text-xs break-words">{call.sub}</TableCell>
                      <TableCell className="text-text-dim break-words">
                        {call.client ?? <span className="text-text-mute">—</span>}
                      </TableCell>
                      <TableCell className="break-words text-text-dim">
                        {call.target ?? <span className="text-text-mute">—</span>}
                      </TableCell>
                      <TableCell className={call.status !== 'ok' ? 'text-bad whitespace-nowrap' : 'whitespace-nowrap'}>
                        {call.status}
                      </TableCell>
                      <TableCell className="text-right text-text-dim whitespace-nowrap">
                        {formatDurationMs(call.durationMs)}
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            )}
          </CardContent>
        </Card>
      )}
    </div>
  )
}
