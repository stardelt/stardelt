/**
 * Pin assets to a question (`@` in the composer, stardelt/stardelt#4217): a Popover with a
 * Command list over the caller's catalogs, table search, pipelines, notebooks and volumes.
 *
 * Every reference is sent as `{ kind, id, label }` on `POST /api/ask` (and its siblings) and
 * Nova validates the caller's read access before it reaches a prompt. The chips above the
 * field show what is pinned and can be removed one by one.
 */
import { useEffect, useMemo, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { api, type ContextKind, type ContextRef } from '../api'
import { useCatalogs } from '../catalogList'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import {
  Command,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
  CommandShortcut,
} from '@/components/ui/command'
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover'
import ErrorBox from './ErrorBox'
import { Icon } from './Icon'

/** The most references one request may carry, as the backend refuses past ten (#4217). */
export const MAX_CONTEXT_REFS = 10

/** The heading and short name for each kind of pinned asset. */
export const CONTEXT_KIND_LABELS: Record<ContextKind, string> = {
  catalog: 'Catalog',
  table: 'Table',
  pipeline: 'Pipeline',
  notebook: 'Notebook',
  volume: 'Volume',
}

type Row = {
  key: string
  kind: ContextKind
  id: string
  label: string
  hint?: string
}

type Group = { label: string; rows: Row[] }

/** Whether `ref` pins the same asset as `row`. */
function sameRef(ref: ContextRef, kind: ContextKind, id: string): boolean {
  return ref.kind === kind && ref.id === id
}

/** The chips of the assets pinned to the next question, right above the field. */
export function ContextChips({ value, onRemove }: {
  value: ContextRef[]
  onRemove: (index: number) => void
}) {
  if (value.length === 0) return null
  return (
    <div
      className="mb-1.5 flex flex-wrap items-center gap-1.5"
      role="group"
      aria-label="Pinned context"
      data-testid="context-chips"
    >
      {value.map((ref, index) => {
        const name = ref.label?.trim() || ref.id
        return (
          <Badge
            key={`${ref.kind}:${ref.id}`}
            variant="secondary"
            className="max-w-full gap-1 pr-0.5"
            data-context-kind={ref.kind}
          >
            <span className="text-text-mute">{CONTEXT_KIND_LABELS[ref.kind]}</span>
            <span className="max-w-64 truncate" title={ref.id}>{name}</span>
            <Button
              type="button"
              variant="ghost"
              size="icon-xs"
              className="size-4 rounded-full p-0 text-text-mute hover:text-text"
              aria-label={`Remove ${name}`}
              onClick={() => onRemove(index)}
            >
              <Icon name="x" className="size-2.5" />
            </Button>
          </Badge>
        )
      })}
    </div>
  )
}

/**
 * The `@` button and its picker. The open state is controlled so the composer can open the
 * same picker when the person types `@` at the start of a word in the field.
 */
export function ContextPicker({ value, onChange, open, onOpenChange }: {
  value: ContextRef[]
  onChange: (refs: ContextRef[]) => void
  open: boolean
  onOpenChange: (open: boolean) => void
}) {
  const [term, setTerm] = useState('')
  // Debounce the table search so each keystroke does not fan out across catalogs.
  const [tableTerm, setTableTerm] = useState('')
  useEffect(() => {
    const wanted = term.trim()
    if (!open || wanted === '') {
      setTableTerm('')
      return
    }
    const timer = setTimeout(() => setTableTerm(wanted), 200)
    return () => clearTimeout(timer)
  }, [term, open])

  useEffect(() => {
    if (!open) setTerm('')
  }, [open])

  const catalogs = useCatalogs({ enabled: open })
  const pipelines = useQuery({
    queryKey: ['pipelines'],
    queryFn: api.pipelines,
    enabled: open,
    staleTime: 30_000,
    retry: false,
  })
  const notebooks = useQuery({
    queryKey: ['notebooks'],
    queryFn: api.notebooks,
    enabled: open,
    staleTime: 30_000,
    retry: false,
  })
  const volumes = useQuery({
    queryKey: ['volumes'],
    queryFn: api.volumes,
    enabled: open,
    staleTime: 30_000,
    retry: false,
  })
  const tables = useQuery({
    queryKey: ['palette-tables', tableTerm],
    queryFn: () => api.searchAllTables(tableTerm, 8),
    enabled: open && tableTerm.length > 0,
    staleTime: 30_000,
    retry: false,
  })

  const groups = useMemo<Group[]>(() => {
    const needle = term.trim().toLowerCase()
    const matches = (text: string) => !needle || text.toLowerCase().includes(needle)
    const found: Group[] = []

    const catalogRows: Row[] = (catalogs.data?.catalogs ?? [])
      .filter(row => matches(row.name))
      .slice(0, 8)
      .map(row => ({
        key: `catalog:${row.name}`,
        kind: 'catalog',
        id: row.name,
        label: row.name,
        hint: row.description ?? undefined,
      }))
    if (catalogRows.length) found.push({ label: 'Catalogs', rows: catalogRows })

    if (tableTerm.length > 0) {
      const tableRows: Row[] = (tables.data?.matches ?? [])
        .slice(0, 8)
        .map(row => {
          const id = `${row.catalog}.${row.namespace}.${row.table}`
          return {
            key: `table:${id}`,
            kind: 'table' as const,
            id,
            label: id,
            hint: row.namespace,
          }
        })
      if (tableRows.length) found.push({ label: 'Tables', rows: tableRows })
    }

    const pipelineRows: Row[] = (pipelines.data?.pipelines ?? [])
      .map(row => {
        const id = `${row.namespace}/${row.name}`
        return {
          key: `pipeline:${id}`,
          kind: 'pipeline' as const,
          id,
          label: id,
          hint: row.paused ? 'Paused' : (row.schedule ?? 'On demand'),
        }
      })
      .filter(row => matches(row.id))
      .slice(0, 8)
    if (pipelineRows.length) found.push({ label: 'Pipelines', rows: pipelineRows })

    const notebookRows: Row[] = (notebooks.data ?? [])
      .map(row => {
        const id = `${row.group}/${row.name}`
        return {
          key: `notebook:${id}`,
          kind: 'notebook' as const,
          id,
          label: id,
        }
      })
      .filter(row => matches(row.id))
      .slice(0, 8)
    if (notebookRows.length) found.push({ label: 'Notebooks', rows: notebookRows })

    const volumeRows: Row[] = (volumes.data ?? [])
      .map(row => ({
        key: `volume:${row.name}`,
        kind: 'volume' as const,
        id: row.name,
        label: row.name,
        hint: row.purpose,
      }))
      .filter(row => matches(row.id))
      .slice(0, 8)
    if (volumeRows.length) found.push({ label: 'Volumes', rows: volumeRows })

    return found
  }, [term, tableTerm, catalogs.data, tables.data, pipelines.data, notebooks.data, volumes.data])

  const total = groups.reduce((count, group) => count + group.rows.length, 0)
  const full = value.length >= MAX_CONTEXT_REFS
  const loading = [catalogs, pipelines, notebooks, volumes].some(list => list.isFetching)
    || (tableTerm.length > 0 && tables.isFetching)
  const failed = [catalogs.error, pipelines.error, notebooks.error, volumes.error, tables.error]
    .find((error): error is Error => error != null)
  function retry() {
    void catalogs.refetch()
    void pipelines.refetch()
    void notebooks.refetch()
    void volumes.refetch()
    if (tableTerm.length > 0) void tables.refetch()
  }

  function choose(row: Row) {
    if (full) return
    if (!value.some(ref => sameRef(ref, row.kind, row.id))) {
      onChange([...value, { kind: row.kind, id: row.id, label: row.label }])
    }
    setTerm('')
    onOpenChange(false)
  }

  return (
    <Popover open={open} onOpenChange={onOpenChange}>
      <PopoverTrigger
        render={
          <Button
            type="button"
            variant="raised"
            size="xs"
            aria-label="Pin context"
            aria-expanded={open}
            title="Pin a table, catalog, pipeline, notebook or volume"
          />
        }
      >@</PopoverTrigger>
      <PopoverContent align="start" side="top" className="w-80 p-0 sm:w-96" data-testid="context-picker">
        <Command shouldFilter={false} aria-label="Pin context">
          <CommandInput
            aria-label="Search context to pin"
            placeholder="Pin a table, catalog, pipeline, notebook or volume…"
            value={term}
            onValueChange={setTerm}
            autoFocus
          />
          <CommandList>
            {total === 0 && loading && <CommandEmpty>Loading assets…</CommandEmpty>}
            {total === 0 && !loading && failed && (
              <div className="p-2">
                <ErrorBox error={failed} onRetry={retry} message="Could not load assets to pin." />
              </div>
            )}
            {total === 0 && !loading && !failed && (
              <CommandEmpty>
                {term.trim() ? `Nothing matches “${term.trim()}”.` : 'Nothing to pin yet.'}
              </CommandEmpty>
            )}
            {groups.map(group => (
              <CommandGroup key={group.label} heading={group.label}>
                {group.rows.map(row => {
                  const pinned = value.some(ref => sameRef(ref, row.kind, row.id))
                  return (
                    <CommandItem
                      key={row.key}
                      value={row.key}
                      disabled={full || pinned}
                      onSelect={() => choose(row)}
                    >
                      <Icon
                        name={row.kind === 'table' ? 'table' : row.kind === 'notebook' ? 'notebook' : row.kind === 'volume' ? 'volume' : row.kind === 'pipeline' ? 'play' : 'database'}
                        className="size-4 shrink-0"
                      />
                      <span className="truncate" title={row.label}>{row.label}</span>
                      <CommandShortcut>{pinned ? 'Pinned' : row.hint}</CommandShortcut>
                    </CommandItem>
                  )
                })}
              </CommandGroup>
            ))}
          </CommandList>
        </Command>
        {full && (
          <p className="border-t border-border px-3 py-2 text-xs text-text-mute" role="status">
            At most {MAX_CONTEXT_REFS} assets can be pinned.
          </p>
        )}
      </PopoverContent>
    </Popover>
  )
}
