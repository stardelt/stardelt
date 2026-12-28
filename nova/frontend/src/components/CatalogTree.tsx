import { useEffect, useMemo, useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { useSearchParams } from 'react-router-dom'
import {
  ApiError,
  api,
  type Catalog,
  type NamespaceList,
  type TableIdentifier,
  type TableList,
} from '../api'
import { recall, remember } from '../catalogCache'
import ErrorBox from './ErrorBox'
import ExternalBadge from './ExternalBadge'
import LayerBadge from './LayerBadge'
import ObjectIcon from './ObjectIcon'

export type CatalogTreeSelection = { ns: string; tbl: string; kind?: 'table' | 'view' }

/** A 403 says no: the person's grants do not change by asking again. */
function forbidden(error: unknown): boolean {
  return error instanceof ApiError && error.status === 403
}

/**
 * The tree of catalogs, schemas and tables.
 *
 * `mode` decides what a click does (stardelt-nova#586). In `'explore'` — the Catalog page —
 * a catalog, schema or table click moves the page's selection and the URL. In `'pick'` — the
 * SQL editor's Tables pane — a catalog click still scopes the page by putting the catalog in
 * the URL, a schema click only opens the schema, and a table click hands the table to
 * `onPick` so the editor can insert its name at the cursor.
 */
export default function CatalogTree({
  catalogs,
  defaultCatalog,
  filter,
  selected,
  onSelect,
  mode = 'explore',
  onPick,
}: {
  catalogs: Catalog[]
  defaultCatalog: string
  filter: string
  selected: CatalogTreeSelection | null
  onSelect: (sel: CatalogTreeSelection | null) => void
  mode?: 'explore' | 'pick'
  onPick?: (ref: { catalog: string; ns: string; tbl: string; column?: string }) => void
}) {
  const [params, setParams] = useSearchParams()
  const urlCatalog = params.get('catalog')
  const deepLinkCatalog = urlCatalog ?? defaultCatalog

  return (
    <ul aria-label="Catalogs" className="space-y-0.5">
      {catalogs.map((catalog) => (
        <CatalogNode
          key={catalog.name}
          catalog={catalog}
          urlCatalog={urlCatalog}
          deepLinkCatalog={deepLinkCatalog}
          filter={filter}
          selected={selected}
          onSelect={onSelect}
          mode={mode}
          onPick={onPick}
          params={params}
          setParams={setParams}
        />
      ))}
    </ul>
  )
}

function CatalogNode({
  catalog,
  urlCatalog,
  deepLinkCatalog,
  filter,
  selected,
  onSelect,
  mode,
  onPick,
  params,
  setParams,
}: {
  catalog: Catalog
  urlCatalog: string | null
  deepLinkCatalog: string
  filter: string
  selected: CatalogTreeSelection | null
  onSelect: (sel: CatalogTreeSelection | null) => void
  mode: 'explore' | 'pick'
  onPick?: (ref: { catalog: string; ns: string; tbl: string; column?: string }) => void
  params: URLSearchParams
  setParams: (next: URLSearchParams | ((prev: URLSearchParams) => URLSearchParams), opts?: { replace?: boolean }) => void
}) {
  const initialOpen = catalog.name === deepLinkCatalog
  const [open, setOpen] = useState(initialOpen)
  // The catalog the right pane describes: the URL's catalog (or the API's default) with no
  // schema open and no table selected (stardelt-nova#584). A table opened from the tree lives
  // in this page's state, not in the URL, so the selection is part of the test.
  const current = catalog.name === deepLinkCatalog && !params.get('ns') && selected === null
  const qc = useQueryClient()
  // The last schema list is shown at once and refreshed in the background (stardelt-nova#644).
  const loadNamespaces = async () => remember(`ns:${catalog.name}`, await api.namespaces(catalog.name))

  useEffect(() => {
    if (catalog.name === deepLinkCatalog) setOpen(true)
  }, [catalog.name, deepLinkCatalog])

  const namespaces = useQuery({
    queryKey: ['catalog', 'namespaces', catalog.name],
    queryFn: loadNamespaces,
    placeholderData: () => recall<NamespaceList>(`ns:${catalog.name}`),
    staleTime: 300_000,
    enabled: open,
  })

  // Hovering the row starts the request, so the click that opens it rarely waits.
  const prefetchNamespaces = () => {
    void qc.prefetchQuery({
      queryKey: ['catalog', 'namespaces', catalog.name],
      queryFn: loadNamespaces,
      staleTime: 300_000,
    })
  }

  const onCatalogClick = () => {
    if (catalog.name === urlCatalog) {
      // Already the URL catalog: toggle local collapse/expand.
      setOpen((o) => !o)
      return
    }
    // Select this catalog in the URL and open it.
    setOpen(true)
    const next = new URLSearchParams(params)
    next.set('catalog', catalog.name)
    next.delete('ns')
    next.delete('tbl')
    setParams(next)
  }

  return (
    <li>
      <button
        type="button"
        aria-expanded={open}
        aria-current={current ? 'true' : undefined}
        onClick={onCatalogClick}
        onMouseEnter={prefetchNamespaces}
        onFocus={prefetchNamespaces}
        className={[
          'w-full flex items-center gap-2 text-left px-2 py-1.5 rounded-[8px]',
          current
            ? 'bg-accent/15 text-text border border-accent/30'
            : 'hover:bg-bg-soft/40 border border-transparent',
        ].join(' ')}
      >
        <span aria-hidden className="text-text-mute text-xs">
          {open ? '▾' : '▸'}
        </span>
        <ObjectIcon kind="catalog" />
        <span className="text-sm font-medium">{catalog.name}</span>
        {namespaces.isPlaceholderData && namespaces.isFetching && (
          <span className="ml-auto h-1.5 w-1.5 rounded-full bg-accent animate-pulse" title="updating" aria-label="updating" />
        )}
        <LayerBadge layer={catalog.layer} />
        <ExternalBadge external={catalog.external} />
      </button>
      {open && (
        <ul className="ml-3 mt-0.5 space-y-0.5">
          {namespaces.isLoading && <li className="text-text-mute text-xs px-2 py-1">loading…</li>}
          {namespaces.isError && (
            <li className="px-2 py-1">
              <ErrorBox
                error={namespaces.error}
                onRetry={forbidden(namespaces.error) ? undefined : () => void namespaces.refetch()}
              />
            </li>
          )}
          {namespaces.data && namespaces.data.namespaces.length === 0 && (
            <li className="text-text-mute text-xs px-2 py-1">This catalog has no schemas yet.</li>
          )}
          <CatalogSchemas
            catalogName={catalog.name}
            namespaces={namespaces.data?.namespaces ?? []}
            deepLinkCatalog={deepLinkCatalog}
            filter={filter}
            selected={selected}
            onSelect={onSelect}
            mode={mode}
            onPick={onPick}
            params={params}
            setParams={setParams}
          />
        </ul>
      )}
    </li>
  )
}

function CatalogSchemas({
  catalogName,
  namespaces,
  deepLinkCatalog,
  filter,
  selected,
  onSelect,
  mode,
  onPick,
  params,
  setParams,
}: {
  catalogName: string
  namespaces: string[][]
  deepLinkCatalog: string
  filter: string
  selected: CatalogTreeSelection | null
  onSelect: (sel: CatalogTreeSelection | null) => void
  mode: 'explore' | 'pick'
  onPick?: (ref: { catalog: string; ns: string; tbl: string }) => void
  params: URLSearchParams
  setParams: (next: URLSearchParams | ((prev: URLSearchParams) => URLSearchParams), opts?: { replace?: boolean }) => void
}) {
  const filterTrimmed = filter.trim()
  // Track which schemas have visible matches (for "No matching tables" at catalog level)
  // But we need data from children... Use a render-prop pattern or compute from query cache.
  // Simpler: use useQueryClient to check cached table data for each schema.
  // But we don't have access to which schemas have been "evaluated". Easier approach:
  // Render all schemas; a schema returns null when filtered out and loaded with no matches.
  // Count visible schemas by... we can't count null returns from parent.
  // Alternative: have SchemaNode always render but hide itself? No, cleaner to return null.
  // Best practical approach: use a key trick or just compute match status here using query cache.
  return (
    <>
      {namespaces.map((parts) => {
        const ns = parts.join('.')
        return (
          <SchemaNode
            key={ns}
            ns={ns}
            catalogName={catalogName}
            deepLinkCatalog={deepLinkCatalog}
            filter={filter}
            selected={selected}
            onSelect={onSelect}
            mode={mode}
            onPick={onPick}
            params={params}
            setParams={setParams}
          />
        )
      })}
      {filterTrimmed && namespaces.length > 0 && (
        <NoMatchesMessage catalogName={catalogName} namespaces={namespaces} filter={filterTrimmed} />
      )}
    </>
  )
}

function NoMatchesMessage({
  catalogName,
  namespaces,
  filter,
}: {
  catalogName: string
  namespaces: string[][]
  filter: string
}) {
  // Check query cache for all schemas - if all that have data loaded have no matches, and none are still loading/fetching in a way that matters?
  // "a catalog with no matching loaded schema keeps its header and shows the sentence `No matching tables.`"
  // Use a simple approach: peek at window.__REACT_QUERY_STATE__? No. Better use useQueryClient.
  // But importing useQueryClient in a small component is fine.
  return <NoMatchesMessageInner catalogName={catalogName} namespaces={namespaces} filter={filter} />
}

function NoMatchesMessageInner({
  catalogName,
  namespaces,
  filter,
}: {
  catalogName: string
  namespaces: string[][]
  filter: string
}) {
  const qc = useQueryClient()
  const filterLower = filter.toLowerCase()
  let hasLoadedSchema = false
  let hasAnyMatch = false
  let hasUnloaded = false

  for (const parts of namespaces) {
    const ns = parts.join('.')
    const data = qc.getQueryData<{ identifiers: { namespace: string[]; name: string }[] }>([
      'catalog',
      'tables',
      catalogName,
      ns,
    ])
    if (!data) {
      hasUnloaded = true
      continue
    }
    hasLoadedSchema = true
    const match = data.identifiers.some((id) => `${ns}.${id.name}`.toLowerCase().includes(filterLower))
    if (match) hasAnyMatch = true
  }

  // Show message only when we have loaded schemas and none match, and there are no unloaded schemas
  // (unloaded schemas might match, so don't show "no matching tables")
  if (hasLoadedSchema && !hasAnyMatch && !hasUnloaded) {
    return <li className="text-text-mute text-xs px-2 py-1">No matching tables.</li>
  }
  return null
}

function SchemaNode({
  ns,
  catalogName,
  deepLinkCatalog,
  filter,
  selected,
  onSelect,
  mode,
  onPick,
  params,
  setParams,
}: {
  ns: string
  catalogName: string
  deepLinkCatalog: string
  filter: string
  selected: CatalogTreeSelection | null
  onSelect: (sel: CatalogTreeSelection | null) => void
  mode: 'explore' | 'pick'
  onPick?: (ref: { catalog: string; ns: string; tbl: string; column?: string }) => void
  params: URLSearchParams
  setParams: (next: URLSearchParams | ((prev: URLSearchParams) => URLSearchParams), opts?: { replace?: boolean }) => void
}) {
  const urlNs = params.get('ns')
  const urlTbl = params.get('tbl')
  // The schema the right pane describes (stardelt-nova#585): this catalog's schema with no
  // table open. As with the catalog row, the tree marks the one object the pane shows.
  const current = catalogName === deepLinkCatalog && urlNs === ns && !urlTbl && selected === null
  const initialOpen = catalogName === deepLinkCatalog && urlNs === ns
  const [open, setOpen] = useState(initialOpen)
  const picking = mode === 'pick'

  const onSchemaClick = () => {
    // Picking a table needs the schema open, not the page moved: the SQL editor keeps its
    // own URL (the catalog in it) while the person browses (stardelt-nova#586).
    if (picking) {
      setOpen((o) => !o)
      return
    }
    if (current) {
      // Already the schema page: toggle local collapse/expand, the catalog row's pattern.
      setOpen((o) => !o)
      return
    }
    // Select this schema in the URL and open it. A table opened from the tree lives in the
    // page's state, not the URL, so it is cleared here rather than by a params change.
    setOpen(true)
    onSelect(null)
    const next = new URLSearchParams(params)
    next.set('catalog', catalogName)
    next.set('ns', ns)
    next.delete('tbl')
    setParams(next)
  }

  const tables = useQuery({
    queryKey: ['catalog', 'tables', catalogName, ns],
    queryFn: async () => remember(`tables:${catalogName}:${ns}`, await api.tables(ns, catalogName)),
    placeholderData: () => recall<TableList>(`tables:${catalogName}:${ns}`),
    staleTime: 300_000,
    enabled: open,
  })

  // The last table list shows at once; hovering starts the refresh before the click.
  const qc = useQueryClient()
  const prefetchTables = () => {
    void qc.prefetchQuery({
      queryKey: ['catalog', 'tables', catalogName, ns],
      queryFn: async () => remember(`tables:${catalogName}:${ns}`, await api.tables(ns, catalogName)),
      staleTime: 300_000,
    })
  }

  const filterTrimmed = filter.trim()
  const matches = (name: string) => {
    if (!filterTrimmed) return true
    return `${ns}.${name}`.toLowerCase().includes(filterTrimmed.toLowerCase())
  }
  const visible = (tables.data?.identifiers ?? []).filter((id) => matches(id.name))

  // "A schema with no table whose \"<schema>.<table>\" contains the filter is hidden"
  // Only hide when tables are loaded and none match. If not loaded (collapsed), don't hide.
  if (filterTrimmed && tables.data && visible.length === 0) return null

  return (
    <li>
      <button
        type="button"
        aria-expanded={open}
        aria-current={current ? 'true' : undefined}
        onClick={onSchemaClick}
        onMouseEnter={prefetchTables}
        onFocus={prefetchTables}
        className={[
          'w-full flex items-center gap-2 text-left px-2 py-1.5 rounded-[8px]',
          current
            ? 'bg-accent/15 text-text border border-accent/30'
            : 'hover:bg-bg-soft/40 border border-transparent',
        ].join(' ')}
      >
        <span aria-hidden className="text-text-mute text-xs">
          {open ? '▾' : '▸'}
        </span>
        <ObjectIcon kind="schema" />
        <span className="text-sm font-medium">{ns}</span>
        {tables.isPlaceholderData && tables.isFetching && (
          <span className="ml-auto h-1.5 w-1.5 rounded-full bg-accent animate-pulse" title="updating" aria-label="updating" />
        )}
        {tables.data && <span className="ml-auto text-[11px] text-text-mute">{visible.length}</span>}
      </button>
      {open && (
        <ul className="ml-3 mt-0.5 space-y-0.5">
          {tables.isLoading && <li className="text-text-mute text-xs px-2 py-1">loading…</li>}
          {tables.isError && !tables.data && (
            <li className="px-2 py-1">
              <ErrorBox
                error={tables.error}
                onRetry={forbidden(tables.error) ? undefined : () => void tables.refetch()}
              />
            </li>
          )}
          {visible.map((id) => (
            <TableRow
              key={id.name}
              catalog={catalogName}
              ns={ns}
              id={id}
              picking={picking}
              selected={selected?.ns === ns && selected?.tbl === id.name}
              onSelect={() => onSelect({ ns, tbl: id.name, kind: id.kind ?? 'table' })}
              onPick={onPick}
            />
          ))}
        </ul>
      )}
    </li>
  )
}

/**
 * One table in a schema. In pick mode it carries a disclosure for the table's columns
 * (stardelt-nova#783): a click on a column hands the column name to `onPick`, so the SQL
 * editor inserts just that identifier at the cursor. The rows are siblings, never nested,
 * and the column request is lazy — nothing is read until the disclosure is opened.
 */
function TableRow({
  catalog: catalogName,
  ns,
  id,
  picking,
  selected,
  onSelect,
  onPick,
}: {
  catalog: string
  ns: string
  id: TableIdentifier
  picking: boolean
  selected: boolean
  onSelect: () => void
  onPick?: (ref: { catalog: string; ns: string; tbl: string; column?: string }) => void
}) {
  const [open, setOpen] = useState(false)
  const pick = () => onPick?.({ catalog: catalogName, ns, tbl: id.name })

  const meta = useQuery({
    queryKey: ['catalog', 'table-columns', catalogName, ns, id.name],
    queryFn: () => api.tableMeta(ns, id.name, catalogName),
    enabled: open,
    staleTime: 300_000,
    retry: false,
  })

  const m = meta.data?.metadata
  const schemaId = m?.['current-schema-id'] ?? m?.schemas[0]?.['schema-id'] ?? 0
  const fields = useMemo(
    () => m?.schemas.find((s) => s['schema-id'] === schemaId)?.fields ?? [],
    [m, schemaId],
  )
  const showList = picking && open && (fields.length > 0 || meta.isLoading || meta.isError)

  return (
    <li className="group">
      <div className="flex items-center gap-1">
        {picking && (
          <button
            type="button"
            aria-expanded={open}
            aria-label={`Show the columns of ${ns}.${id.name}`}
            onClick={() => setOpen((o) => !o)}
            className="shrink-0 rounded-md px-1 text-xs text-text-mute hover:text-text"
          >
            <span aria-hidden="true">{open ? '▾' : '▸'}</span>
          </button>
        )}
        <button
          type="button"
          onClick={picking ? pick : onSelect}
          aria-current={selected ? 'true' : undefined}
          className={[
            'min-w-0 flex-1 text-left px-2 py-1.5 rounded-[8px] text-sm flex items-center gap-2',
            selected
              ? 'bg-accent/15 text-text border border-accent/30'
              : 'text-text-dim hover:text-text hover:bg-bg-soft/40 border border-transparent',
          ].join(' ')}
        >
          <ObjectIcon kind={id.kind === 'view' ? 'view' : 'table'} />
          <span className="truncate">{id.name}</span>
        </button>
        {/* The same action, on a target of its own: a table row is one button, so the
            insert control cannot live inside it (stardelt-nova#586). */}
        {picking && (
          <button
            type="button"
            onClick={pick}
            aria-label={`Insert ${ns}.${id.name}`}
            className="shrink-0 rounded-[8px] px-1.5 py-1 text-sm text-text-mute opacity-0 hover:text-text focus:opacity-100 group-hover:opacity-100"
          >
            <span aria-hidden="true">⊕</span>
          </button>
        )}
      </div>
      {showList && (
        <ul aria-label={`Columns of ${ns}.${id.name}`} className="ml-6 mt-0.5 space-y-0.5">
          {meta.isLoading && <li className="px-2 py-1 text-xs text-text-mute">loading…</li>}
          {meta.isError && (
            <li className="px-2 py-1 text-xs text-text-mute">Could not read the columns.</li>
          )}
          {fields.map((field) => (
            <li key={field.id}>
              <button
                type="button"
                onClick={() =>
                  onPick?.({ catalog: catalogName, ns, tbl: id.name, column: field.name })
                }
                className="w-full text-left px-2 py-1 rounded-[8px] text-xs text-text-dim hover:text-text hover:bg-bg-soft/40"
              >
                {field.name}
              </button>
            </li>
          ))}
        </ul>
      )}
    </li>
  )
}
