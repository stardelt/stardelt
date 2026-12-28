import { createContext, useContext, useEffect, useMemo, useState } from 'react'
import { Link } from 'react-router-dom'
import { useQuery } from '@tanstack/react-query'
import {
  Controls,
  Handle,
  MarkerType,
  Position,
  ReactFlow,
  ReactFlowProvider,
  useReactFlow,
  type Edge,
  type Node,
  type NodeProps,
  type NodeTypes,
} from '@xyflow/react'
import '@xyflow/react/dist/style.css'
import { api, type PipelineView, type PipelinesFlowResponse } from '../api'
import { StatusBadge, type StatusTone } from './StatusBadge'
import ErrorBox from './ErrorBox'
import { EmptyState } from './EmptyState'
import { SkeletonTable } from './Skeleton'

/**
 * The cross-pipeline Dataflow view on `/pipelines` (stardelt/stardelt#4134 slice 3): the visible
 * pipelines and the tables that connect them, drawn left to right in topological layers. Declared
 * triggers and `tasks[].writes` are solid lines; tables only seen by the batched observed-flow
 * query are dashed. Positions come from a pure function of the two API answers, so no layout
 * library is needed, and a missing flow answer leaves the declared picture in place.
 */

export type PipelineDataflowData = {
  namespace: string
  name: string
  ownerGroup: string | null
  state: string
  [key: string]: unknown
}

export type TableDataflowData = {
  identifier: string
  [key: string]: unknown
}

export type PipelinesDataflowNode =
  | Node<PipelineDataflowData, 'pipeline'>
  | Node<TableDataflowData, 'table'>

export type PipelinesDataflowEdge = Edge<{ declared: boolean }>

export type PipelinesDataflowLayout = {
  nodes: PipelinesDataflowNode[]
  edges: PipelinesDataflowEdge[]
  /** Pipelines with no declared or observed table on either side. */
  standalone: PipelineView[]
}

/** Left-to-right distance between two layers; a node is 220 wide, so 60 px of line shows. */
const COLUMN = 280
/** Row spacing on the desktop layout. */
const ROW = 100
/** Row spacing when the layers stack top to bottom on a phone. */
const NARROW_ROW = 88

type TableParts = { catalog: string; schema: string; table: string }

function splitTable(identifier: string): TableParts | null {
  const parts = identifier.split('.')
  if (parts.length !== 3 || parts.some((part) => !part)) return null
  return { catalog: parts[0], schema: parts[1], table: parts[2] }
}

function catalogPath(parts: TableParts): string {
  return `/catalog?${new URLSearchParams({ catalog: parts.catalog, ns: parts.schema, tbl: parts.table })}`
}

function lineagePath(parts: TableParts): string {
  return `/lineage?${new URLSearchParams({ catalog: parts.catalog, schema: parts.schema, table: parts.table })}`
}

type PendingEdge = { source: string; target: string; declared: boolean }

/**
 * Deterministic bipartite layout of the visible pipelines and their tables.
 *
 * Pipeline → table edges are outputs (declared `tasks[].writes` solid, observed outputs dashed);
 * table → pipeline edges are inputs (declared `triggers[].tablesUpdated` solid, observed inputs
 * dashed). A table output by one pipeline and triggered by another therefore draws
 * `pipeline A -> table -> pipeline B`. Layers are longest paths from the source nodes; a cycle
 * stops at the first repeated node rather than recursing forever. Pipelines with no table edges
 * are returned in `standalone` so the page can list them beneath the graph.
 */
export function layoutPipelinesDataflow(
  pipelines: PipelineView[],
  observed: PipelinesFlowResponse | null | undefined,
  options: { vertical?: boolean } = {},
): PipelinesDataflowLayout {
  const observedByPipeline = new Map<string, { inputs: string[]; outputs: string[] }>()
  for (const summary of observed?.pipelines ?? []) {
    observedByPipeline.set(`${summary.namespace}/${summary.name}`, {
      inputs: summary.inputs ?? [],
      outputs: summary.outputs ?? [],
    })
  }

  const connected = new Map<string, PipelineView>()
  const tables = new Set<string>()
  const pending = new Map<string, PendingEdge>()
  const standalone: PipelineView[] = []

  const addEdge = (source: string, target: string, declared: boolean) => {
    const key = `${source}->${target}`
    const found = pending.get(key)
    if (!found) pending.set(key, { source, target, declared })
    else if (declared) found.declared = true
  }

  for (const pipeline of pipelines) {
    const key = `${pipeline.namespace}/${pipeline.name}`
    const pipelineId = `pipeline:${key}`
    const declaredInputs = new Set<string>()
    for (const trigger of pipeline.triggers ?? []) {
      for (const table of trigger.tablesUpdated ?? []) if (table) declaredInputs.add(table)
    }
    const declaredOutputs = new Set<string>()
    for (const task of pipeline.tasks ?? []) {
      for (const table of task.writes ?? []) if (table) declaredOutputs.add(table)
    }
    const seen = observedByPipeline.get(key)
    const observedInputs = (seen?.inputs ?? []).filter(Boolean)
    const observedOutputs = (seen?.outputs ?? []).filter(Boolean)
    const allOutputs = new Set<string>([...declaredOutputs, ...observedOutputs])

    const inputs: { table: string; declared: boolean }[] = []
    const inputSeen = new Set<string>()
    for (const table of declaredInputs) {
      inputSeen.add(table)
      if (!allOutputs.has(table)) inputs.push({ table, declared: true })
    }
    for (const table of observedInputs) {
      if (inputSeen.has(table) || allOutputs.has(table)) continue
      inputSeen.add(table)
      inputs.push({ table, declared: false })
    }
    const outputs: { table: string; declared: boolean }[] = []
    const outputSeen = new Set<string>()
    for (const table of declaredOutputs) {
      outputSeen.add(table)
      outputs.push({ table, declared: true })
    }
    for (const table of observedOutputs) {
      if (outputSeen.has(table)) continue
      outputSeen.add(table)
      outputs.push({ table, declared: false })
    }

    if (inputs.length === 0 && outputs.length === 0) {
      standalone.push(pipeline)
      continue
    }
    connected.set(key, pipeline)
    for (const input of inputs) {
      tables.add(input.table)
      addEdge(`table:${input.table}`, pipelineId, input.declared)
    }
    for (const output of outputs) {
      tables.add(output.table)
      addEdge(pipelineId, `table:${output.table}`, output.declared)
    }
  }

  const nodeIds = new Set<string>()
  for (const key of connected.keys()) nodeIds.add(`pipeline:${key}`)
  for (const table of tables) nodeIds.add(`table:${table}`)

  // Predecessors of each node, for the longest-path layer of the DAG formed by the edges.
  const incoming = new Map<string, string[]>()
  for (const id of nodeIds) incoming.set(id, [])
  for (const edge of pending.values()) {
    incoming.get(edge.target)?.push(edge.source)
  }
  const depthMemo = new Map<string, number>()
  const depth = (id: string, visiting: Set<string>): number => {
    const cached = depthMemo.get(id)
    if (cached !== undefined) return cached
    if (visiting.has(id)) return 0
    visiting.add(id)
    let value = 0
    for (const pred of incoming.get(id) ?? []) value = Math.max(value, depth(pred, visiting) + 1)
    visiting.delete(id)
    depthMemo.set(id, value)
    return value
  }

  const columns = new Map<number, string[]>()
  for (const id of nodeIds) {
    const column = depth(id, new Set())
    const list = columns.get(column) ?? []
    list.push(id)
    columns.set(column, list)
  }
  const labelOf = (id: string) =>
    id.startsWith('pipeline:') ? id.slice('pipeline:'.length) : id.slice('table:'.length)
  for (const list of columns.values()) list.sort((a, b) => labelOf(a).localeCompare(labelOf(b)))

  const vertical = options.vertical === true
  const nodes: PipelinesDataflowNode[] = []
  let row = 0
  for (const column of [...columns.keys()].sort((a, b) => a - b)) {
    const ids = columns.get(column) ?? []
    const top = ((ids.length - 1) * ROW) / 2
    ids.forEach((id, index) => {
      const position = vertical
        ? { x: 0, y: row * NARROW_ROW }
        : { x: column * COLUMN, y: index * ROW - top }
      if (vertical) row += 1
      if (id.startsWith('pipeline:')) {
        const key = id.slice('pipeline:'.length)
        const pipeline = connected.get(key)!
        nodes.push({
          id,
          type: 'pipeline',
          position,
          className: 'nopan',
          draggable: false,
          selectable: false,
          deletable: false,
          style: { pointerEvents: 'all' },
          ariaLabel: `Pipeline ${pipeline.name}`,
          data: {
            namespace: pipeline.namespace,
            name: pipeline.name,
            ownerGroup: pipeline.ownerGroup ?? null,
            state: pipeline.state,
          },
        })
      } else {
        const identifier = id.slice('table:'.length)
        nodes.push({
          id,
          type: 'table',
          position,
          className: 'nopan',
          draggable: false,
          selectable: false,
          deletable: false,
          style: { pointerEvents: 'all' },
          ariaLabel: `Table ${identifier}`,
          data: { identifier },
        })
      }
    })
  }

  const edges: PipelinesDataflowEdge[] = [...pending.values()].map((edge) => {
    const color = edge.declared ? 'rgb(var(--c-accent))' : 'rgb(var(--c-info))'
    return {
      id: `${edge.source}->${edge.target}`,
      source: edge.source,
      target: edge.target,
      type: 'default',
      className: `dataflow-edge ${edge.declared ? 'dataflow-edge-declared' : 'dataflow-edge-observed'}`,
      data: { declared: edge.declared },
      style: {
        stroke: color,
        strokeWidth: 1.5,
        strokeDasharray: edge.declared ? undefined : '6 4',
      },
      markerEnd: {
        type: MarkerType.ArrowClosed,
        width: 16,
        height: 16,
        color,
      },
    }
  })

  return { nodes, edges, standalone }
}

/* ---------- the narrow stacking and the nodes ---------- */

const FlowVerticalContext = createContext(false)

function useNarrowViewport(): boolean {
  const query = '(max-width: 640px)'
  const [narrow, setNarrow] = useState(
    () => typeof window !== 'undefined' && window.matchMedia(query).matches,
  )
  useEffect(() => {
    const media = window.matchMedia(query)
    const update = () => setNarrow(media.matches)
    update()
    media.addEventListener('change', update)
    return () => media.removeEventListener('change', update)
  }, [])
  return narrow
}

function Handles() {
  const vertical = useContext(FlowVerticalContext)
  return (
    <>
      <Handle
        type="target"
        position={vertical ? Position.Top : Position.Left}
        isConnectable={false}
        style={{ opacity: 0 }}
      />
      <Handle
        type="source"
        position={vertical ? Position.Bottom : Position.Right}
        isConnectable={false}
        style={{ opacity: 0 }}
      />
    </>
  )
}

const STATE_LOOK: Record<string, { label: string; icon: string; tone: StatusTone }> = {
  loading: { label: 'Loading into the scheduler', icon: '◌', tone: 'running' },
  'not-loaded': { label: 'Not loaded', icon: '!', tone: 'warn' },
  paused: { label: 'Paused', icon: '‖', tone: 'warn' },
  running: { label: 'Running', icon: '◔', tone: 'running' },
  failed: { label: 'Failed', icon: '✕', tone: 'bad' },
  succeeded: { label: 'Succeeded', icon: '✓', tone: 'ok' },
  idle: { label: 'Not run yet', icon: '·', tone: 'neutral' },
}

function stateLook(state: string): { label: string; icon: string; tone: StatusTone } {
  return STATE_LOOK[state] ?? { label: state || 'Unknown', icon: '•', tone: 'neutral' }
}

function PipelineNodeView({ data }: NodeProps<Node<PipelineDataflowData, 'pipeline'>>) {
  const look = stateLook(data.state)
  return (
    <Link
      to={`/pipelines/${encodeURIComponent(data.namespace)}/${encodeURIComponent(data.name)}`}
      title={`${data.namespace}/${data.name} · owner ${data.ownerGroup ?? '—'}`}
      className="flex min-h-16 w-[220px] flex-col justify-center gap-1 rounded-[10px] border border-border bg-bg-elev px-3 py-2 text-left transition-colors hover:border-accent focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent"
    >
      <span className="truncate font-mono text-xs font-semibold text-text">{data.name}</span>
      <span className="flex min-w-0 items-center gap-1.5">
        <span className="truncate text-xs text-text-mute">{data.ownerGroup ?? '—'}</span>
        <StatusBadge tone={look.tone} icon={look.icon} label={look.label} />
      </span>
      <Handles />
    </Link>
  )
}

function TableNodeView({ data }: NodeProps<Node<TableDataflowData, 'table'>>) {
  const parts = splitTable(data.identifier)
  return (
    <div
      title={data.identifier}
      className="flex min-h-14 w-[220px] flex-col justify-center gap-0.5 rounded-[10px] border border-border bg-bg-elev px-3 py-2 text-left"
    >
      <span className="text-xs font-medium uppercase tracking-wide text-text-mute">Table</span>
      {parts ? (
        <div className="flex min-w-0 items-center gap-2">
          <Link
            to={catalogPath(parts)}
            title={`${data.identifier} · open in the catalog`}
            className="min-w-0 flex-1 truncate font-mono text-xs font-semibold text-text underline focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent"
          >
            {data.identifier}
          </Link>
          <Link
            to={lineagePath(parts)}
            aria-label={`Lineage for ${data.identifier}`}
            className="shrink-0 text-xs text-text-dim underline hover:text-text focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent"
          >
            Lineage
          </Link>
        </div>
      ) : (
        <span className="truncate font-mono text-xs font-semibold text-text" title={data.identifier}>
          {data.identifier}
        </span>
      )}
      <Handles />
    </div>
  )
}

const nodeTypes: NodeTypes = {
  pipeline: PipelineNodeView,
  table: TableNodeView,
}

/* ---------- the graph ---------- */

/** Refit after the answer changes the drawn nodes, so none end up clipped. */
function FitOnLayoutChange({ layoutKey }: { layoutKey: string }) {
  const { fitView } = useReactFlow()
  useEffect(() => {
    const frame = requestAnimationFrame(() => {
      void fitView({ padding: 0.04, maxZoom: 1 })
    })
    return () => cancelAnimationFrame(frame)
  }, [fitView, layoutKey])
  return null
}

export type PipelinesDataflowGraphProps = {
  pipelines: PipelineView[]
  loading?: boolean
  error?: unknown
  onRetry?: () => void
}

export default function PipelinesDataflowGraph({
  pipelines,
  loading = false,
  error = null,
  onRetry,
}: PipelinesDataflowGraphProps) {
  const flowQuery = useQuery({
    queryKey: ['pipelines-flow'],
    queryFn: () => api.pipelinesFlow(),
    retry: false,
  })
  const observed = flowQuery.data ?? null
  const narrow = useNarrowViewport()
  const laid = useMemo(
    () => layoutPipelinesDataflow(pipelines, observed, { vertical: narrow }),
    [pipelines, observed, narrow],
  )
  const layoutKey = useMemo(
    () =>
      `${narrow}:${laid.nodes
        .map((node) => `${node.id}@${node.position.x},${node.position.y}`)
        .join('|')}`,
    [laid, narrow],
  )

  if (loading) {
    return (
      <div className="rounded-[10px] border border-border">
        <div className="p-5">
          <SkeletonTable rows={5} label="Loading pipelines" />
        </div>
      </div>
    )
  }
  if (error) return <ErrorBox error={error} onRetry={onRetry} />
  if (pipelines.length === 0) {
    return (
      <EmptyState icon="lineage" title="No pipelines yet">
        <Link to="/query" className="underline">Open the SQL editor</Link>, write a statement and press Schedule.
      </EmptyState>
    )
  }

  return (
    <div className="space-y-2">
      {flowQuery.isPending && (
        <p role="note" className="text-xs text-text-mute">Loading observed flow…</p>
      )}
      {flowQuery.isError && (
        <div className="space-y-1">
          <p className="text-xs text-text-mute">Showing declared tables only.</p>
          <ErrorBox error={flowQuery.error} onRetry={() => void flowQuery.refetch()} />
        </div>
      )}
      {flowQuery.data && typeof flowQuery.data.days === 'number' && (
        <p role="note" className="text-xs text-text-mute">
          Observed in the last {flowQuery.data.days} days.
        </p>
      )}

      {laid.nodes.length > 0 && (
        <>
          <div
            className={`overflow-hidden rounded-[10px] border border-border bg-bg-soft/30 ${
              narrow ? 'h-[540px]' : 'h-[520px]'
            }`}
          >
            <ReactFlowProvider>
              <FlowVerticalContext.Provider value={narrow}>
                <FitOnLayoutChange layoutKey={layoutKey} />
                <ReactFlow
                  nodes={laid.nodes}
                  edges={laid.edges}
                  nodeTypes={nodeTypes}
                  className="lineage-flow"
                  fitView
                  fitViewOptions={{ padding: '4%', maxZoom: 1 }}
                  minZoom={narrow ? 0.15 : 0.3}
                  maxZoom={1.5}
                  nodesDraggable={false}
                  nodesConnectable={false}
                  proOptions={{ hideAttribution: true }}
                >
                  <Controls showInteractive={false} position="bottom-left" />
                </ReactFlow>
              </FlowVerticalContext.Provider>
            </ReactFlowProvider>
          </div>
          <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-text-mute">
            <p>Solid line: declared data flow · Dashed line: observed-only data flow</p>
            <p>Open a pipeline or table to follow it.</p>
          </div>
        </>
      )}

      {laid.standalone.length > 0 && (
        <div className="rounded-[10px] border border-border bg-bg-elev/60 p-4">
          <h2 className="text-sm font-semibold">Not connected to tables yet</h2>
          <p className="mt-0.5 text-xs text-text-mute">
            These pipelines declare no table triggers or writes, and no observed table was recorded.
          </p>
          <ul className="mt-3 flex flex-wrap gap-2">
            {laid.standalone.map((pipeline) => {
              const look = stateLook(pipeline.state)
              return (
                <li
                  key={`${pipeline.namespace}/${pipeline.name}`}
                  className="flex min-w-0 items-center gap-2 rounded-[10px] border border-border px-2.5 py-1.5"
                >
                  <Link
                    to={`/pipelines/${encodeURIComponent(pipeline.namespace)}/${encodeURIComponent(pipeline.name)}`}
                    className="truncate text-sm underline focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent"
                    title={`${pipeline.namespace}/${pipeline.name}`}
                  >
                    {pipeline.name}
                  </Link>
                  <span className="text-xs text-text-mute">{pipeline.ownerGroup ?? '—'}</span>
                  <StatusBadge tone={look.tone} icon={look.icon} label={look.label} />
                </li>
              )
            })}
          </ul>
        </div>
      )}
    </div>
  )
}
