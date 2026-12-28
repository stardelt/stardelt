import { Fragment, createContext, useContext, useEffect, useMemo, useState } from 'react'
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
import { api, type PipelineFlowResponse, type PipelineTaskSpec, type PipelineView, type TaskView } from '../api'
import { shortVersion } from '../format'
import { Badge } from '@/components/ui/badge'
import ErrorBox from './ErrorBox'
import { RunStateBadge, runDuration } from '../routes/Pipelines'

/**
 * The Flow view of one pipeline: upstream trigger tables and connections on the left, tasks
 * connected by `dependsOn` in the middle, and written tables on the right. Positions come from
 * a pure left-to-right layout (column 0 upstream, then task depth, then outputs), so no layout
 * library is needed. The latest or selected run's task instances overlay the task nodes.
 */

export type AssetRole = 'Trigger' | 'Input' | 'Connection' | 'Table'

export type AssetFlowData = {
  role: AssetRole
  /** The full identifier: `catalog.schema.table` for a table, the connection name otherwise. */
  identifier: string
  /** Main line: the full table name for a trigger, `schema.table` for a written table. */
  title: string
  subtitle?: string
  to?: string
  [key: string]: unknown
}

export type TaskFlowData = {
  name: string
  kind: string
  state?: TaskView
  onSelect?: () => void
  [key: string]: unknown
}

export type PipelineFlowNode = Node<AssetFlowData, 'asset'> | Node<TaskFlowData, 'task'>
export type PipelineFlowEdge = Edge

const COLUMN = 280
const ROW = 104
/** Vertical spacing on the narrow, top-to-bottom layout. */
const NARROW_ROW = 80
/**
 * At most this many individual asset nodes are drawn per side; the rest share a summary.
 * The caps keep the fitted graph readable: four on a desktop canvas, two in the narrow
 * Flow pane where the columns are stacked top to bottom.
 */
const MAX_FLOW_ASSETS = 4
const NARROW_FLOW_ASSETS = 2

/** The narrow layout runs top to bottom, so its handles and edges do too. */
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

type TableParts = { catalog: string; schema: string; table: string }

function splitTable(identifier: string): TableParts | null {
  const parts = identifier.split('.')
  if (parts.length !== 3 || parts.some((part) => !part)) return null
  return { catalog: parts[0], schema: parts[1], table: parts[2] }
}

function catalogPath(parts: TableParts): string {
  return `/catalog?${new URLSearchParams({ catalog: parts.catalog, ns: parts.schema, tbl: parts.table })}`
}

/** Deterministic left-to-right nodes and edges for a pipeline, task states and observed flow. */
export function buildPipelineFlow(
  pipeline: Pick<PipelineView, 'tasks' | 'triggers'>,
  taskStates: Record<string, TaskView> = {},
  flow: PipelineFlowResponse | null = null,
  maxAssets: number = MAX_FLOW_ASSETS,
  vertical: boolean = false,
): { nodes: PipelineFlowNode[]; edges: PipelineFlowEdge[] } {
  const tasks = pipeline.tasks ?? []
  const taskNames = new Set(tasks.map((task) => task.name))

  const declaredWrites = new Map<string, Set<string>>()
  for (const task of tasks) {
    declaredWrites.set(task.name, new Set((task.writes ?? []).filter(Boolean)))
  }

  // Observed per-task tables; only tasks the pipeline still declares get edges.
  const observedReads = new Map<string, Set<string>>()
  const observedWrites = new Map<string, Set<string>>()
  for (const row of flow?.tasks ?? []) {
    if (!taskNames.has(row.task)) continue
    observedReads.set(row.task, new Set((row.reads ?? []).filter(Boolean)))
    observedWrites.set(row.task, new Set((row.writes ?? []).filter(Boolean)))
  }
  const pipelineInputs = (flow?.inputs ?? []).filter(Boolean)
  const pipelineOutputs = (flow?.outputs ?? []).filter(Boolean)

  // Every task that produces a table, declared first then observed-only.
  const writers = new Map<string, string[]>()
  const addWriter = (table: string, task: string) => {
    const list = writers.get(table) ?? []
    if (!list.includes(task)) list.push(task)
    writers.set(table, list)
  }
  for (const task of tasks) {
    for (const table of declaredWrites.get(task.name) ?? []) addWriter(table, task.name)
  }
  for (const task of tasks) {
    for (const table of observedWrites.get(task.name) ?? []) addWriter(table, task.name)
  }

  // Topological depth from dependsOn; missing references are ignored and a cycle stops at 0.
  const byName = new Map(tasks.map((task) => [task.name, task]))
  const depthMemo = new Map<string, number>()
  const depth = (name: string, stack: Set<string>): number => {
    const cached = depthMemo.get(name)
    if (cached !== undefined) return cached
    if (stack.has(name)) return 0
    stack.add(name)
    let value = 0
    for (const dep of byName.get(name)?.dependsOn ?? []) {
      if (!taskNames.has(dep)) continue
      value = Math.max(value, depth(dep, stack) + 1)
    }
    stack.delete(name)
    depthMemo.set(name, value)
    return value
  }

  const columns = new Map<number, PipelineFlowNode[]>()
  const addNode = (column: number, node: PipelineFlowNode) => {
    const list = columns.get(column) ?? []
    list.push(node)
    columns.set(column, list)
  }

  const edges: PipelineFlowEdge[] = []
  const edgeKeys = new Set<string>()
  const addEdge = (
    source: string,
    target: string,
    kind: 'order' | 'declared' | 'observed',
  ) => {
    const key = `${source}->${target}`
    if (edgeKeys.has(key)) return
    edgeKeys.add(key)
    const color =
      kind === 'order'
        ? 'rgb(var(--c-text-dim))'
        : kind === 'declared'
          ? 'rgb(var(--c-accent))'
          : 'rgb(var(--c-info))'
    const style =
      kind === 'order'
        ? { stroke: color, strokeWidth: 1.5 }
        : { stroke: color, strokeWidth: 1.5, strokeDasharray: kind === 'declared' ? '6 4' : '2 4' }
    edges.push({
      id: key,
      source,
      target,
      type: 'default',
      className: `flow-edge flow-edge-${kind}`,
      style,
      markerEnd: {
        type: MarkerType.ArrowClosed,
        width: 16,
        height: 16,
        color,
      },
    })
  }

  const addTableNode = (column: number, id: string, table: string, role: AssetRole) => {
    const parts = splitTable(table)
    const written = role === 'Table'
    addNode(column, {
      id,
      type: 'asset',
      position: { x: 0, y: 0 },
      className: 'nopan',
      draggable: false,
      selectable: false,
      deletable: false,
      style: { pointerEvents: 'all' },
      data: {
        role,
        identifier: table,
        title: written && parts ? `${parts.schema}.${parts.table}` : table,
        subtitle: written ? parts?.catalog || undefined : undefined,
        to: parts ? catalogPath(parts) : undefined,
      },
    })
  }

  // Upstream assets: declared trigger tables, observed reads and observed pipeline inputs,
  // then task connections.
  const triggerTables: string[] = []
  for (const trigger of pipeline.triggers ?? []) {
    for (const table of trigger.tablesUpdated ?? []) {
      if (table && !triggerTables.includes(table)) triggerTables.push(table)
    }
  }
  const triggerSet = new Set(triggerTables)
  const upstreamTables: string[] = []
  const addUpstream = (table: string) => {
    if (!table || writers.has(table) || upstreamTables.includes(table)) return
    upstreamTables.push(table)
  }
  for (const table of triggerTables) addUpstream(table)
  for (const task of tasks) {
    for (const table of observedReads.get(task.name) ?? []) addUpstream(table)
  }
  for (const table of pipelineInputs) addUpstream(table)

  const connections: string[] = []
  for (const task of tasks) {
    if (task.connection && !connections.includes(task.connection)) connections.push(task.connection)
  }
  const upstreamIds = new Set<string>()
  const keptUpstreamTables = upstreamTables.slice(0, maxAssets)
  const moreUpstreamTables = upstreamTables.slice(maxAssets)
  for (const table of keptUpstreamTables) {
    const id = `asset:trigger:${table}`
    upstreamIds.add(id)
    addTableNode(0, id, table, triggerSet.has(table) ? 'Trigger' : 'Input')
  }
  if (moreUpstreamTables.length > 0) {
    const id = 'asset:more:inputs'
    upstreamIds.add(id)
    addNode(0, {
      id,
      type: 'asset',
      position: { x: 0, y: 0 },
      className: 'nopan',
      draggable: false,
      selectable: false,
      deletable: false,
      style: { pointerEvents: 'all' },
      data: {
        role: 'Input',
        identifier: `+${moreUpstreamTables.length} more inputs: ${moreUpstreamTables.join(', ')}`,
        title: `+${moreUpstreamTables.length} more inputs`,
      },
    })
  }
  for (const name of connections) {
    const id = `asset:connection:${name}`
    upstreamIds.add(id)
    addNode(0, {
      id,
      type: 'asset',
      position: { x: 0, y: 0 },
      className: 'nopan',
      draggable: false,
      selectable: false,
      deletable: false,
      style: { pointerEvents: 'all' },
      data: { role: 'Connection', identifier: name, title: name },
    })
  }

  const hasUpstream = upstreamIds.size > 0
  const offset = hasUpstream ? 1 : 0

  // Task nodes at their topological depth.
  const taskColumn = new Map<string, number>()
  for (const task of tasks) {
    if (!taskColumn.has(task.name)) taskColumn.set(task.name, depth(task.name, new Set()) + offset)
  }
  for (const task of tasks) {
    const column = taskColumn.get(task.name) ?? offset
    const id = `task:${task.name}`
    addNode(column, {
      id,
      type: 'task',
      position: { x: column * COLUMN, y: 0 },
      className: 'nopan',
      draggable: false,
      selectable: false,
      deletable: false,
      style: { pointerEvents: 'all' },
      data: { name: task.name, kind: task.kind || 'Unknown', state: taskStates[task.name] },
    })
    for (const dep of task.dependsOn ?? []) {
      if (!taskNames.has(dep)) continue
      addEdge(`task:${dep}`, id, 'order')
    }
  }

  // Declared trigger tables start the root tasks; a connection feeds the tasks that name it.
  const rootTasks = tasks.filter(
    (task) => !(task.dependsOn ?? []).some((dep) => taskNames.has(dep)),
  )
  for (const table of triggerTables) {
    if (writers.has(table)) continue
    const source = `asset:trigger:${table}`
    if (!upstreamIds.has(source)) continue
    for (const task of rootTasks) addEdge(source, `task:${task.name}`, 'declared')
  }
  for (const task of tasks) {
    if (task.connection) addEdge(`asset:connection:${task.connection}`, `task:${task.name}`, 'declared')
  }

  // Written tables (declared and observed), deduplicated across tasks. At most
  // maxAssets individual output nodes are drawn; the rest are listed in a summary.
  const placedOutputs = new Set<string>()
  const outputTables = [...writers.keys(), ...pipelineOutputs.filter((table) => !writers.has(table))]
  const deepestTask = Math.max(offset, ...tasks.map((task) => taskColumn.get(task.name) ?? offset))
  const keptOutputTables = outputTables.slice(0, maxAssets)
  const moreOutputTables = outputTables.slice(maxAssets)
  for (const table of keptOutputTables) {
    const id = `asset:table:${table}`
    if (placedOutputs.has(id)) continue
    placedOutputs.add(id)
    const producers = writers.get(table) ?? []
    const column = producers.length
      ? Math.max(...producers.map((name) => taskColumn.get(name) ?? offset)) + 1
      : deepestTask + 1
    addTableNode(column, id, table, 'Table')
    for (const producer of producers) {
      addEdge(
        `task:${producer}`,
        id,
        declaredWrites.get(producer)?.has(table) ? 'declared' : 'observed',
      )
    }
    // A pipeline-level output with no producing task stays a standalone output node rather
    // than inventing an edge from every leaf task.
  }
  if (moreOutputTables.length > 0) {
    addNode(deepestTask + 1, {
      id: 'asset:more:outputs',
      type: 'asset',
      position: { x: 0, y: 0 },
      className: 'nopan',
      draggable: false,
      selectable: false,
      deletable: false,
      style: { pointerEvents: 'all' },
      data: {
        role: 'Table',
        identifier: `+${moreOutputTables.length} more tables: ${moreOutputTables.join(', ')}`,
        title: `+${moreOutputTables.length} more tables`,
      },
    })
  }

  // Observed reads: only tables attributed to a task get an edge; a table another task
  // writes feeds from its table node, otherwise from the upstream node. Pipeline-level
  // inputs without per-task attribution stay standalone input nodes, and edges to a node
  // hidden by the asset cap are omitted rather than left dangling.
  const inputSource = (table: string) =>
    writers.has(table) ? `asset:table:${table}` : `asset:trigger:${table}`
  for (const task of tasks) {
    for (const table of observedReads.get(task.name) ?? []) {
      const source = inputSource(table)
      if (!upstreamIds.has(source) && !placedOutputs.has(source)) continue
      addEdge(source, `task:${task.name}`, 'observed')
    }
  }

  // Lay each column out centre-aligned and vertically spaced in insertion order. On a narrow
  // screen the same columns stack top to bottom in one column, so the fitted graph stays
  // readable instead of being shrunk into a clipped three-column strip.
  const nodes: PipelineFlowNode[] = []
  if (vertical) {
    let row = 0
    for (const column of [...columns.keys()].sort((a, b) => a - b)) {
      for (const node of columns.get(column) ?? []) {
        nodes.push({
          ...node,
          position: { x: 0, y: row * NARROW_ROW },
        })
        row += 1
      }
    }
  } else {
    for (const column of [...columns.keys()].sort((a, b) => a - b)) {
      const items = columns.get(column) ?? []
      const top = ((items.length - 1) * ROW) / 2
      items.forEach((node, index) => {
        nodes.push({
          ...node,
          position: { x: column * COLUMN, y: index * ROW - top },
        })
      })
    }
  }
  return { nodes, edges }
}

const nodeTypes: NodeTypes = {
  asset: AssetView,
  task: TaskViewNode,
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

function AssetView({ data }: NodeProps<Node<AssetFlowData, 'asset'>>) {
  const shape =
    'flex min-h-16 w-[220px] flex-col justify-center gap-0.5 rounded-lg border border-border bg-bg-elev px-3 py-2 text-left'
    + ' focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent'
  const body = (
    <>
      <span className="text-xs font-medium uppercase tracking-wide text-text-mute">{data.role}</span>
      <span className="truncate font-mono text-xs font-semibold text-text" title={data.identifier}>
        {data.title}
      </span>
      {data.subtitle && <span className="truncate text-xs text-text-mute">{data.subtitle}</span>}
      <Handles />
    </>
  )
  if (data.to) {
    return (
      <Link
        to={data.to}
        className={`${shape} cursor-pointer transition-opacity hover:border-accent`}
        title={`${data.identifier} · open in the catalog`}
        aria-label={`${data.role} ${data.identifier}`}
      >
        {body}
      </Link>
    )
  }
  return (
    <div className={shape} title={data.identifier} aria-label={`${data.role} ${data.identifier}`}>
      {body}
    </div>
  )
}

function TaskViewNode({ data }: NodeProps<Node<TaskFlowData, 'task'>>) {
  const state = data.state
  return (
    <div
      role="button"
      tabIndex={0}
      title={data.name}
      aria-label={`Task ${data.name}`}
      className="flex min-h-16 w-[220px] cursor-pointer flex-col justify-center gap-1 rounded-lg border border-border bg-bg-elev px-3 py-2 text-left transition-opacity hover:border-accent focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent"
      onClick={() => data.onSelect?.()}
      onKeyDown={(event) => {
        if (event.key !== 'Enter' && event.key !== ' ') return
        event.preventDefault()
        data.onSelect?.()
      }}
    >
      <span className="truncate font-mono text-xs font-semibold text-text">{data.name}</span>
      <div className="flex flex-wrap items-center gap-1">
        <Badge variant="outline">{data.kind}</Badge>
        {state && <RunStateBadge state={state.state} />}
        {state && state.durationSeconds != null && (
          <span className="text-xs text-text-mute">{runDuration(state.durationSeconds)}</span>
        )}
      </div>
      <Handles />
    </div>
  )
}

export type PipelineFlowGraphProps = {
  pipeline: Pick<PipelineView, 'namespace' | 'name' | 'tasks' | 'triggers' | 'lastRun'>
  taskStates?: Record<string, TaskView>
  /** The run whose task instances are overlaid; null when the pipeline has no run yet. */
  runId?: string | null
  onSelectTask?: (taskName: string) => void
}

/** Refit after the flow answer changes the drawn nodes, so none end up clipped. */
function FitOnLayoutChange({ layoutKey }: { layoutKey: string }) {
  const { fitView } = useReactFlow()
  useEffect(() => {
    const frame = requestAnimationFrame(() => {
      void fitView({ padding: 0.03, maxZoom: 1 })
    })
    return () => cancelAnimationFrame(frame)
  }, [fitView, layoutKey])
  return null
}

export default function PipelineFlowGraph({
  pipeline,
  taskStates = {},
  runId = null,
  onSelectTask,
}: PipelineFlowGraphProps) {
  const flowQuery = useQuery({
    queryKey: ['pipeline-flow', pipeline.namespace, pipeline.name],
    queryFn: () => api.pipelineFlow(pipeline.namespace, pipeline.name),
    retry: false,
  })
  // A missing or failed flow response leaves the declared graph in place.
  const flow = flowQuery.data ?? null
  const narrow = useNarrowViewport()
  const maxAssets = narrow ? NARROW_FLOW_ASSETS : MAX_FLOW_ASSETS
  const laid = useMemo(
    () => buildPipelineFlow(pipeline, taskStates, flow, maxAssets, narrow),
    [pipeline, taskStates, flow, maxAssets, narrow],
  )
  const layoutKey = useMemo(
    () =>
      `${narrow}:${laid.nodes
        .map((node) => `${node.id}@${node.position.x},${node.position.y}`)
        .join('|')}`,
    [laid, narrow],
  )
  const nodes = useMemo<PipelineFlowNode[]>(
    () =>
      laid.nodes.map((node) =>
        node.type === 'task'
          ? {
              ...node,
              data: {
                ...node.data,
                onSelect: onSelectTask ? () => onSelectTask(node.data.name) : undefined,
              },
            }
          : node,
      ),
    [laid, onSelectTask],
  )
  const shownRun =
    runId == null ? 'No runs yet' : runId === pipeline.lastRun?.runId ? 'Latest run' : 'Selected run'

  return (
    <div className="space-y-2">
      {flowQuery.isPending && (
        <p role="note" className="text-xs text-text-mute">Loading observed flow…</p>
      )}
      {flowQuery.isError && (
        <div className="space-y-1">
          <p className="text-xs text-text-mute">Showing declared flow only.</p>
          <ErrorBox error={flowQuery.error} onRetry={() => void flowQuery.refetch()} />
        </div>
      )}
      {flow && typeof flow.days === 'number' && (
        <p role="note" className="text-xs text-text-mute">
          Observed in the last {flow.days} days.
          {flow.truncated
            ? ` Showing a subset of the observed flow from the last ${flow.days} days.`
            : ''}
        </p>
      )}
      <div
        className={`overflow-hidden rounded-lg border border-border bg-bg-soft/30 ${
          narrow ? 'h-[540px]' : 'h-[360px]'
        }`}
      >
        <ReactFlowProvider>
          <FlowVerticalContext.Provider value={narrow}>
            <FitOnLayoutChange layoutKey={layoutKey} />
            <ReactFlow
              nodes={nodes}
              edges={laid.edges}
              nodeTypes={nodeTypes}
              className="lineage-flow"
              fitView
              fitViewOptions={{ padding: '3%', maxZoom: 1 }}
              minZoom={narrow ? 0.1 : 0.3}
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
        <p>
          Task statuses: <span className="text-text-dim">{shownRun}</span>
        </p>
        <p>Solid line: task order · Long dashes: declared data flow · Short dashes: observed data flow</p>
      </div>
    </div>
  )
}

/** The List half of the Tasks card: each task with its kind, version and parameters as text. */
export function PipelineTaskList({ tasks }: { tasks: PipelineTaskSpec[] }) {
  return (
    <ul className="mt-3 space-y-2 text-sm">
      {tasks.map((task, index) => {
        const params = task.kind === 'python' ? task.pythonParams : task.notebookParams
        const stored = Object.entries(params ?? {}).sort(([a], [b]) => a.localeCompare(b))
        return (
          <li key={`${task.name}-${index}`} className="min-w-0">
            <div className="flex flex-wrap items-baseline gap-2">
              <span className="font-mono text-xs break-all">{task.name}</span>
              <span className="badge border-border bg-bg-soft text-text-dim">{task.kind || 'Unknown'}</span>
            </div>
            {task.kind === 'notebook' && (task.notebook || task.objectVersion) && (
              <p className="mt-0.5 text-text-dim break-words">
                Notebook <span className="font-mono text-xs break-all">{task.notebook || '—'}</span>
                {' · '}version <span className="font-mono text-xs">{shortVersion(task.objectVersion)}</span>
                {task.connection && (
                  <>
                    {' · '}connection{' '}
                    <span className="font-mono text-xs">{task.connection}</span>
                  </>
                )}
              </p>
            )}
            {task.kind === 'python' && (task.pythonFile || task.pythonObjectVersion) && (
              <p className="mt-0.5 text-text-dim break-words">
                Python <span className="font-mono text-xs break-all">{task.pythonFile || '—'}</span>
                {' · '}version <span className="font-mono text-xs">{shortVersion(task.pythonObjectVersion)}</span>
              </p>
            )}
            {task.kind === 'dbt' && task.dbtProject && (
              <p className="mt-0.5 text-xs text-text-dim break-words">
                dbt {task.dbtProject}
                {task.dbtSelect ? ` · ${task.dbtSelect}` : ''}
              </p>
            )}
            {task.kind === 'spark-pipeline' && task.project && (
              <p className="mt-0.5 text-xs text-text-dim break-words">
                Spark <span className="font-mono break-all">{task.project}</span>
                {task.refresh === 'full' ? ' · full refresh' : ' · incremental'}
              </p>
            )}
            {stored.length > 0 && (
              <dl className="mt-1 grid grid-cols-[auto_minmax(0,1fr)] gap-x-3 gap-y-0.5 text-xs">
                {stored.map(([paramName, value]) => (
                  <Fragment key={paramName}>
                    <dt className="font-mono text-text-mute break-all">{paramName}</dt>
                    <dd className="font-mono text-text-dim break-all">{value}</dd>
                  </Fragment>
                ))}
              </dl>
            )}
          </li>
        )
      })}
    </ul>
  )
}
