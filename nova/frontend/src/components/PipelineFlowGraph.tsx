import { Fragment, useMemo } from 'react'
import { Link } from 'react-router-dom'
import {
  Controls,
  Handle,
  MarkerType,
  Position,
  ReactFlow,
  ReactFlowProvider,
  type Edge,
  type Node,
  type NodeProps,
  type NodeTypes,
} from '@xyflow/react'
import '@xyflow/react/dist/style.css'
import type { PipelineTaskSpec, PipelineView, TaskView } from '../api'
import { shortVersion } from '../format'
import { Badge } from '@/components/ui/badge'
import { RunStateBadge, runDuration } from '../routes/Pipelines'

/**
 * The Flow view of one pipeline: upstream trigger tables and connections on the left, tasks
 * connected by `dependsOn` in the middle, and written tables on the right. Positions come from
 * a pure left-to-right layout (column 0 upstream, then task depth, then outputs), so no layout
 * library is needed. The latest or selected run's task instances overlay the task nodes.
 */

export type AssetRole = 'Trigger' | 'Connection' | 'Table'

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

type TableParts = { catalog: string; schema: string; table: string }

function splitTable(identifier: string): TableParts | null {
  const parts = identifier.split('.')
  if (parts.length !== 3 || parts.some((part) => !part)) return null
  return { catalog: parts[0], schema: parts[1], table: parts[2] }
}

function catalogPath(parts: TableParts): string {
  return `/catalog?${new URLSearchParams({ catalog: parts.catalog, ns: parts.schema, tbl: parts.table })}`
}

/** Deterministic left-to-right nodes and edges for a pipeline and the overlaid task states. */
export function buildPipelineFlow(
  pipeline: Pick<PipelineView, 'tasks' | 'triggers'>,
  taskStates: Record<string, TaskView> = {},
): { nodes: PipelineFlowNode[]; edges: PipelineFlowEdge[] } {
  const tasks = pipeline.tasks ?? []
  const taskNames = new Set(tasks.map((task) => task.name))

  // Written tables, and every task that produces each one.
  const writers = new Map<string, string[]>()
  for (const task of tasks) {
    for (const table of task.writes ?? []) {
      if (!table) continue
      const list = writers.get(table) ?? []
      if (!list.includes(task.name)) list.push(task.name)
      writers.set(table, list)
    }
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
  const addEdge = (source: string, target: string, dataFlow: boolean) => {
    const key = `${source}->${target}`
    if (edgeKeys.has(key)) return
    edgeKeys.add(key)
    edges.push({
      id: key,
      source,
      target,
      type: 'default',
      style: dataFlow
        ? { stroke: 'rgb(var(--c-accent))', strokeWidth: 1.5, strokeDasharray: '5 4' }
        : { stroke: 'rgb(var(--c-text-dim))', strokeWidth: 1.5 },
      markerEnd: {
        type: MarkerType.ArrowClosed,
        width: 16,
        height: 16,
        color: dataFlow ? 'rgb(var(--c-accent))' : 'rgb(var(--c-text-dim))',
      },
    })
  }

  // Upstream assets: trigger tables (unless a task writes that table) then task connections.
  const triggerTables: string[] = []
  for (const trigger of pipeline.triggers ?? []) {
    for (const table of trigger.tablesUpdated ?? []) {
      if (table && !triggerTables.includes(table)) triggerTables.push(table)
    }
  }
  const connections: string[] = []
  for (const task of tasks) {
    if (task.connection && !connections.includes(task.connection)) connections.push(task.connection)
  }
  const upstreamIds = new Set<string>()
  for (const table of triggerTables) {
    if (writers.has(table)) continue
    const id = `asset:trigger:${table}`
    upstreamIds.add(id)
    const parts = splitTable(table)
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
        role: 'Trigger',
        identifier: table,
        title: table,
        to: parts && parts.catalog ? catalogPath(parts) : undefined,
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
      addEdge(`task:${dep}`, id, false)
    }
  }

  // Upstream trigger tables start the root tasks; a connection feeds the tasks that name it.
  const rootTasks = tasks.filter(
    (task) => !(task.dependsOn ?? []).some((dep) => taskNames.has(dep)),
  )
  for (const table of triggerTables) {
    if (writers.has(table)) continue
    for (const task of rootTasks) addEdge(`asset:trigger:${table}`, `task:${task.name}`, true)
  }
  for (const task of tasks) {
    if (task.connection) addEdge(`asset:connection:${task.connection}`, `task:${task.name}`, true)
  }

  // Written tables, deduplicated across tasks and against trigger tables.
  const placedOutputs = new Set<string>()
  for (const [table, producers] of writers) {
    const id = `asset:table:${table}`
    if (placedOutputs.has(id)) continue
    placedOutputs.add(id)
    const column =
      Math.max(...producers.map((name) => taskColumn.get(name) ?? offset)) + 1
    const parts = splitTable(table)
    addNode(column, {
      id,
      type: 'asset',
      position: { x: column * COLUMN, y: 0 },
      className: 'nopan',
      draggable: false,
      selectable: false,
      deletable: false,
      style: { pointerEvents: 'all' },
      data: {
        role: 'Table',
        identifier: table,
        title: parts ? `${parts.schema}.${parts.table}` : table,
        subtitle: parts?.catalog || undefined,
        to: parts ? catalogPath(parts) : undefined,
      },
    })
    for (const producer of producers) addEdge(`task:${producer}`, id, true)
  }

  // Lay each column out centre-aligned and vertically spaced in insertion order.
  const nodes: PipelineFlowNode[] = []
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
  return { nodes, edges }
}

const nodeTypes: NodeTypes = {
  asset: AssetView,
  task: TaskViewNode,
}

function Handles() {
  return (
    <>
      <Handle type="target" position={Position.Left} isConnectable={false} style={{ opacity: 0 }} />
      <Handle type="source" position={Position.Right} isConnectable={false} style={{ opacity: 0 }} />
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
  pipeline: Pick<PipelineView, 'tasks' | 'triggers' | 'lastRun'>
  taskStates?: Record<string, TaskView>
  /** The run whose task instances are overlaid; null when the pipeline has no run yet. */
  runId?: string | null
  onSelectTask?: (taskName: string) => void
}

export default function PipelineFlowGraph({
  pipeline,
  taskStates = {},
  runId = null,
  onSelectTask,
}: PipelineFlowGraphProps) {
  const laid = useMemo(() => buildPipelineFlow(pipeline, taskStates), [pipeline, taskStates])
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
    runId == null ? 'No runs yet' : runId === pipeline.lastRun?.runId ? 'Latest run' : `Run ${runId}`

  return (
    <div className="space-y-2">
      <div className="h-[360px] overflow-hidden rounded-lg border border-border bg-bg-soft/30">
        <ReactFlowProvider>
          <ReactFlow
            nodes={nodes}
            edges={laid.edges}
            nodeTypes={nodeTypes}
            className="lineage-flow"
            fitView
            fitViewOptions={{ padding: '3%', maxZoom: 1 }}
            minZoom={0.3}
            maxZoom={1.5}
            nodesDraggable={false}
            nodesConnectable={false}
            proOptions={{ hideAttribution: true }}
          >
            <Controls showInteractive={false} position="bottom-left" />
          </ReactFlow>
        </ReactFlowProvider>
      </div>
      <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-text-mute">
        <p>
          Task statuses: <span className="text-text-dim">{shownRun}</span>
        </p>
        <p>Solid line: task order · Dashed line: data flow</p>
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
