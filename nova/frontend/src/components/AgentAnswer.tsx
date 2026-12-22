/**
 * One Agent answer, drawn the same way in the panel and on the full-screen page
 * (stardelt/stardelt#2467, D1).
 *
 * The order is the order a person reads it in: the words, the statement that was only
 * drafted, the **Result** the last `sql_read` step read, the statement itself as a closed
 * disclosure, its sources when there are any, and one muted row of actions — **Worked**,
 * **Thinking**, the votes and who answered. Nothing here runs a statement: it opens in the
 * SQL editor, and the person decides there.
 *
 * While a question runs the same card shows the steps as they stream in and how long the
 * wait has been (D4); the Stop button that ends it sits in [`AgentComposer`].
 */
import { useEffect, useState } from 'react'
import { Link, useNavigate } from 'react-router-dom'
import { useQueryClient } from '@tanstack/react-query'
import { toast } from 'sonner'
import {
  ApiError,
  api,
  errorMessage,
  type AskActionResult,
  type AskAnswer,
  type AskPendingAction,
  type AskPlanStep,
  type AskStep,
  type AskStepOutcome,
  type AskTaskBudgetStatus,
} from '../api'
import { cellText } from '../agentThread'
import { tokenizeSql } from '../sqlHighlight'
import { TOKEN_CLASS } from '../sqlTokens'
import { Markdown } from './Markdown'
import { ConfirmNameField } from './ConfirmName'
import { SqlRunBlock } from './SqlRunBlock'
import { Button, buttonVariants } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { Table, TableHeader, TableBody, TableRow, TableHead, TableCell } from '@/components/ui/table'
import { Collapsible, CollapsibleTrigger, CollapsibleContent } from '@/components/ui/collapsible'
import {
  DropdownMenu,
  DropdownMenuTrigger,
  DropdownMenuContent,
  DropdownMenuItem,
} from '@/components/ui/dropdown-menu'
import { NativeSelect, NativeSelectOption } from '@/components/ui/native-select'
import { useMenuFirstItemFocus } from '../hooks'

/** How many result rows the card shows before **Show all**; a `sql_read` keeps at most 50. */
const RESULT_ROWS = 10
/** How many rows a step carries at most: **Show all** stops here. */
const RESULT_MAX = 50

/** The last `sql_read` step of an answer: the one the **Result** draws. */
function lastRead(steps: AskStep[]): AskStep | undefined {
  const reads = steps.filter(step => step.tool === 'sql_read')
  return reads[reads.length - 1]
}

/** The rows the answer's last `sql_read` step read, or `null` when it read none. */
function resultRows(steps: AskStep[]): unknown[] | null {
  const rows = lastRead(steps)?.rows
  return Array.isArray(rows) && rows.length > 0 ? rows : null
}

/** The column names a step's result carried, or `undefined` for a step without them (D3). */
function stepColumns(step: AskStep | undefined): string[] | null {
  const columns = step?.columns
  return Array.isArray(columns) && columns.length > 0 ? columns : null
}

/** A step's summary without the tool name it usually repeats (`sql_read: 2 rows`). */
function summaryOf(step: AskStep): string {
  const prefix = `${step.tool}: `
  return step.summary.startsWith(prefix) ? step.summary.slice(prefix.length) : step.summary
}

/** Whole seconds a live answer has been running, from zero. */
function useElapsed(active: boolean): number {
  const [seconds, setSeconds] = useState(0)
  useEffect(() => {
    if (!active) return
    setSeconds(0)
    const ticker = setInterval(() => setSeconds(value => value + 1), 1000)
    return () => clearInterval(ticker)
  }, [active])
  return seconds
}

/** Whether an answer used up its task budget: model, tool, plan or time limit reached. */
function budgetExhausted(budget?: AskTaskBudgetStatus | null): boolean {
  if (!budget) return false
  const { used, limits } = budget
  return used.modelCalls >= limits.maxModelCalls
    || used.toolCalls >= limits.maxToolCalls
    || used.proposals >= limits.maxProposals
    || Math.floor(used.elapsedSeconds / 60) >= limits.maxMinutes
}

/** The task budget line, shared by a running turn and an exhausted answer. */
function BudgetLine({ budget }: { budget: AskTaskBudgetStatus }) {
  const left = Math.max(0, budget.limits.maxMinutes - Math.floor(budget.used.elapsedSeconds / 60))
  return (
    <p className="text-xs text-text-mute" data-testid="agent-budget">
      Model {budget.used.modelCalls}/{budget.limits.maxModelCalls} · tools {budget.used.toolCalls}/{budget.limits.maxToolCalls} · plans {budget.used.proposals}/{budget.limits.maxProposals} · {left} min left
    </p>
  )
}

/** One tool call the agent made: the tool in mono, its summary, and its rows, folded. */
function StepRow({ step }: { step: AskStep }) {
  const rows = Array.isArray(step.rows) ? step.rows : []
  const columns = stepColumns(step)
  return (
    <li className="space-y-1" data-testid="agent-step" data-tool={step.tool}>
      <div className="flex flex-wrap items-baseline gap-x-2">
        <span className="font-mono text-[11px] text-text-mute">{step.tool}</span>
        <span className="break-words text-xs">{summaryOf(step)}</span>
      </div>
      {rows.length > 0 && (
        <details className="text-xs text-text-dim" data-testid="agent-step-rows">
          <summary className="w-fit cursor-pointer text-text-mute">{rows.length} row{rows.length === 1 ? '' : 's'}</summary>
          <div className="mt-1 overflow-x-auto">
            <table className="border-collapse text-[11px]">
              {columns && (
                <thead>
                  <tr>
                    {columns.map((name, index) => (
                      <th key={index} className="border border-border px-2 py-1 text-left font-semibold">{name}</th>
                    ))}
                  </tr>
                </thead>
              )}
              <tbody>
                {rows.slice(0, RESULT_ROWS).map((row, rowIndex) => (
                  <tr key={rowIndex}>
                    {Array.isArray(row)
                      ? row.map((cell, cellIndex) => (
                        <td key={cellIndex} className="border border-border px-1 align-top">{cellText(cell)}</td>
                      ))
                      : <td className="border border-border px-1">{cellText(row)}</td>}
                  </tr>
                ))}
              </tbody>
            </table>
            {rows.length > RESULT_ROWS && (
              <p className="pt-1 text-[11px] text-text-mute">and {rows.length - RESULT_ROWS} more rows</p>
            )}
          </div>
        </details>
      )}
    </li>
  )
}

/** The answers' rows as a table: the first ten, then all up to the fifty the step carries. */
function ResultTable({ rows, columns }: { rows: unknown[]; columns?: string[] | null }) {
  const [shown, setShown] = useState(RESULT_ROWS)
  const visible = rows.slice(0, Math.min(shown, RESULT_MAX))
  return (
    <div className="space-y-1" data-testid="agent-result">
      <p className="text-xs text-text-dim">Result</p>
      <Table className="border-collapse text-xs" data-testid="agent-result-table">
        {columns && columns.length > 0 && (
          <TableHeader>
            <TableRow>
              {columns.map((name, index) => (
                <TableHead key={index} className="border border-border px-2 py-1 text-left font-semibold">{name}</TableHead>
              ))}
            </TableRow>
          </TableHeader>
        )}
        <TableBody>
          {visible.map((row, rowIndex) => (
            <TableRow key={rowIndex}>
              {Array.isArray(row)
                ? row.map((cell, cellIndex) => (
                  <TableCell key={cellIndex} className="border border-border px-2 py-1 align-top">{cellText(cell)}</TableCell>
                ))
                : <TableCell className="border border-border px-2 py-1">{cellText(row)}</TableCell>}
            </TableRow>
          ))}
        </TableBody>
      </Table>
      <div className="flex items-center gap-2">
        {shown < Math.min(rows.length, RESULT_MAX) && (
          <Button variant="raised" type="button" size="xs" onClick={() => setShown(RESULT_MAX)}>
            Show all
          </Button>
        )}
        <span className="text-xs text-text-mute">{rows.length} rows</span>
      </div>
    </div>
  )
}

/** One answer: the words, the result, the statement, the sources and one action row. */
export function AgentAnswer({ answer, question = '', onVote, live, liveBudget, onContinueInWorkspace, continuingInWorkspace }: {
  answer?: AskAnswer
  /** The question that was answered, the default for **Mark as verified**. */
  question?: string
  /** Called after a vote reached the answer's `model_call` row. */
  onVote?: (vote: 'up' | 'down') => void
  /** The steps of a running answer, shown as they stream in (D4); `undefined` when not running. */
  live?: AskStep[]
  /** The task budget of a running answer, shown live; `undefined` before the first event. */
  liveBudget?: AskTaskBudgetStatus
  /** Hand an inline budget-exhausted answer off to the managed pod (#3729). */
  onContinueInWorkspace?: () => void
  /** A hand-off to the managed pod is starting or streaming. */
  continuingInWorkspace?: boolean
}) {
  const navigate = useNavigate()
  const [vote, setVote] = useState<'up' | 'down' | null>(null)
  const [voteError, setVoteError] = useState<string | null>(null)
  const [verifying, setVerifying] = useState(false)
  const [verifiedOn, setVerifiedOn] = useState<string | null>(null)
  const [verifyError, setVerifyError] = useState<string | null>(null)
  const [verifyQuestion, setVerifyQuestion] = useState('')
  const [verifyTable, setVerifyTable] = useState('')
  const [savingVerify, setSavingVerify] = useState(false)
  const seconds = useElapsed(live !== undefined)
  const menu = useMenuFirstItemFocus<HTMLDivElement>()

  async function copy(text: string) {
    try {
      await navigator.clipboard.writeText(text)
      toast.success('Copied')
    } catch {
      // Clipboard access can be refused (insecure origin, permissions); nothing to report.
    }
  }

  const label = (table: AskAnswer['tables'][number]) =>
    `${table.catalog}.${table.namespace}.${table.table}`

  async function castVote(upOrDown: 'up' | 'down') {
    const callId = answer?.callId
    if (callId == null) return
    try {
      await api.askFeedback(callId, upOrDown)
      setVote(upOrDown)
      setVoteError(null)
      onVote?.(upOrDown)
    } catch (e) {
      setVoteError(errorMessage(e))
    }
  }

  async function saveVerified() {
    if (answer?.sql == null) return
    const table = answer.tables.find((t) => label(t) === verifyTable)
    if (!table) return
    setSavingVerify(true)
    setVerifyError(null)
    try {
      await api.createVerifiedQuery(
        table.namespace,
        table.table,
        { question: verifyQuestion.trim(), sql: answer.sql },
        table.catalog,
      )
      setVerifiedOn(label(table))
      setVerifying(false)
    } catch (e) {
      setVerifyError(errorMessage(e))
    } finally {
      setSavingVerify(false)
    }
  }

  const steps = answer?.steps ?? live ?? []
  const last = answer ? lastRead(steps) : undefined
  const rows = answer ? resultRows(steps) : null
  const sql = answer?.sql ?? null

  return (
    <div className="space-y-2 text-sm" data-testid="agent-answer">
      {(answer || live !== undefined) && (
        <div className="flex flex-wrap items-center gap-x-2 gap-y-1 text-xs text-text-mute">
          {answer && (answer.mode === 'ask' || answer.mode === 'agent') && (
            <Badge
              variant="outline"
              className="border-border bg-bg-soft text-text-dim"
              data-testid="agent-mode-badge"
            >{answer.mode === 'ask' ? 'Ask' : 'Agent'}</Badge>
          )}
          {answer && (
            <span>
              answered by {answer.model || answer.endpoint}
              {(answer.tried?.length ?? 0) > 1 && ` after ${answer.tried[0]} failed`}
            </span>
          )}
          {steps.length > 0 && (
            <details data-testid="agent-worked">
              <summary className="w-fit cursor-pointer" data-testid="agent-worked-toggle">Worked · {steps.length} step{steps.length === 1 ? '' : 's'}</summary>
              <ol className="mt-2 space-y-2" data-testid="agent-steps">
                {steps.map((step, index) => <StepRow key={index} step={step} />)}
              </ol>
            </details>
          )}
          {live !== undefined && <span>· {seconds} s</span>}
        </div>
      )}
      {answer && (answer.mode === 'sql'
        ? <p>{answer.sentence}</p>
        : (
          <Markdown
            text={answer.text ?? answer.sentence ?? ''}
            renderCode={(lang, code) => (lang === 'sql' ? <SqlRunBlock sql={code} /> : undefined)}
          />
        ))}

      {answer?.mode === 'sql' && (
        <p className="text-xs text-text-mute">SQL only: this model cannot use tools.</p>
      )}

      {answer?.explain === 'passed' && <p className="text-xs text-ok">✓ Checked: EXPLAIN passed as you</p>}
      {answer?.explain === 'failed' && (
        <p className="text-xs text-bad">✕ Not runnable: {answer.error}. The model tried twice.</p>
      )}

      {answer && onContinueInWorkspace && budgetExhausted(answer.budget) && (
        <div className="flex flex-wrap items-center gap-2" data-testid="agent-continue">
          {answer.budget && <BudgetLine budget={answer.budget} />}
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={continuingInWorkspace}
            onClick={onContinueInWorkspace}
          >{continuingInWorkspace ? 'Continuing…' : 'Continue in my workspace'}</Button>
        </div>
      )}

      {answer?.pendingAction && answer.mode !== 'ask' && (
        <PendingCard action={answer.pendingAction} initial={answer.actionOutcome} />
      )}

      {answer?.draftSql && (
        <div className="space-y-2" data-testid="ask-draft">
          <p className="text-xs text-warn">Not run — review it, then run it yourself</p>
          <pre
            data-testid="ask-draft-sql"
            className="whitespace-pre-wrap break-words rounded-[10px] border border-border bg-bg-soft/60 p-3 font-mono text-xs"
          >
            {tokenizeSql(answer.draftSql).map((token, i) => (
              <span key={i} data-token={token.kind} className={TOKEN_CLASS[token.kind]}>{token.text}</span>
            ))}
          </pre>
          <div className="flex items-center gap-2">
            <Button variant="raised" type="button" size="xs" onClick={() => void copy(answer.draftSql ?? '')}>
              Copy
            </Button>
            <Button
              type="button"
              size="sm"
              variant={sql !== null ? undefined : 'raised'}
              data-testid="ask-draft-open"
              onClick={() => navigate(`/query?sql=${encodeURIComponent(answer.draftSql ?? '')}`)}
            >Open in SQL editor</Button>
          </div>
        </div>
      )}

      {rows && <ResultTable rows={rows} columns={stepColumns(last)} />}

      {sql !== null && (
        <Collapsible data-testid="ask-sql-details">
          <CollapsibleTrigger
            className="w-fit cursor-pointer text-xs text-text-dim"
            data-testid="ask-sql-toggle"
          >SQL</CollapsibleTrigger>
          {/* The statement itself, with **Run** for a read: its result appears under it (#2469). */}
          <CollapsibleContent keepMounted>
            <div className="mt-1">
              <SqlRunBlock sql={sql} statementTestId="ask-sql" />
            </div>
          </CollapsibleContent>
        </Collapsible>
      )}

      {answer && answer.tables.length > 0 && (
        <div className="space-y-1">
          <div className="text-xs text-text-dim">Sources</div>
          <div className="flex flex-wrap gap-x-3 gap-y-1">
            {answer.tables.map(table => (
              <Link
                key={`${table.catalog}.${table.namespace}.${table.table}`}
                className="text-xs text-accent hover:underline"
                to={`/catalog?${new URLSearchParams({ catalog: table.catalog, ns: table.namespace, tbl: table.table }).toString()}`}
              >{`${table.catalog}.${table.namespace}.${table.table}`}</Link>
            ))}
          </div>
        </div>
      )}

      {verifying && answer?.sql != null && (
        <form
          className="space-y-2 rounded-[10px] border border-border bg-bg-soft/60 p-3"
          onSubmit={(e) => {
            e.preventDefault()
            void saveVerified()
          }}
        >
          <label className="block text-xs text-text-dim" htmlFor="verify-table">Table</label>
          <NativeSelect
            id="verify-table"
            className="w-full"
            value={verifyTable}
            onChange={(e) => setVerifyTable(e.target.value)}
          >
            {answer.tables.map((table) => (
              <NativeSelectOption key={label(table)} value={label(table)}>{label(table)}</NativeSelectOption>
            ))}
          </NativeSelect>
          <label className="block text-xs text-text-dim" htmlFor="verify-question">Question</label>
          <input
            id="verify-question"
            className="input w-full"
            maxLength={500}
            value={verifyQuestion}
            onChange={(e) => setVerifyQuestion(e.target.value)}
          />
          <p className="text-xs text-text-dim">The statement above is stored as this question&rsquo;s verified answer.</p>
          {verifyError && <p className="text-xs text-bad">{verifyError}</p>}
          <div className="flex items-center gap-2">
            <Button type="submit" size="sm" disabled={savingVerify || verifyQuestion.trim() === ''}>
              {savingVerify ? 'Saving…' : 'Save verified query'}
            </Button>
            <Button variant="raised" type="button" size="sm" onClick={() => setVerifying(false)}>Cancel</Button>
          </div>
        </form>
      )}

      {verifiedOn !== null && <p className="text-xs text-ok">Verified on {verifiedOn}</p>}

      {live !== undefined && (
        <div className="space-y-1" data-testid="agent-live">
          {live.length > 0 && (
            <ol className="space-y-2" data-testid="agent-steps">
              {live.map((step, index) => <StepRow key={index} step={step} />)}
            </ol>
          )}
          {(() => {
            const budget = liveBudget ?? answer?.budget
            if (!budget) return null
            return <BudgetLine budget={budget} />
          })()}
          <p
            role="status"
            className="flex items-center gap-2 text-xs text-text-mute"
            data-testid="agent-working"
          >
            <span className="inline-block h-2 w-2 animate-pulse rounded-full bg-accent" aria-hidden="true" />
            working… {seconds} s
          </p>
        </div>
      )}

      {answer && (
        <div className="flex flex-wrap items-center gap-x-3 gap-y-1 pt-1 text-xs text-text-mute" data-testid="agent-actions">
          {answer.thinking && (
            <details data-testid="agent-thinking">
              <summary className="w-fit cursor-pointer">Thinking</summary>
              <pre className="mt-1 max-h-64 overflow-auto whitespace-pre-wrap text-xs text-text-mute">{answer.thinking}</pre>
            </details>
          )}
          {answer.sql != null && verifiedOn === null && answer.tables.length > 0 && (
            <DropdownMenu onOpenChange={menu.onOpenChange}>
              <DropdownMenuTrigger
                type="button"
                className={buttonVariants({ variant: 'raised', size: 'sm' })}
                aria-label="More actions"
              >⋯</DropdownMenuTrigger>
              <DropdownMenuContent
                ref={menu.ref}
                align="end"
                aria-label="More actions"
              >
                <DropdownMenuItem
                  onClick={() => {
                    setVerifyError(null)
                    setVerifyQuestion(question)
                    setVerifyTable(label(answer.tables[0]))
                    setVerifying(true)
                  }}
                >Mark as verified</DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>
          )}
          {answer.callId != null && (
            <>
              <Button variant="raised"
                type="button"
                size="sm"
                aria-label="This answer helped"
                aria-pressed={vote === 'up'}
                disabled={vote != null}
                onClick={() => void castVote('up')}
              >👍</Button>
              <Button variant="raised"
                type="button"
                size="sm"
                aria-label="This answer was wrong"
                aria-pressed={vote === 'down'}
                disabled={vote != null}
                onClick={() => void castVote('down')}
              >👎</Button>
            </>
          )}
        </div>
      )}
      {voteError && <p className="text-xs text-bad">{voteError}</p>}
    </div>
  )
}

/**
 * The card's header follows the outcome (#2494, D1): a decision the person made must not sit
 * under "Not run — you decide". The outcome line at the foot stays the detail.
 */
const HEADER: Record<'pending' | 'approved' | 'rejected' | 'failed' | 'expired', { text: string; text_class: string; box: string }> = {
  pending: { text: 'Not run — you decide', text_class: 'text-warn', box: 'border-warn/40 bg-warn/5' },
  approved: { text: 'Ran as you', text_class: 'text-ok', box: 'border-ok/40 bg-ok/5' },
  rejected: { text: 'Rejected — nothing ran', text_class: 'text-text-dim', box: 'border-border' },
  failed: { text: 'Failed — the engine refused it', text_class: 'text-bad', box: 'border-red-400/40 bg-red-400/5' },
  expired: { text: 'Expired — nothing ran', text_class: 'text-text-dim', box: 'border-border' },
}

/**
 * The Agent's proposed plan (stardelt/stardelt#2877; D6 of #2417 for the single change):
 * the numbered steps, why, and two buttons. Nothing ran until Approve, which runs the
 * steps in order **as the person** — the engine, the catalog and the pipeline view decide
 * whether they may. After a decision the card keeps each step's outcome.
 */
export function PendingCard({ action, initial }: { action: AskPendingAction; initial?: AskActionResult | null }) {
  const queryClient = useQueryClient()
  // Restored from History, the card opens on the decision already taken (#2511, D3).
  const [result, setResult] = useState<AskActionResult | null>(initial ?? null)
  const [error, setError] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)
  // A refusal the API will repeat (gone, decided, not yours): the buttons go away.
  const [closed, setClosed] = useState(false)
  // What the person typed for each destructive step's typed confirmation, by step index.
  const [confirmTyped, setConfirmTyped] = useState<Record<number, string>>({})
  // The window closes on its own: the card re-renders at `expiresAt`, with no click (#2563, D3).
  const [now, setNow] = useState(() => Date.now())
  // Whole minutes left, never negative: the API refuses an expired proposal with a 410.
  const minutes = Math.max(0, Math.ceil((Date.parse(action.expiresAt) - Date.now()) / 60_000))
  // A proposal whose window passed cannot be decided: the card says so instead of the buttons.
  const expired = Date.parse(action.expiresAt) <= now

  useEffect(() => {
    if (result !== null) return
    const left = Date.parse(action.expiresAt) - Date.now()
    if (left <= 0) return
    const timer = setTimeout(() => setNow(Date.now()), left + 50)
    return () => clearTimeout(timer)
  }, [action.expiresAt, result])

  async function decide(decision: 'approve' | 'reject') {
    if (busy) return
    setBusy(true)
    setError(null)
    try {
      const answer = decision === 'approve'
        ? await api.askActionApprove(action.id)
        : await api.askActionReject(action.id)
      setResult(answer)
    } catch (e) {
      setError(errorMessage(e))
      if (e instanceof ApiError && [404, 409, 410].includes(e.status)) setClosed(true)
    } finally {
      // An approved plan may have started a continuation run: the panel or page reattaches
      // to it and shows the read-back answer (#3820).
      void queryClient.invalidateQueries({ queryKey: ['ask-runs'] })
      setBusy(false)
    }
  }

  // `Approved · <n> rows`: an `INSERT` answers one row whose single cell is the count, a
  // `SELECT`-shaped change answers its rows. A plan answers `{"steps": [...]}`; an older
  // single change answers the engine's result object directly.
  const changed = rowsSummary(result)
  const tone = result?.status ?? (expired ? 'expired' : 'pending')
  const header = HEADER[tone]
  // The plan, oldest first. Older answers (and History) carry no `steps`: the one
  // statement is the one step, so #2417's card keeps working.
  const planSteps: AskPlanStep[] = action.steps?.length
    ? action.steps
    : action.statement
      ? [{
          kind: 'sql',
          class: 'data',
          argumentsSha256: '',
          sql: action.statement,
          tool: null,
          arguments: null,
          target: null,
          object: null,
        }]
      : []
  const confirmName = (step: AskPlanStep) => (step.object ?? step.target ?? '').trim()
  const confirmed = planSteps.every((step, index) =>
    step.class !== 'destructive'
    || (confirmName(step) !== '' && (confirmTyped[index] ?? '').trim() === confirmName(step)),
  )
  const pipelineStarts = planSteps.filter(step => step.tool === 'pipeline_start').length
  const outcomes = Array.isArray((result?.result as { steps?: unknown } | null | undefined)?.steps)
    ? (result?.result as { steps: AskStepOutcome[] }).steps
    : null

  return (
    <div
      className={`space-y-2 rounded-[10px] border p-3 ${header.box}`}
      data-testid="ask-proposal"
      data-state={tone}
    >
      <p className={`text-xs ${header.text_class}`}>{header.text}</p>
      <ol className="space-y-2" data-testid="ask-proposal-steps">
        {planSteps.map((step, index) => (
          <li
            key={index}
            className={`space-y-1${step.class === 'destructive' ? ' rounded-[10px] border border-bad/50 bg-bad/10 p-2' : ''}`}
            data-testid="ask-proposal-step"
            data-class={step.class}
          >
            <p className="flex flex-wrap items-center gap-x-2 gap-y-1 text-xs">
              <span className="text-text-dim">Step {index + 1}</span>
              <span
                className={`rounded border px-1.5 py-px font-mono ${
                  step.class === 'destructive' ? 'border-bad/60 bg-bad/10 text-bad' : 'border-border'
                }`}
                data-testid="ask-proposal-step-class"
              >{step.class}</span>
              {step.target && <span className="font-mono text-text-dim">{step.target}</span>}
            </p>
            {step.kind === 'sql' && step.sql ? (
              <pre
                data-testid="ask-proposal-sql"
                className="whitespace-pre-wrap break-words rounded-[10px] border border-border bg-bg-soft/60 p-3 font-mono text-xs"
              >
                {tokenizeSql(step.sql).map((token, i) => (
                  <span key={i} data-token={token.kind} className={TOKEN_CLASS[token.kind]}>{token.text}</span>
                ))}
              </pre>
            ) : (
              <pre
                data-testid="ask-proposal-arguments"
                className="whitespace-pre-wrap break-words rounded-[10px] border border-border bg-bg-soft/60 p-3 font-mono text-xs"
              >{JSON.stringify(step.arguments ?? {}, null, 2)}</pre>
            )}
            <StepOutcome step={step} outcome={outcomes?.[index] ?? null} index={index} />
            {step.class === 'destructive' && result === null && !closed && !expired && (
              <div data-testid="ask-proposal-step-confirm">
                <ConfirmNameField
                  name={confirmName(step)}
                  typed={confirmTyped[index] ?? ''}
                  setTyped={value => setConfirmTyped(m => ({ ...m, [index]: value }))}
                  label={<>Type <span className="font-mono text-text">{confirmName(step)}</span> to confirm this destructive step.</>}
                />
              </div>
            )}
          </li>
        ))}
      </ol>
      {pipelineStarts > 1 && (
        <p className="text-xs text-text-dim" data-testid="ask-proposal-pipelines-note">
          Pipeline starts begin together; their schedule chains them
        </p>
      )}
      <p className="text-xs text-text-dim">{action.reason}</p>

      {result === null ? (
        closed ? null : expired ? (
          <p className="text-xs text-text-dim" data-testid="ask-proposal-outcome">It lasted 15 minutes. Ask again for a new one.</p>
        ) : (
          <div className="flex items-center gap-2">
            <Button
              type="button"
              size="sm"
              data-testid="ask-proposal-approve"
              disabled={busy || !confirmed}
              onClick={() => void decide('approve')}
            >Approve</Button>
            <Button variant="raised"
              type="button"
              size="sm"
              data-testid="ask-proposal-reject"
              disabled={busy}
              onClick={() => void decide('reject')}
            >Reject</Button>
            <span className="text-xs text-text-mute">expires in {minutes} min</span>
          </div>
        )
      ) : result.status === 'rejected' ? (
        <p className="text-xs text-text-dim" data-testid="ask-proposal-outcome">Rejected</p>
      ) : outcomes ? (
        result.status === 'approved' ? (
          <p className="text-xs text-ok" data-testid="ask-proposal-outcome">Approved</p>
        ) : (
          <p className="text-xs text-bad" data-testid="ask-proposal-outcome">
            Failed: {planFailure(outcomes) ?? result.result?.error ?? 'the engine did not run the statement'}
          </p>
        )
      ) : result.status === 'approved' ? (
        <p className="text-xs text-ok" data-testid="ask-proposal-outcome">Approved · {changed} rows</p>
      ) : (
        <p className="text-xs text-bad" data-testid="ask-proposal-outcome">
          Failed: {result.result?.error ?? 'the engine did not run the statement'}
        </p>
      )}
      {error !== null && <p className="text-xs text-bad" data-testid="ask-proposal-error">{error}</p>}
    </div>
  )
}

/** One decided plan step: what running it as the person did (#2877). */
function StepOutcome({ step, outcome, index }: { step: AskPlanStep; outcome: AskStepOutcome | null; index: number }) {
  if (outcome === null) return null
  if (outcome.status === 'not_run') {
    return <p className="text-xs text-text-dim" data-testid="ask-proposal-step-outcome" data-step={index}>Not run</p>
  }
  if (outcome.status === 'failed') {
    const message = (outcome.detail as { error?: unknown } | null | undefined)?.error
    return (
      <p className="text-xs text-bad" data-testid="ask-proposal-step-outcome" data-step={index}>
        Failed: {typeof message === 'string' && message ? message : 'the engine did not run the statement'}
      </p>
    )
  }
  if (step.tool === 'pipeline_start') {
    const pipeline = (step.arguments as { pipeline?: unknown } | null | undefined)?.pipeline
    const text = typeof pipeline === 'string' ? pipeline.trim() : ''
    const [namespace, name] = text.split('/')
    const detail = (outcome.detail ?? {}) as { runId?: unknown; run_id?: unknown }
    const runId = typeof detail.runId === 'string' ? detail.runId : typeof detail.run_id === 'string' ? detail.run_id : ''
    if (namespace?.trim() && name?.trim() && runId) {
      return (
        <p className="text-xs text-ok" data-testid="ask-proposal-step-outcome" data-step={index}>
          <Link
            to={`/pipelines/${encodeURIComponent(namespace.trim())}/${encodeURIComponent(name.trim())}/runs/${encodeURIComponent(runId)}`}
            data-testid="ask-proposal-step-run-link"
          >Started run {name.trim()}/{runId}</Link>
        </p>
      )
    }
    return <p className="text-xs text-ok" data-testid="ask-proposal-step-outcome" data-step={index}>Ran as you</p>
  }
  return (
    <p className="text-xs text-ok" data-testid="ask-proposal-step-outcome" data-step={index}>
      Ran as you · {stepRowCount(outcome.detail)} rows
    </p>
  )
}

/** The first failing plan step's sentence, for the card's overall outcome. */
function planFailure(outcomes: AskStepOutcome[]): string | null {
  const failed = outcomes.find(outcome => outcome.status === 'failed')
  const message = (failed?.detail as { error?: unknown } | null | undefined)?.error
  return typeof message === 'string' && message ? message : null
}

/** How many rows one ran SQL step reports: the one cell of a single-row answer, or its count. */
function stepRowCount(detail: unknown): number {
  const result = (detail ?? {}) as { row_count?: unknown; rows?: unknown }
  const count = typeof result.row_count === 'number' ? result.row_count : 0
  const only = Array.isArray(result.rows) ? (result.rows as unknown[])[0] : undefined
  if (count === 1 && Array.isArray(only) && only.length === 1 && typeof only[0] === 'number') {
    return only[0]
  }
  return count
}

/** How many rows an approved change reports: the one cell of a single-row answer, or its count. */
function rowsSummary(result: AskActionResult | null): number {
  const count = result?.result?.row_count ?? 0
  const only = result?.result?.rows?.[0]
  if (count === 1 && Array.isArray(only) && only.length === 1 && typeof only[0] === 'number') {
    return only[0]
  }
  return count
}
