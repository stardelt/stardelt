/**
 * Agent, full screen (stardelt/stardelt#2418, D3): the thread down the left, the work on the
 * right.
 *
 * A question an agent answer takes a minute over is not a spinner: each tool call appears as
 * a row the moment the tool returned, with the rows a `sql_read` read, and the answer then
 * arrives as formatted text (stardelt/stardelt#2439's `Markdown`, which builds React elements
 * from the tokens — never the model's HTML). The statement the agent ran still opens in the
 * SQL editor; nothing here runs it.
 *
 * The panel hands its thread over (`Open full screen`, D4), so the page continues the
 * conversation rather than starting a second one.
 */
import { useEffect, useRef, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { useQuery } from '@tanstack/react-query'
import { ApiError, api, errorMessage, type AskAnswer, type AskStep, type AskTurn } from '../api'
import { MAX_THREAD_TURNS, carriedThread, cellText, turnToThread } from '../agentThread'
import { AgentModelPicker, askEndpointsOf, useAgentModel } from '../components/AgentModelPicker'
import { PendingCard } from '../components/AskPanel'
import { Markdown } from '../components/Markdown'

export default function Agent() {
  const navigate = useNavigate()
  // The Shell keeps this list for the Agent button; the page reads the same cache entry.
  const endpointsQuery = useQuery({
    queryKey: ['model-endpoints'],
    queryFn: api.modelEndpoints,
    staleTime: 60_000,
  })
  const endpoints = askEndpointsOf(endpointsQuery.data)
  const { selected, choose, promise } = useAgentModel(endpoints)

  // The conversation as the model reads it (#2434): continued from the panel when it handed
  // one over with "Open full screen" (D4).
  const [thread, setThread] = useState<AskTurn[]>(carriedThread)
  const [question, setQuestion] = useState('')
  /** The question the work area is answering, or the last one it answered. */
  const [asked, setAsked] = useState('')
  const [steps, setSteps] = useState<AskStep[]>([])
  const [answer, setAnswer] = useState<AskAnswer | null>(null)
  const [failure, setFailure] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)
  const abort = useRef<AbortController | null>(null)
  // `busy` is state, so two fast Enters would both pass its check; the ref is the guard.
  const inFlight = useRef(false)
  const workRef = useRef<HTMLDivElement>(null)
  const threadRef = useRef<HTMLDivElement>(null)
  const inputRef = useRef<HTMLInputElement>(null)

  // One question at a time, and leaving the page stops the stream it is reading.
  useEffect(() => () => abort.current?.abort(), [])

  // The work area follows its own work: a step, the working line, the answer.
  useEffect(() => {
    const el = workRef.current
    if (el) el.scrollTop = el.scrollHeight
  }, [steps.length, busy, answer])

  // The thread follows the newest question.
  useEffect(() => {
    const el = threadRef.current
    if (el) el.scrollTop = el.scrollHeight
  }, [thread.length, asked])

  async function send(text?: string) {
    const q = (text ?? question).trim()
    if (!q || inFlight.current) return
    inFlight.current = true
    const controller = new AbortController()
    abort.current = controller
    setAsked(q)
    setQuestion('')
    setSteps([])
    setAnswer(null)
    setFailure(null)
    setBusy(true)
    // Two values the handlers write and the code after the stream reads; `askStream` resolves
    // only after one of them arrived, or throws when the stream ended without either.
    let settled: AskAnswer | undefined
    let refusal: ApiError | undefined
    try {
      await api.askStream(
        {
          question: q,
          ...(selected === 'auto' ? {} : { endpoint: selected }),
          ...(thread.length ? { thread } : {}),
        },
        {
          signal: controller.signal,
          onStep: step => setSteps(current => [...current, step]),
          onAnswer: body => { settled = body },
          onError: error => { refusal = error },
        },
      )
      if (refusal) throw refusal
      if (!settled) {
        throw new ApiError('The answer stopped before it finished. Try again.', 0)
      }
      const body = settled
      setAnswer(body)
      // The next question continues this conversation, as the model reads it (#2434).
      setThread(current => [...current, turnToThread({ question: q, answer: body })].slice(-MAX_THREAD_TURNS))
    } catch (e) {
      // A question the person walked away from is not a failure to report.
      if (!controller.signal.aborted) setFailure(errorMessage(e))
    } finally {
      if (abort.current === controller) abort.current = null
      inFlight.current = false
      setBusy(false)
      inputRef.current?.focus()
    }
  }

  /** Start a new conversation: the thread is emptied, and with it the model's context. */
  function newQuestion() {
    abort.current?.abort()
    inFlight.current = false
    setThread([])
    setAsked('')
    setSteps([])
    setAnswer(null)
    setFailure(null)
    inputRef.current?.focus()
  }

  const sql = answer?.sql ?? null

  return (
    <div className="flex flex-col gap-3 md:flex-row md:h-[calc(100dvh-6.5rem)] md:gap-4">
      {/* The thread: what was asked and what came back, in words. */}
      <aside
        className="card flex min-h-0 shrink-0 flex-col md:w-[340px]"
        aria-label="The conversation"
        data-testid="agent-thread"
      >
        <div className="flex h-12 shrink-0 items-center gap-2 border-b border-border px-3">
          <span className="mr-auto text-sm font-medium">Agent</span>
        </div>

        <div ref={threadRef} className="min-h-0 flex-1 space-y-3 overflow-y-auto px-3 py-3">
          {thread.length === 0 && !asked && (
            <p className="text-sm text-text-dim">
              Ask the agent about the tables you can see. It works with the platform&rsquo;s
              read-only tools as you, shows each step while it works, and never runs a change.
            </p>
          )}
          {thread.map((turn, index) => (
            <div key={index} className="space-y-1" data-testid="agent-thread-turn">
              <p className="w-fit max-w-[92%] ml-auto rounded-[12px] border border-accent/30 bg-accent/15 px-3 py-2 text-sm">
                {turn.question}
              </p>
              <p className="whitespace-pre-wrap break-words text-xs text-text-dim">{turn.answer}</p>
            </div>
          ))}
          {/* The question being answered: it joins the thread once its answer is there. */}
          {asked !== '' && (busy || answer === null) && (
            <p className="w-fit max-w-[92%] ml-auto rounded-[12px] border border-accent/30 bg-accent/15 px-3 py-2 text-sm">
              {asked}
            </p>
          )}
        </div>

        <form
          className="flex shrink-0 items-center gap-2 border-t border-border px-3 py-2"
          onSubmit={e => {
            e.preventDefault()
            void send()
          }}
        >
          <input
            ref={inputRef}
            className="input"
            placeholder="Ask the agent about your data…"
            aria-label="Ask the agent a question"
            value={question}
            onChange={e => setQuestion(e.target.value)}
          />
          <button
            type="submit"
            className="btn-primary px-2.5 py-2"
            aria-label="Send the question"
            disabled={busy}
          >↵</button>
        </form>
        {/* The foot of the thread: begin again, and where the next question's prompts go. */}
        <div className="flex shrink-0 flex-wrap items-center gap-2 border-t border-border px-3 py-2">
          {thread.length > 0 && (
            <button type="button" className="btn-ghost px-2 py-1 text-xs" onClick={newQuestion}>
              New question
            </button>
          )}
          <div className="min-w-0">
            <AgentModelPicker
              endpoints={endpoints}
              selected={selected}
              onSelect={choose}
              promise={promise}
              id="agent-endpoint"
            />
          </div>
        </div>
      </aside>

      {/* The work: each tool call as it returned, then the answer as formatted text. */}
      <section
        ref={workRef}
        aria-label="What the agent is doing"
        aria-live="polite"
        className="card min-h-0 flex-1 space-y-3 overflow-y-auto p-4"
        data-testid="agent-work"
      >
        {asked === '' ? (
          <div className="space-y-2">
            <p className="text-sm text-text-dim">
              The right side shows what the agent does, step by step: which tool it called,
              what it found, and the answer in words once it has one.
            </p>
          </div>
        ) : (
          <p className="text-xs text-text-mute">{busy ? 'Answering' : 'Answered'}: {asked}</p>
        )}

        {steps.length > 0 && (
          <ol className="space-y-2" data-testid="agent-steps">
            {steps.map((step, index) => (
              <StepRow key={index} step={step} />
            ))}
          </ol>
        )}

        {busy && (
          <p
            role="status"
            className="flex items-center gap-2 text-sm text-text-mute"
            data-testid="agent-working"
          >
            <span className="inline-block h-2 w-2 animate-pulse rounded-full bg-accent" aria-hidden="true" />
            working…
          </p>
        )}

        {failure !== null && (
          <div role="alert" className="rounded-[10px] border border-red-400/40 bg-red-400/10 p-3 text-sm text-bad">
            {failure}
          </div>
        )}

        {answer && (
          <div className="space-y-3 text-sm" data-testid="agent-answer">
            {answer.mode === 'sql'
              ? <p>{answer.sentence}</p>
              : <Markdown text={answer.text ?? answer.sentence ?? ''} />}
            <p className="text-xs text-text-mute">
              answered by {answer.model || answer.endpoint}
              {(answer.tried?.length ?? 0) > 1 && ` after ${answer.tried[0]} failed`}
            </p>
            {sql !== null && (
              <div className="space-y-2">
                <pre
                  data-testid="agent-sql"
                  className="whitespace-pre-wrap break-words rounded-[10px] border border-border bg-bg-soft/60 p-3 font-mono text-xs"
                >{sql}</pre>
                {answer.explain === 'passed' && (
                  <p className="text-xs text-ok">✓ Checked: EXPLAIN passed as you</p>
                )}
                {answer.explain === 'failed' && (
                  <p className="text-xs text-bad">✕ Not runnable: {answer.error}. The model tried twice.</p>
                )}
                <button
                  type="button"
                  className="btn-primary py-1.5 text-sm"
                  onClick={() => navigate(`/query?sql=${encodeURIComponent(sql)}`)}
                >Open in SQL editor</button>
              </div>
            )}
            {answer.pendingAction && <PendingCard action={answer.pendingAction} />}
            {answer.draftSql && (
              <div className="space-y-2">
                <p className="text-xs text-warn">Not run — review it, then run it yourself</p>
                <pre className="whitespace-pre-wrap break-words rounded-[10px] border border-border bg-bg-soft/60 p-3 font-mono text-xs">
                  {answer.draftSql}
                </pre>
                <button
                  type="button"
                  className="btn-primary py-1.5 text-sm"
                  onClick={() => navigate(`/query?sql=${encodeURIComponent(answer.draftSql ?? '')}`)}
                >Open in SQL editor</button>
              </div>
            )}
          </div>
        )}
      </section>
    </div>
  )
}

/** One tool call as the work area draws it: the tool, its line, and the rows it read. */
function StepRow({ step }: { step: AskStep }) {
  // A `sql_read` result keeps at most 50 rows; the first 10 are the ones the page draws.
  const rows = Array.isArray(step.rows) ? step.rows : []
  return (
    <li
      className="space-y-2 rounded-[10px] border border-border bg-bg-soft/40 p-3"
      data-testid="agent-step"
      data-tool={step.tool}
    >
      <div className="flex flex-wrap items-baseline gap-x-2">
        <span className="font-mono text-xs text-text-mute">{step.tool}</span>
        <span className="break-words text-sm">{step.summary}</span>
      </div>
      {rows.length > 0 && (
        <div className="overflow-x-auto">
          <table className="border-collapse text-[11px]">
            <tbody>
              {rows.slice(0, 10).map((row, rowIndex) => (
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
          {rows.length > 10 && (
            <p className="pt-1 text-xs text-text-mute">and {rows.length - 10} more rows</p>
          )}
        </div>
      )}
    </li>
  )
}
