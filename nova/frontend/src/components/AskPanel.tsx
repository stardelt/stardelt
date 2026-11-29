/**
 * Ask — the panel (design nova#891 slice b).
 *
 * A person asks in words; a `ModelEndpoint` an administrator connected with purpose `ask`
 * writes one statement, and Nova checks it with `EXPLAIN` as the asking person. The
 * statement is never run here: the card offers the SQL editor and the person decides there.
 *
 * The promise on the outside is the rule inside: metadata only leaves the platform — the
 * question and the documentation of a few tables, never a row. The footer says where the
 * prompts go, so the promise is visible, not claimed.
 *
 * `Auto` is the default (#2342): the backend ranks the ready endpoints by this catalog's
 * evals and falls back once. The switcher offers every ready endpoint with its location,
 * and the person's choice is kept in this browser.
 */
import { useEffect, useRef, useState } from 'react'
import { Link, useNavigate } from 'react-router-dom'
import { useQuery } from '@tanstack/react-query'
import { ApiError, api, errorMessage, type AskAnswer, type AskActionResult, type AskConversationDetail, type AskConversationSummary, type AskPendingAction, type AskPrevious, type AskStoredAnswer, type ModelEndpoint, type AskStep } from '../api'
import { cellText, carryThread, turnsToThread, type Turn } from '../agentThread'
import { tokenizeSql } from '../sqlHighlight'
import { TOKEN_CLASS } from '../sqlTokens'
import { AgentHistory, CONVERSATIONS_KEY } from './AgentHistory'
import { AgentModelPicker, useAgentModel } from './AgentModelPicker'
import { Markdown } from './Markdown'
import { PanelResizer, DEFAULT_WIDTH, MAX_WIDTH, MIN_WIDTH, clampWidth } from './PanelResizer'

/** What one question left in the panel: a shared [`Turn`], plus the panel's own vote. */
type PanelTurn = Turn & {
  vote?: 'up' | 'down'
  /** The sentence of a vote that did not reach its row. */
  voteError?: string
}

/** The three stages one question goes through; the panel says which one it is in. */
const STEPS = ['Finding tables…', 'Writing SQL…', 'Checking as you…']
/** How long one stage shows before the next one is named. */
const STEP_MS = 900
/** How many of the person's read tables become example questions. */
const EXAMPLES = 3
const EMPTY =
  'Ask the agent about the tables you can see. stardelt writes SQL, checks it as you, and never runs it without you.'

/** Where this browser keeps the panel's width (#2468, D3). */
const WIDTH_KEY = 'stardelt.agent.width'
/** Tailwind's `xl`: from here the panel is a column that can be widened, below it a sheet. */
const WIDE = '(min-width: 80rem)'

/** The widest the panel may be on this window: 960 px, or 60 % of it when that is less. */
function allowedWidth(): number {
  if (typeof window === 'undefined') return MAX_WIDTH
  return Math.min(MAX_WIDTH, Math.round(window.innerWidth * 0.6))
}

/** Whether this viewport is `xl` and wider, where the panel is a column. */
function wideViewport(): boolean {
  try {
    return typeof window !== 'undefined' && window.matchMedia(WIDE).matches
  } catch {
    return false
  }
}

/** The width this browser remembers, held inside what this window allows (#2468, D3). */
function storedWidth(): number {
  const max = allowedWidth()
  try {
    const raw = localStorage.getItem(WIDTH_KEY)
    const width = raw === null ? NaN : Number(raw)
    return Number.isFinite(width) ? clampWidth(width, MIN_WIDTH, max) : Math.min(DEFAULT_WIDTH, max)
  } catch {
    // A browser that refuses storage gets the panel's own width; widening still works.
    return Math.min(DEFAULT_WIDTH, max)
  }
}

/** A turn History kept as the panel's answer: the words, the steps, the statements (#2466). */
function restoredAnswer(stored: AskStoredAnswer): AskAnswer {
  return {
    endpoint: stored.endpoint,
    model: stored.model ?? '',
    tried: [],
    sql: stored.sql ?? null,
    sentence: stored.sentence,
    tables: [],
    explain: stored.explain,
    error: stored.error ?? null,
    callId: stored.callId ?? null,
    mode: stored.mode === 'agent' ? 'agent' : stored.mode === 'sql' ? 'sql' : undefined,
    text: stored.text ?? null,
    steps: stored.steps,
    draftSql: stored.draftSql ?? null,
  }
}

export default function AskPanel({ endpoints, onClose, initialQuestion, onInitialQuestion }: {
  /** Every ready endpoint Shell found, in name order; the switcher offers them all. */
  endpoints: ModelEndpoint[]
  onClose: () => void
  /** A question handed in from outside the panel (the ⌘K row), asked once. */
  initialQuestion?: string
  /** Called after `initialQuestion` was taken, so the shell can forget it. */
  onInitialQuestion?: () => void
}) {
  const navigate = useNavigate()
  const [question, setQuestion] = useState('')
  const [turns, setTurns] = useState<PanelTurn[]>([])
  // The steps the running answer reports as they happen (#2418); cleared with the answer.
  const [liveSteps, setLiveSteps] = useState<AskStep[]>([])
  // The answered turn the next question refines (nova#2341); `null` after "New question".
  const [followUp, setFollowUp] = useState<AskPrevious | null>(null)
  // Where the conversation the Agent reads begins in `turns`: 0, or after "New question".
  const [threadStart, setThreadStart] = useState(0)
  // The stored conversation this panel continues (#2466): its id, or `null` for a new one.
  const [conversation, setConversation] = useState<number | null>(null)
  const [busy, setBusy] = useState(false)
  const [step, setStep] = useState(0)
  const [showHistory, setShowHistory] = useState(false)
  // The panel's width at `xl` (#2468): what this browser remembers, and the widest this
  // window allows right now — both change together when the window is resized.
  const [width, setWidth] = useState(storedWidth)
  const [maxWidth, setMaxWidth] = useState(allowedWidth)
  const [wide, setWide] = useState(wideViewport)
  const bodyRef = useRef<HTMLDivElement>(null)
  const inputRef = useRef<HTMLInputElement>(null)
  // Each turn's wrapper and its answer card, so the list can follow the conversation (#2434).
  const turnRefs = useRef(new Map<number, HTMLElement>())
  const answerRefs = useRef(new Map<number, HTMLElement>())
  // True while the person has scrolled up more than 120 px from the bottom.
  const scrolledUp = useRef(false)
  // `busy` is state, so two fast Enters would both pass its check; the ref is the guard.
  const inFlight = useRef(false)
  // React runs an effect twice in development; the question from outside is asked once.
  const askedInitial = useRef(false)

  const { selected, choose, promise } = useAgentModel(endpoints)

  const examples = useQuery({ queryKey: ['ask', 'examples'], queryFn: () => api.readTables() })
  const exampleTables = (examples.data?.tables ?? []).slice(0, EXAMPLES)

  const history = useQuery({
    queryKey: CONVERSATIONS_KEY,
    queryFn: api.askConversations,
    enabled: showHistory,
    retry: false,
  })
  const conversations = history.data ?? []

  const sqlOfLastTurn = turns.length > 0 ? turns[turns.length - 1].answer?.sql ?? null : null

  function patchTurn(index: number, patch: Partial<PanelTurn>) {
    setTurns(current => current.map((turn, i) => (i === index ? { ...turn, ...patch } : turn)))
  }

  async function send(text?: string) {
    const q = (text ?? question).trim()
    if (!q || inFlight.current) return
    inFlight.current = true
    const index = turns.length
    setTurns(current => [...current, { question: q }])
    setQuestion('')
    setBusy(true)
    setStep(0)
    setLiveSteps([])
    const ticker = setInterval(() => setStep(s => Math.min(s + 1, STEPS.length - 1)), STEP_MS)
    try {
      const endpoint = selected === 'auto' ? undefined : selected
      // The conversation since "New question" (#2434): the Agent sees its own earlier
      // answers in words, not only a statement.
      const thread = turnsToThread(turns.slice(threadStart))
      // The same question as `api.ask`, read as it happens (#2418): each tool call shows the
      // moment its tool returned, and the answer comes as the JSON route's would.
      let answer: AskAnswer | undefined
      let refusal: unknown
      await api.askStream(
        {
          question: q,
          ...(followUp ? { previous: followUp } : {}),
          ...(endpoint ? { endpoint } : {}),
          ...(thread.length ? { thread } : {}),
          ...(conversation != null ? { conversation } : {}),
        },
        {
          onStep: step => setLiveSteps(current => [...current, step]),
          onAnswer: body => { answer = body },
          onError: error => { refusal = error },
        },
      )
      if (refusal) throw refusal
      if (!answer) throw new ApiError('The answer stopped before it finished. Try again.', 0)
      patchTurn(index, { answer })
      // The answer names the conversation it joined; the next question continues it (#2466).
      setConversation(answer.conversationId ?? conversation ?? null)
      // The next question refines this answer, unless "New question" is pressed first.
      if (answer.sql !== null) {
        setFollowUp({ question: q, sql: answer.sql, tables: answer.tables })
      }
    } catch (e) {
      // A spent budget is the API's 429: a calm notice, not a failure of the question.
      const budget = e instanceof ApiError && e.status === 429
      patchTurn(index, { error: { message: errorMessage(e), budget } })
    } finally {
      clearInterval(ticker)
      inFlight.current = false
      setBusy(false)
      setStep(0)
      setLiveSteps([])
      inputRef.current?.focus()
    }
  }

  async function vote(index: number, upOrDown: 'up' | 'down') {
    const callId = turns[index]?.answer?.callId
    if (callId == null) return
    try {
      await api.askFeedback(callId, upOrDown)
      patchTurn(index, { vote: upOrDown, voteError: undefined })
    } catch (e) {
      patchTurn(index, { voteError: errorMessage(e) })
    }
  }

  // The panel's own keys: Escape closes it, ArrowUp recalls the last question, and
  // ⌘/Ctrl+Enter opens the last statement in the editor — the question asked in words
  // becomes the statement the person runs, but only there.
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        e.preventDefault()
        onClose()
        return
      }
      const input = inputRef.current
      if (e.key === 'ArrowUp' && input && document.activeElement === input && input.value === '') {
        const previous = turns[turns.length - 1]?.question
        if (previous) {
          e.preventDefault()
          setQuestion(previous)
        }
        return
      }
      if ((e.metaKey || e.ctrlKey) && e.key === 'Enter' && sqlOfLastTurn) {
        e.preventDefault()
        navigate(`/query?sql=${encodeURIComponent(sqlOfLastTurn)}`)
      }
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [turns, sqlOfLastTurn, navigate, onClose])

  // A question handed in by the ⌘K row: ask it once, then tell the shell it was taken.
  useEffect(() => {
    if (initialQuestion == null) {
      askedInitial.current = false
      return
    }
    if (askedInitial.current) return
    askedInitial.current = true
    void send(initialQuestion)
    onInitialQuestion?.()
  }, [initialQuestion, onInitialQuestion])

  /** Show one stored conversation with every turn; the model is never asked again (#2466). */
  async function openConversation(c: AskConversationSummary) {
    let detail: AskConversationDetail
    try {
      detail = await api.askConversation(c.id)
    } catch {
      // The list stays open with its own sentence; nothing is shown half-restored.
      return
    }
    setTurns(detail.turns.map(turn => ({ question: turn.question, answer: restoredAnswer(turn.answer) })))
    // The conversation is this one now, and its first turn is where the thread starts.
    setConversation(detail.id)
    setThreadStart(0)
    setFollowUp(null)
    scrolledUp.current = false
    setShowHistory(false)
  }

  // D5 (#2434): the list follows the conversation. A new question and the busy line stay at
  // the bottom; an answer opens at its first line — or at its end when it fits — unless the
  // person scrolled up while waiting.
  const lastAnswered = turns.reduce(
    (last, turn, i) => (turn.answer || turn.error ? i : last),
    -1,
  )
  useEffect(() => {
    if (showHistory || turns.length === 0) return
    const list = bodyRef.current
    if (!list) return
    const newest = lastAnswered === turns.length - 1
    const frame = requestAnimationFrame(() => {
      if (!newest) {
        list.scrollTop = list.scrollHeight
        return
      }
      if (scrolledUp.current) return
      const answer = answerRefs.current.get(lastAnswered) ?? turnRefs.current.get(lastAnswered)
      if (!answer) return
      answer.scrollIntoView({ block: answer.offsetHeight > list.clientHeight ? 'start' : 'end' })
    })
    return () => cancelAnimationFrame(frame)
  }, [turns.length, busy, lastAnswered, showHistory])

  /** Take a width the handle or the header chose, hold it inside this window, and remember it. */
  function changeWidth(next: number) {
    const clamped = clampWidth(next, MIN_WIDTH, maxWidth)
    setWidth(clamped)
    try {
      localStorage.setItem(WIDTH_KEY, String(clamped))
    } catch {
      // A browser with no storage keeps the width for this visit only.
    }
  }

  // A window that grew or shrank changes the widest the panel may be, and whether it is a
  // column at all (#2468, D1): the handle's range moves with the window.
  useEffect(() => {
    const sync = () => {
      setMaxWidth(allowedWidth())
      setWide(wideViewport())
    }
    window.addEventListener('resize', sync)
    return () => window.removeEventListener('resize', sync)
  }, [])
  // Never draw the panel wider than this window allows: a window that shrank wins.
  useEffect(() => {
    setWidth(current => Math.min(current, maxWidth))
  }, [maxWidth])

  return (
    <aside
      id="ask-panel"
      aria-label="Agent"
      style={wide ? { width } : undefined}
      className="fixed inset-0 z-50 flex flex-col bg-bg border-border md:border-l xl:relative xl:z-auto xl:shrink-0"
    >
      <PanelResizer width={width} onWidth={changeWidth} min={MIN_WIDTH} max={maxWidth} />
      <div className="h-14 shrink-0 border-b border-border px-4 flex items-center gap-2">
        <span className="text-sm font-medium mr-auto">Agent</span>
        <button
          type="button"
          className="btn-ghost hidden px-2 py-1 text-xs xl:block"
          title={width >= maxWidth ? 'Back to the panel’s usual width' : 'Widen the panel as far as this window allows'}
          onClick={() => changeWidth(width >= maxWidth ? DEFAULT_WIDTH : maxWidth)}
        >{width >= maxWidth ? 'Narrower' : 'Wider'}</button>
        <button
          type="button"
          className="btn-ghost px-2 py-1 text-xs"
          title="Open this conversation on the full page"
          onClick={() => {
            // The thread the panel began goes on in the page (#2418, D4): same questions,
            // same answers in words, and the page carries them as the model's context too.
            carryThread(turnsToThread(turns.slice(threadStart)))
            onClose()
            navigate('/agent')
          }}
        >Open full screen</button>
        <button
          type="button"
          className="btn-ghost px-2 py-1 text-xs"
          aria-expanded={showHistory}
          aria-controls="ask-history"
          onClick={() => setShowHistory(v => !v)}
        >History</button>
        <button type="button" className="btn-ghost px-2.5 py-2" aria-label="Close Agent" onClick={onClose}>✕</button>
      </div>

      <div
        ref={bodyRef}
        className="flex-1 overflow-y-auto px-4 py-3 space-y-4"
        onScroll={e => {
          const el = e.currentTarget
          scrolledUp.current = el.scrollHeight - el.scrollTop - el.clientHeight > 120
        }}
      >
        {showHistory ? (
          <AgentHistory
            conversations={conversations}
            error={history.error}
            onOpen={openConversation}
          />
        ) : (
          <>
            {turns.map((turn, i) => (
              <div
                key={i}
                ref={el => {
                  if (el) turnRefs.current.set(i, el)
                  else turnRefs.current.delete(i)
                }}
              >
                <TurnView
                  turn={turn}
                  onVote={vote.bind(null, i)}
                  answerRef={el => {
                    if (el) answerRefs.current.set(i, el)
                    else answerRefs.current.delete(i)
                  }}
                />
              </div>
            ))}

            {busy && (
              <div role="status" aria-live="polite" className="space-y-1" data-testid="ask-live">
                {liveSteps.length === 0
                  ? <span className="text-xs text-text-mute">{STEPS[step]}</span>
                  : liveSteps.map((lived, i) => (
                      <p key={i} className="font-mono text-xs text-text-dim break-words">{lived.summary}</p>
                    ))}
                <span className="text-xs text-text-mute">working…</span>
              </div>
            )}

            {turns.length === 0 && !busy && (
              <div className="space-y-3">
                <p className="text-sm text-text-dim">{EMPTY}</p>
                {exampleTables.map(table => {
                  const ask = `How many rows did ${table.namespace}.${table.name} get yesterday?`
                  return (
                    <button
                      key={`${table.namespace}.${table.name}`}
                      type="button"
                      className="btn-ghost text-left text-sm w-full"
                      onClick={() => void send(ask)}
                    >{ask}</button>
                  )
                })}
              </div>
            )}
          </>
        )}
      </div>

      <form
        className="shrink-0 border-t border-border px-4 py-2 flex items-center gap-2"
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
        <button type="submit" className="btn-primary px-2.5 py-2" aria-label="Send the question" disabled={busy}>↵</button>
      </form>

      {(followUp !== null || conversation !== null) && (
        <div className="shrink-0 px-4 pb-2">
          <button
            type="button"
            className="btn-ghost px-2 py-1 text-xs"
            onClick={() => {
              setFollowUp(null)
              // A new conversation: the turns so far are not the Agent's context any more,
              // and the next question starts a conversation of its own (#2466).
              setThreadStart(turns.length)
              setConversation(null)
            }}
          >New question</button>
        </div>
      )}

      <div className="border-t border-border px-4 py-2">
        <AgentModelPicker
          endpoints={endpoints}
          selected={selected}
          onSelect={choose}
          promise={promise}
          id="ask-endpoint"
        />
      </div>
    </aside>
  )
}

/** One question and its answer: the sentence, the statement, the check, the sources, the vote. */
function TurnView({ turn, onVote, answerRef }: {
  turn: PanelTurn
  onVote: (vote: 'up' | 'down') => void
  /** The answer card, so the list can open an answer at its first line (#2434). */
  answerRef?: (el: HTMLDivElement | null) => void
}) {
  const navigate = useNavigate()
  const [copied, setCopied] = useState(false)
  const [verifying, setVerifying] = useState(false)
  const [verifiedOn, setVerifiedOn] = useState<string | null>(null)
  const [verifyError, setVerifyError] = useState<string | null>(null)
  const [verifyQuestion, setVerifyQuestion] = useState('')
  const [verifyTable, setVerifyTable] = useState('')
  const [savingVerify, setSavingVerify] = useState(false)
  const answer = turn.answer

  async function copy(text: string) {
    try {
      await navigator.clipboard.writeText(text)
      setCopied(true)
      setTimeout(() => setCopied(false), 1500)
    } catch {
      // Clipboard access can be refused (insecure origin, permissions); nothing to report.
    }
  }

  const label = (table: AskAnswer['tables'][number]) =>
    `${table.catalog}.${table.namespace}.${table.table}`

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

  return (
    <div className="space-y-2">
      <div className="w-fit ml-auto max-w-[85%] rounded-[12px] border border-accent/30 bg-accent/15 px-3 py-2 text-sm">
        {turn.question}
      </div>

      {turn.error && (
        turn.error.budget
          ? <div role="status" className="rounded-[10px] border border-border bg-bg-soft p-3 text-sm text-text-dim">{turn.error.message}</div>
          : <div role="alert" className="rounded-[10px] border border-red-400/40 bg-red-400/10 p-3 text-sm text-bad">{turn.error.message}</div>
      )}

      {answer && (
        <div ref={answerRef} className="card p-3 space-y-2 text-sm">
          {answer.mode === 'sql'
            ? <p>{answer.sentence}</p>
            : <Markdown text={answer.text ?? answer.sentence ?? ''} />}
          {answer.thinking && (
            <details className="mt-2">
              <summary className="text-xs text-text-mute cursor-pointer">Thinking</summary>
              <pre className="mt-1 max-h-64 overflow-auto whitespace-pre-wrap text-xs text-text-mute">{answer.thinking}</pre>
            </details>
          )}
          <p className="text-xs text-text-mute">
            answered by {answer.model || answer.endpoint}
            {(answer.tried?.length ?? 0) > 1 && ` after ${answer.tried[0]} failed`}
          </p>
          {answer.mode === 'sql' && (
            <p className="text-xs text-text-mute">SQL only: this model cannot use tools.</p>
          )}
          {answer.mode === 'agent' && <Steps steps={answer.steps ?? []} />}

          {answer.pendingAction && <PendingCard action={answer.pendingAction} />}

          {answer.draftSql && (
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
                <button type="button" className="btn-ghost py-0.5 px-2 text-xs" onClick={() => void copy(answer.draftSql ?? '')}>
                  {copied ? 'Copied' : 'Copy'}
                </button>
                <button
                  type="button"
                  className="btn-primary py-1.5 text-sm"
                  data-testid="ask-draft-open"
                  onClick={() => navigate(`/query?sql=${encodeURIComponent(answer.draftSql ?? '')}`)}
                >Open in SQL editor</button>
              </div>
            </div>
          )}

          {answer.sql !== null && (
            <>
              <div className="flex items-center gap-2">
                <button type="button" className="btn-ghost py-0.5 px-2 text-xs" onClick={() => void copy(answer.sql ?? '')}>
                  {copied ? 'Copied' : 'Copy'}
                </button>
              </div>
              <pre
                data-testid="ask-sql"
                className="whitespace-pre-wrap break-words rounded-[10px] border border-border bg-bg-soft/60 p-3 font-mono text-xs"
              >
                {tokenizeSql(answer.sql).map((token, i) => (
                  <span key={i} data-token={token.kind} className={TOKEN_CLASS[token.kind]}>{token.text}</span>
                ))}
              </pre>

              {answer.explain === 'passed' && <p className="text-xs text-ok">✓ Checked: EXPLAIN passed as you</p>}
              {answer.explain === 'failed' && (
                <p className="text-xs text-bad">✕ Not runnable: {answer.error}. The model tried twice.</p>
              )}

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

              <div className="flex items-center gap-2 pt-1">
                <button
                  type="button"
                  className="btn-primary py-1.5 text-sm"
                  onClick={() => navigate(`/query?sql=${encodeURIComponent(answer.sql ?? '')}`)}
                >Open in SQL editor</button>
                {!verifying && verifiedOn === null && answer.tables.length > 0 && (
                  <button
                    type="button"
                    className="btn-ghost py-1.5 px-3 text-sm"
                    onClick={() => {
                      setVerifyError(null)
                      setVerifyQuestion(turn.question)
                      setVerifyTable(label(answer.tables[0]))
                      setVerifying(true)
                    }}
                  >Mark as verified</button>
                )}
                {answer.callId != null && (
                  <>
                    <button
                      type="button"
                      className="btn-ghost px-2 py-1"
                      aria-label="This answer helped"
                      aria-pressed={turn.vote === 'up'}
                      disabled={turn.vote != null}
                      onClick={() => onVote('up')}
                    >👍</button>
                    <button
                      type="button"
                      className="btn-ghost px-2 py-1"
                      aria-label="This answer was wrong"
                      aria-pressed={turn.vote === 'down'}
                      disabled={turn.vote != null}
                      onClick={() => onVote('down')}
                    >👎</button>
                  </>
                )}
              </div>
              {turn.voteError && <p className="text-xs text-bad">{turn.voteError}</p>}
              {verifying && (
                <form
                  className="space-y-2 rounded-[10px] border border-border bg-bg-soft/60 p-3"
                  onSubmit={(e) => {
                    e.preventDefault()
                    void saveVerified()
                  }}
                >
                  <label className="block text-xs text-text-dim" htmlFor="verify-table">Table</label>
                  <select
                    id="verify-table"
                    className="input w-full"
                    value={verifyTable}
                    onChange={(e) => setVerifyTable(e.target.value)}
                  >
                    {answer.tables.map((table) => (
                      <option key={label(table)} value={label(table)}>{label(table)}</option>
                    ))}
                  </select>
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
                    <button type="submit" className="btn-primary py-1.5 px-3 text-sm" disabled={savingVerify || verifyQuestion.trim() === ''}>
                      {savingVerify ? 'Saving…' : 'Save verified query'}
                    </button>
                    <button type="button" className="btn-ghost py-1.5 px-3 text-sm" onClick={() => setVerifying(false)}>Cancel</button>
                  </div>
                </form>
              )}
              {verifiedOn !== null && (
                <p className="text-xs text-ok">Verified on {verifiedOn}</p>
              )}
            </>
          )}
        </div>
      )}
    </div>
  )
}

/**
 * The Agent's proposed data change (D6 of stardelt/stardelt#2417): the statement, why, and
 * two buttons. Nothing ran until Approve, which runs it **as the person** — the engine and
 * the catalog decide whether they may write. After a decision the card keeps the outcome.
 */
export function PendingCard({ action }: { action: AskPendingAction }) {
  const [result, setResult] = useState<AskActionResult | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)
  // A refusal the API will repeat (gone, decided, not yours): the buttons go away.
  const [closed, setClosed] = useState(false)
  // Whole minutes left, never negative: the API refuses an expired proposal with a 410.
  const minutes = Math.max(0, Math.ceil((Date.parse(action.expiresAt) - Date.now()) / 60_000))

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
      setBusy(false)
    }
  }

  // `Approved · <n> rows`: an `INSERT` answers one row whose single cell is the count, a
  // `SELECT`-shaped change answers its rows.
  const changed = rowsSummary(result)

  return (
    <div className="space-y-2 rounded-[10px] border border-warn/40 bg-warn/5 p-3" data-testid="ask-proposal">
      <p className="text-xs text-warn">Not run — you decide</p>
      <pre
        data-testid="ask-proposal-sql"
        className="whitespace-pre-wrap break-words rounded-[10px] border border-border bg-bg-soft/60 p-3 font-mono text-xs"
      >
        {tokenizeSql(action.statement).map((token, i) => (
          <span key={i} data-token={token.kind} className={TOKEN_CLASS[token.kind]}>{token.text}</span>
        ))}
      </pre>
      <p className="text-xs text-text-dim">{action.reason}</p>

      {result === null ? (
        closed ? null : (
          <div className="flex items-center gap-2">
            <button
              type="button"
              className="btn-primary py-1.5 px-3 text-sm"
              data-testid="ask-proposal-approve"
              disabled={busy}
              onClick={() => void decide('approve')}
            >Approve</button>
            <button
              type="button"
              className="btn-ghost py-1.5 px-3 text-sm"
              data-testid="ask-proposal-reject"
              disabled={busy}
              onClick={() => void decide('reject')}
            >Reject</button>
            <span className="text-xs text-text-mute">expires in {minutes} min</span>
          </div>
        )
      ) : result.status === 'rejected' ? (
        <p className="text-xs text-text-dim" data-testid="ask-proposal-outcome">Rejected</p>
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

/** How many rows an approved change reports: the one cell of a single-row answer, or its count. */
function rowsSummary(result: AskActionResult | null): number {
  const count = result?.result?.row_count ?? 0
  const only = result?.result?.rows?.[0]
  if (count === 1 && Array.isArray(only) && only.length === 1 && typeof only[0] === 'number') {
    return only[0]
  }
  return count
}

/** One tool call the agent made, as the step list draws it: a line, and its rows. */
function Steps({ steps }: { steps: NonNullable<AskAnswer['steps']> }) {
  const [open, setOpen] = useState(false)
  if (steps.length === 0) return null
  return (
    <div className="space-y-1">
      <button
        type="button"
        className="btn-ghost py-0.5 px-2 text-xs"
        aria-expanded={open}
        data-testid="ask-steps"
        onClick={() => setOpen(value => !value)}
      >Steps ({steps.length})</button>
      {open && (
        <ol className="space-y-2 text-xs text-text-dim">
          {steps.map((step, index) => (
            <li key={index} className="space-y-1">
              <span className="font-mono break-words">{step.summary}</span>
              {Array.isArray(step.rows) && step.rows.length > 0 && (
                <table className="text-[11px] border border-border">
                  <tbody>
                    {step.rows.slice(0, 5).map((row, rowIndex) => (
                      <tr key={rowIndex}>
                        {Array.isArray(row)
                          ? row.map((cell, cellIndex) => (
                            <td key={cellIndex} className="border border-border px-1 align-top">
                              {cellText(cell)}
                            </td>
                          ))
                          : <td className="border border-border px-1">{cellText(row)}</td>}
                      </tr>
                    ))}
                  </tbody>
                </table>
              )}
            </li>
          ))}
        </ol>
      )}
    </div>
  )
}

