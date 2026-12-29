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
 *
 * The answer card and the composer are shared with the full-screen page
 * (stardelt/stardelt#2467, D1 and D5); a running question shows its steps, how long it has
 * been running, and **Stop** (D4).
 */
import { useEffect, useRef, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { ApiError, api, errorMessage, type AskAnswer, type AskConversationSummary, type AskPendingAction, type AskPrevious, type ContextRef, type ModelEndpoint } from '../api'
import { carryThread, modeOfTurns, restoredTurns, turnsToThread } from '../agentThread'
import { waitForAgentPodRunning } from '../agentPods'
import { ASK_RUNS_KEY, broadcastRunStarted, useAskRuns } from '../agentRuns'
import { AgentThread, type ThreadTurn } from './AgentThread'
import { AgentComposer, agentRefusal, valuesNote, type AgentMode } from './AgentComposer'
import { AgentHistory, CONVERSATIONS_KEY } from './AgentHistory'
import { AgentModelPicker, useAgentModel } from './AgentModelPicker'
import { PanelResizer, DEFAULT_WIDTH, MAX_WIDTH, MIN_WIDTH, clampWidth } from './PanelResizer'
import { Icon, type IconName } from './Icon'
import ErrorBox from './ErrorBox'
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip'
import { Button } from '@/components/ui/button'
import { useMe } from '../hooks'
import AskUsageMenu from './AskUsageMenu'

/** How many of the person's read tables become example questions. */
const EXAMPLES = 3
const EMPTY =
  'Ask the agent about the tables you can see. stardelt writes SQL, checks it as you, and never runs it without you.'

/** Where this browser keeps the panel's width (#2468, D3). */
const WIDTH_KEY = 'stardelt.agent.width'
/** Tailwind's `xl`: from here the panel is a column that can be widened, below it a sheet. */
const WIDE = '(min-width: 80rem)'

/** The page beside the panel keeps at least this much room. */
const MIN_PAGE_WIDTH = 600

/**
 * The widest the panel may be right now: 960 px, the window less the room the page keeps
 * (`MIN_PAGE_WIDTH`) — measured from `#main`'s left edge, so the navigation counts — and
 * never narrower than the panel's own minimum (#2479, D1).
 */
function allowedWidth(): number {
  if (typeof window === 'undefined') return MAX_WIDTH
  const left = document.getElementById('main')?.getBoundingClientRect().left ?? 0
  return Math.max(MIN_WIDTH, Math.min(MAX_WIDTH, Math.round(window.innerWidth - left - MIN_PAGE_WIDTH)))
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

/** One control of the panel header: an icon, its name for a screen reader, and the same name as a tooltip. */
function HeaderButton({ label, icon, onClick, expanded, controls }: {
  label: string
  icon: IconName
  onClick: () => void
  expanded?: boolean
  controls?: string
}) {
  return (
    <Tooltip>
      <TooltipTrigger
        render={
          <Button
            type="button"
            variant="ghost"
            size="icon-sm"
            className="text-text-dim hover:text-text"
            aria-label={label}
            aria-expanded={expanded}
            aria-controls={controls}
            onClick={onClick}
          />
        }
      >
        <Icon name={icon} className="w-4 h-4" />
      </TooltipTrigger>
      <TooltipContent>{label}</TooltipContent>
    </Tooltip>
  )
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
  // Assets pinned to the next question (`@` in the composer, #4217).
  const [context, setContext] = useState<ContextRef[]>([])
  // The mode this question runs in (#2875): Ask reads only, Agent may propose a change.
  const [mode, setMode] = useState<AgentMode>('ask')
  const [turns, setTurns] = useState<ThreadTurn[]>([])
  // The answered turn the next question refines (nova#2341); `null` after "New question".
  const [followUp, setFollowUp] = useState<AskPrevious | null>(null)
  // Where the conversation the Agent reads begins in `turns`: 0, or after "New question".
  const [threadStart, setThreadStart] = useState(0)
  // The stored conversation this panel continues (#2466): its id, or `null` for a new one.
  const [conversation, setConversation] = useState<number | null>(null)
  const [busy, setBusy] = useState(false)
  const [continuing, setContinuing] = useState(false)
  const [continueError, setContinueError] = useState<unknown>(null)
  const [showHistory, setShowHistory] = useState(false)
  // The panel's width at `xl` (#2468): what this browser remembers, and the widest this
  // window allows right now — both change together when the window is resized.
  const [width, setWidth] = useState(storedWidth)
  const [maxWidth, setMaxWidth] = useState(allowedWidth)
  const [wide, setWide] = useState(wideViewport)
  const bodyRef = useRef<HTMLDivElement>(null)
  const inputRef = useRef<HTMLTextAreaElement>(null)
  // The stream the running question reads, so **Stop** can end it (#2467, D4).
  const abort = useRef<AbortController | null>(null)
  // Each turn's wrapper and its answer card, so the list can follow the conversation (#2434).
  const turnRefs = useRef(new Map<number, HTMLElement>())
  const answerRefs = useRef(new Map<number, HTMLElement>())
  // True while the person has scrolled up more than 120 px from the bottom.
  const scrolledUp = useRef(false)
  // When this panel itself last moved the list: its own scroll event arrives a frame later and
  // is not the person scrolling up (#2494, D2).
  const selfScrollAt = useRef(0)
  // `busy` is state, so two fast Enters would both pass its check; the ref is the guard.
  const inFlight = useRef(false)
  // React runs an effect twice in development; the question from outside is asked once.
  const askedInitial = useRef(false)

  const { selected, choose, promise } = useAgentModel(endpoints)
  // Who may use Agent mode at all (#2879), and why the chosen model may not act.
  const me = useMe()
  const agentBlocked = agentRefusal(me.data, endpoints, selected)
  const note = valuesNote(endpoints, selected)

  const examples = useQuery({ queryKey: ['ask', 'examples'], queryFn: () => api.readTables() })
  const exampleTables = (examples.data?.tables ?? []).slice(0, EXAMPLES)

  const history = useQuery({
    queryKey: CONVERSATIONS_KEY,
    queryFn: api.askConversations,
    enabled: showHistory,
    retry: false,
  })
  const conversations = history.data ?? []
  // The running and recently finished Agent runs of this person (#3723 slice 2): a run still
  // running for the open conversation is reattached so its turn keeps updating.
  const queryClient = useQueryClient()
  const runs = useAskRuns(5_000)
  const runningRun = conversation == null
    ? undefined
    : runs.find(run => run.conversation === conversation && run.state === 'running')
  const pods = useQuery({
    queryKey: ['agent-pods'],
    queryFn: api.agentPods,
    retry: false,
    // Only needed once a turn exists to continue; reading it at panel open would refetch
    // while the History menu is open.
    enabled: me.data?.agent_pods !== false && turns.length > 0,
  })
  const pod = Array.isArray(pods.data) ? pods.data.find(row => row.phase === 'Running') : undefined

  const sqlOfLastTurn = turns.length > 0 ? turns[turns.length - 1].answer?.sql ?? null : null

  function patchTurn(index: number, change: (turn: ThreadTurn) => Partial<ThreadTurn>) {
    setTurns(current => current.map((turn, i) => (i === index ? { ...turn, ...change(turn) } : turn)))
  }

  async function send(text?: string) {
    const q = (text ?? question).trim()
    if (!q || inFlight.current) return
    inFlight.current = true
    const index = turns.length
    const controller = new AbortController()
    abort.current = controller
    const pinned = context
    setTurns(current => [...current, { question: q, steps: [] }])
    // Asking means the person is at the conversation's end (#2494, D2).
    scrolledUp.current = false
    setQuestion('')
    setContext([])
    setBusy(true)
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
          mode,
          ...(pinned.length ? { context: pinned } : {}),
          ...(followUp ? { previous: followUp } : {}),
          ...(endpoint ? { endpoint } : {}),
          ...(thread.length ? { thread } : {}),
          ...(conversation != null ? { conversation } : {}),
        },
        {
          signal: controller.signal,
          onRun: run => {
            broadcastRunStarted(run)
            void queryClient.invalidateQueries({ queryKey: ASK_RUNS_KEY })
          },
          onStep: step => patchTurn(index, turn => ({ steps: [...turn.steps, step] })),
          onBudget: budget => patchTurn(index, () => ({ budget })),
          onAnswer: body => { answer = body },
          onError: error => { refusal = error },
        },
      )
      if (refusal) throw refusal
      if (!answer) throw new ApiError('The answer stopped before it finished. Try again.', 0)
      patchTurn(index, () => ({ answer }))
      // The answer names the conversation it joined; the next question continues it (#2466).
      setConversation(answer.conversationId ?? conversation ?? null)
      // The next question refines this answer, unless "New question" is pressed first.
      if (answer.sql !== null) {
        setFollowUp({ question: q, sql: answer.sql, tables: answer.tables })
      }
    } catch (e) {
      // A question the person stopped is not a failure to report (D4).
      if (controller.signal.aborted) {
        patchTurn(index, () => ({ stopped: true }))
      } else {
        // A spent budget is the API's 429: a calm notice, not a failure of the question.
        const budget = e instanceof ApiError && e.status === 429
        patchTurn(index, () => ({ error: { message: errorMessage(e), budget } }))
      }
    } finally {
      if (abort.current === controller) abort.current = null
      inFlight.current = false
      setBusy(false)
      inputRef.current?.focus()
    }
  }

  /** End the running question: the stream stops and the turn says so (D4). */
  function stop() {
    abort.current?.abort()
  }

  /** Hand the latest inline budget-exhausted question off to the managed pod (#3729). */
  async function continueInWorkspace(question: string) {
    const q = question.trim()
    if (!q || inFlight.current) return
    inFlight.current = true
    const index = turns.length
    const controller = new AbortController()
    abort.current = controller
    setBusy(true)
    setContinuing(true)
    setContinueError(null)
    let appended = false
    try {
      let name = pod?.name
      if (!name) {
        const started = await api.startAgentPod(selected)
        name = started.name
        if (started.phase !== 'Running') await waitForAgentPodRunning(name, controller.signal)
      }
      const run = await api.startPodJob(name, { question: q })
      setTurns(current => [...current, { question: q, steps: [] }])
      appended = true
      scrolledUp.current = false
      let settled: AskAnswer | undefined
      let refusal: ApiError | undefined
      let pending: AskPendingAction | undefined
      await api.attachRun(run.id, {
        signal: controller.signal,
        onStep: step => patchTurn(index, turn => ({ steps: [...turn.steps, step] })),
        onBudget: budget => patchTurn(index, () => ({ budget })),
        onPending: action => { pending = action },
        onAnswer: body => {
          const text = (body as unknown as { text?: string }).text ?? ''
          settled = {
            endpoint: 'your managed pod',
            model: '',
            tried: [],
            sql: null,
            sentence: text,
            tables: [],
            explain: 'not_run',
            error: null,
            mode: 'agent',
            text,
            steps: [],
            pendingAction: pending ?? null,
          }
        },
        onError: error => { refusal = error },
      })
      if (refusal) throw refusal
      if (!settled) throw new ApiError('The answer stopped before it finished. Try again.', 0)
      const body = settled
      patchTurn(index, turn => ({ answer: { ...body, steps: turn.steps } }))
    } catch (e) {
      if (controller.signal.aborted) {
        if (appended) patchTurn(index, () => ({ stopped: true }))
      } else if (appended) {
        const budget = e instanceof ApiError && e.status === 429
        patchTurn(index, () => ({ error: { message: errorMessage(e), budget } }))
      } else {
        setContinueError(e)
      }
    } finally {
      if (abort.current === controller) abort.current = null
      inFlight.current = false
      setBusy(false)
      setContinuing(false)
      void queryClient.invalidateQueries({ queryKey: ['agent-pods'] })
    }
  }

  /** Start over in the panel header: the turns so far are not the Agent's context any more. */
  function newQuestion() {
    setFollowUp(null)
    // A new conversation: the turns so far are not the Agent's context any more,
    // and the next question starts a conversation of its own (#2466) in Ask
    // (#2875: a new question never starts in Agent mode).
    setThreadStart(turns.length)
    setConversation(null)
    setMode('ask')
    setContext([])
  }

  /** Open this conversation on the full page: the turns go on there (D6). */
  function openFullScreen() {
    // A question still running is stopped and carried as stopped (#2592, option b):
    // the page then shows one conversation with every question answered or stopped.
    const running = abort.current !== null
    if (running) abort.current?.abort()
    const carried = running
      ? turns.map((turn, i) => (i === turns.length - 1 ? { ...turn, stopped: true } : turn))
      : turns
    // The turns and their conversation go on in the page (#2467, D6): the same
    // answers, and the page continues the same conversation.
    carryThread({ conversation, turns: carried, mode })
    onClose()
    navigate('/agent')
  }

  // The panel's own keys: Escape closes it, and ⌘/Ctrl+Enter opens the last statement
  // in the editor — the question asked in words becomes the statement the person runs,
  // but only there. ↑ recall lives in the shared composer.
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        e.preventDefault()
        onClose()
        return
      }
      if ((e.metaKey || e.ctrlKey) && e.key === 'Enter' && sqlOfLastTurn) {
        e.preventDefault()
        navigate(`/query?sql=${encodeURIComponent(sqlOfLastTurn)}`)
      }
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [sqlOfLastTurn, navigate, onClose])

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
    try {
      const detail = await api.askConversation(c.id)
      const restored = restoredTurns(detail)
      setTurns(restored.map(turn => ({ ...turn, steps: turn.answer?.steps ?? [] })))
      // The conversation is this one now, its first turn is where the thread starts, and the
      // next question is asked in the mode the conversation last ran in (#2875).
      setConversation(detail.id)
      setThreadStart(0)
      setFollowUp(null)
      setMode(modeOfTurns(restored))
      setContext([])
      scrolledUp.current = false
      setShowHistory(false)
    } catch {
      // The list stays open with its own sentence; nothing is shown half-restored.
    }
  }

  // Reattach to the open conversation's running turn (#3723 slice 2): its recorded steps
  // replay, then live ones until the answer. Aborting stops reading only, never the run.
  useEffect(() => {
    const run = runningRun
    if (!run || inFlight.current) return
    inFlight.current = true
    const index =
      turns.length > 0 && turns[turns.length - 1].question === run.question
        ? turns.length - 1
        : turns.length
    if (index === turns.length) {
      setTurns(current => [...current, { question: run.question, steps: [] }])
      scrolledUp.current = false
    }
    const controller = new AbortController()
    abort.current = controller
    setBusy(true)
    let active = true
    void (async () => {
      let answer: AskAnswer | undefined
      let refusal: unknown
      let pending: AskPendingAction | undefined
      try {
        await api.attachRun(run.id, {
          signal: controller.signal,
          onStep: step => { if (active) patchTurn(index, turn => ({ steps: [...turn.steps, step] })) },
          onBudget: budget => { if (active) patchTurn(index, () => ({ budget })) },
          onPending: action => { pending = action },
          onAnswer: body => { answer = body },
          onError: error => { refusal = error },
        })
        if (!active) return
        if (refusal) throw refusal
        if (!answer) throw new ApiError('The answer stopped before it finished. Try again.', 0)
        const body = pending && !answer.pendingAction ? { ...answer, pendingAction: pending } : answer
        patchTurn(index, () => ({ answer: body }))
        setConversation(body.conversationId ?? conversation ?? run.conversation ?? null)
        if (body.sql !== null) {
          setFollowUp({ question: run.question, sql: body.sql, tables: body.tables })
        }
      } catch (e) {
        if (!active) return
        if (controller.signal.aborted) {
          patchTurn(index, () => ({ stopped: true }))
        } else {
          const budget = e instanceof ApiError && e.status === 429
          patchTurn(index, () => ({ error: { message: errorMessage(e), budget } }))
        }
      } finally {
        if (abort.current === controller) {
          abort.current = null
          inFlight.current = false
          setBusy(false)
        }
        if (active) {
          void queryClient.invalidateQueries({ queryKey: ASK_RUNS_KEY })
          void queryClient.invalidateQueries({ queryKey: CONVERSATIONS_KEY })
        }
      }
    })()
    return () => {
      active = false
      controller.abort()
      if (abort.current === controller) {
        abort.current = null
        inFlight.current = false
        setBusy(false)
      }
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps -- one attachment per run id
  }, [runningRun?.id])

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
        selfScrollAt.current = performance.now()
        list.scrollTop = list.scrollHeight
        return
      }
      if (scrolledUp.current) return
      const answer = answerRefs.current.get(lastAnswered) ?? turnRefs.current.get(lastAnswered)
      if (!answer) return
      selfScrollAt.current = performance.now()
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
  // column at all (#2468, D1): the handle's range moves with the window. The navigation
  // collapsing or expanding moves `#main`'s left edge too, which changes the same maximum
  // (#2479, D2): an observer on `#main` catches that as well as a window resize.
  // `setMaxWidth` with an unchanged value does not re-render, so there is no loop.
  useEffect(() => {
    const sync = () => {
      setMaxWidth(allowedWidth())
      setWide(wideViewport())
    }
    window.addEventListener('resize', sync)
    const page = document.getElementById('main')
    const observer = page && typeof ResizeObserver !== 'undefined' ? new ResizeObserver(sync) : null
    if (page && observer) observer.observe(page)
    return () => {
      window.removeEventListener('resize', sync)
      observer?.disconnect()
    }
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
      <div className="h-14 shrink-0 border-b border-border px-3 flex items-center gap-1" data-testid="ask-header">
        <span className="mr-auto flex items-center gap-2 text-sm font-medium">
          <Icon name="spark" className="w-4 h-4 text-text-mute" />
          Agent
        </span>
        {(followUp !== null || conversation !== null) && (
          <HeaderButton label="New question" icon="plus" onClick={newQuestion} />
        )}
        <HeaderButton label="Open full screen" icon="maximize" onClick={openFullScreen} />
        <HeaderButton label="History" icon="clock" onClick={() => setShowHistory(v => !v)} expanded={showHistory} controls="ask-history" />
        <AskUsageMenu />
        <HeaderButton label="Close Agent" icon="x" onClick={onClose} />
      </div>

      <div
        ref={bodyRef}
        className="flex-1 overflow-y-auto px-4 py-3 space-y-4"
        onScroll={e => {
          // The panel's own scroll (a new question, an answer opening) lands here a frame
          // later; it is not the person scrolling up (#2494, D2).
          if (performance.now() - selfScrollAt.current < 250) return
          const el = e.currentTarget
          scrolledUp.current = el.scrollHeight - el.scrollTop - el.clientHeight > 120
        }}
      >
        {showHistory ? (
          <AgentHistory
            conversations={conversations}
            currentId={conversation}
            error={history.error}
            runs={runs}
            onOpen={(c) => void openConversation(c)}
          />
        ) : (
          <>
            <AgentThread
              turns={turns}
              busy={busy}
              variant="panel"
              onAskAgain={q => void send(q)}
              onContinueInWorkspace={
                me.data?.agent_pods !== false
                && turns[turns.length - 1]?.answer?.mode === 'agent'
                && (!busy || continuing)
                  ? q => void continueInWorkspace(q)
                  : undefined
              }
              continuingInWorkspace={continuing}
              turnRef={(i, el) => { if (el) turnRefs.current.set(i, el); else turnRefs.current.delete(i) }}
              answerRef={(i, el) => { if (el) answerRefs.current.set(i, el); else answerRefs.current.delete(i) }}
            />

            {turns.length === 0 && !busy && (
              <div className="space-y-3">
                <p className="text-sm text-text-dim">{EMPTY}</p>
                {exampleTables.map(table => {
                  const ask = `How many rows did ${table.namespace}.${table.name} get yesterday?`
                  return (
                    <Button
                      key={`${table.namespace}.${table.name}`}
                      type="button"
                      variant="raised"
                      className="text-left text-sm w-full"
                      onClick={() => void send(ask)}
                    >{ask}</Button>
                  )
                })}
              </div>
            )}
          </>
        )}
      </div>

      <div className="shrink-0 border-t border-border px-4 py-2">
        {continueError != null && <div className="mb-2"><ErrorBox error={continueError} /></div>}
        <AgentComposer
          value={question}
          onChange={setQuestion}
          onSend={() => void send()}
          busy={busy}
          onStop={stop}
          mode={mode}
          onMode={setMode}
          agentBlocked={agentBlocked}
          valuesNote={note}
          context={context}
          onContext={setContext}
          inputRef={inputRef}
          recall={turns[turns.length - 1]?.question}
        >
          <div className="min-w-0">
            <AgentModelPicker
              endpoints={endpoints}
              selected={selected}
              onSelect={choose}
              promise={promise}
              id="ask-endpoint"
            />
          </div>
        </AgentComposer>
      </div>
    </aside>
  )
}
