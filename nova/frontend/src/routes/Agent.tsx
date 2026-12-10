/**
 * Agent, full screen (stardelt/stardelt#2418 D3, reshaped by stardelt/stardelt#2467 D3): one
 * conversation column, with History beside it.
 *
 * Every turn keeps its whole answer — the words, the steps it took, the result it read and
 * the statement it checked — drawn by the same `AgentAnswer` as the panel. A question that
 * runs shows its steps as they stream in and how long the wait has been, and **Stop** ends
 * it. The composer is a field that grows with the question (D5).
 *
 * The panel hands its turns and their conversation over (`Open full screen`, D6), so the
 * page continues the conversation rather than starting a second one.
 */
import { useEffect, useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import {
  ApiError,
  api,
  errorMessage,
  type AskAnswer,
  type AskConversationSummary,
  type AskPendingAction,
  type AskStep,
} from '../api'
import { carriedThread, modeOfTurns, restoredTurns, turnsToThread, type CarriedThread, type Turn } from '../agentThread'
import { AgentAnswer } from '../components/AgentAnswer'
import { AgentComposer, agentRefusal, type AgentMode } from '../components/AgentComposer'
import { AgentHistory, CONVERSATIONS_KEY } from '../components/AgentHistory'
import { AgentModelPicker, askEndpointsOf, useAgentModel } from '../components/AgentModelPicker'
import { AgentPodCard } from '../components/AgentPodCard'
import { Button } from '@/components/ui/button'
import { useMe } from '../hooks'

/** One turn of the page: the shared turn, plus the steps the answer is taking. */
type PageTurn = Turn & { steps: AskStep[] }

const EMPTY =
  'Ask reads the tables you can see and answers, and it changes nothing. Switch to Agent to let it propose changes. Each one runs as you, only after you approve it.'

export default function Agent() {
  // The Shell keeps this list for the Agent button; the page reads the same cache entry.
  const endpointsQuery = useQuery({
    queryKey: ['model-endpoints'],
    queryFn: api.modelEndpoints,
    staleTime: 60_000,
  })
  const endpoints = askEndpointsOf(endpointsQuery.data)
  const { selected, choose, promise } = useAgentModel(endpoints)
  // Who may use Agent mode at all (#2879), and why the chosen model may not act.
  const me = useMe()
  const agentBlocked = agentRefusal(me.data, endpoints, selected)

  // The person's managed pod (#2384 slice 4b-ii-b): while it is Running it answers, so a long
  // task runs in the cluster rather than in this tab. The card above the composer owns the same
  // query key, so this is one cache entry, not a second poll.
  const pods = useQuery({
    queryKey: ['agent-pods'],
    queryFn: api.agentPods,
    retry: false,
  })
  const pod = pods.data?.find(row => row.phase === 'Running')

  // The conversations in History, and the one the page continues (#2466).
  const history = useQuery({
    queryKey: CONVERSATIONS_KEY,
    queryFn: api.askConversations,
    retry: false,
  })
  const conversations = history.data ?? []

  // The turns the panel handed over with "Open full screen" (D6); read once.
  const carried = useRef<CarriedThread | null>(null)
  if (carried.current === null) carried.current = carriedThread()
  const start = carried.current
  const [turns, setTurns] = useState<PageTurn[]>(
    () => start.turns.map(turn => ({ ...turn, steps: turn.answer?.steps ?? [] })),
  )
  const [conversation, setConversation] = useState<number | null>(start.conversation)
  // The mode the next question runs in (#2875): the panel's, for a carried thread; else Ask.
  const [mode, setMode] = useState<AgentMode>(start.mode)
  const [question, setQuestion] = useState('')
  const [busy, setBusy] = useState(false)
  // The drawer History becomes on a phone (D3).
  const [drawer, setDrawer] = useState(false)
  const abort = useRef<AbortController | null>(null)
  // `busy` is state, so two fast Enters would both pass its check; the ref is the guard.
  const inFlight = useRef(false)
  const scrollRef = useRef<HTMLDivElement>(null)
  const turnRefs = useRef(new Map<number, HTMLElement>())

  // One question at a time, and leaving the page stops the stream it is reading.
  useEffect(() => () => abort.current?.abort(), [])

  const answered = turns.reduce((count, turn) => count + (turn.answer ? 1 : 0), 0)

  // The column follows the conversation: the running turn stays at the bottom, and an
  // answer opens at its first line when it is taller than the column.
  useEffect(() => {
    const list = scrollRef.current
    if (!list) return
    const frame = requestAnimationFrame(() => {
      const last = turnRefs.current.get(turns.length - 1)
      if (busy || !last || last.offsetHeight <= list.clientHeight) {
        list.scrollTop = list.scrollHeight
        return
      }
      last.scrollIntoView({ block: 'start' })
    })
    return () => cancelAnimationFrame(frame)
  }, [turns.length, busy, answered])

  /** Change one turn in place, without touching the others. */
  function patchTurn(index: number, change: (turn: PageTurn) => Partial<PageTurn>) {
    setTurns(current => current.map((turn, i) => (i === index ? { ...turn, ...change(turn) } : turn)))
  }

  async function send(text?: string) {
    const q = (text ?? question).trim()
    if (!q || inFlight.current) return
    inFlight.current = true
    const index = turns.length
    const controller = new AbortController()
    abort.current = controller
    setTurns(current => [...current, { question: q, steps: [] }])
    setQuestion('')
    setBusy(true)
    // Two values the handlers write and the code after the stream reads; `askStream` resolves
    // only after one of them arrived, or throws when the stream ended without either.
    let settled: AskAnswer | undefined
    let refusal: ApiError | undefined
    // A pod answer carries no steps of its own: they are the turn's, taken at settle time (D2).
    let fromPod = false
    // The checked plan, when the pod proposes one in Agent mode (slice 6).
    let pending: AskPendingAction | undefined
    try {
      // The conversation so far, as the model reads it (#2434): every answered turn.
      const thread = turnsToThread(turns)
      if (pod) {
        fromPod = true
        await api.agentPodAskStream(
          pod.name,
          { question: q, thread, mode },
          {
            signal: controller.signal,
            onStep: step => patchTurn(index, turn => ({ steps: [...turn.steps, step] })),
            onPending: action => { pending = action },
            onAnswer: body => {
              // The harness answers words and steps; the rest of `AskAnswer` is what the pod
              // cannot produce (no votes, no statement, no proposed change) — D2.
              settled = {
                endpoint: 'your managed pod',
                model: '',
                tried: [],
                sql: null,
                sentence: (body as unknown as { text?: string }).text ?? '',
                tables: [],
                explain: 'not_run',
                error: null,
                mode,
                text: (body as unknown as { text?: string }).text ?? '',
                steps: [],
                pendingAction: pending ?? null,
              }
            },
            onError: error => { refusal = error },
          },
        )
      } else {
        await api.askStream(
          {
            question: q,
            mode,
            ...(selected === 'auto' ? {} : { endpoint: selected }),
            ...(thread.length ? { thread } : {}),
            ...(conversation !== null ? { conversation } : {}),
          },
          {
            signal: controller.signal,
            onStep: step => patchTurn(index, turn => ({ steps: [...turn.steps, step] })),
            onAnswer: body => { settled = body },
            onError: error => { refusal = error },
          },
        )
      }
      if (refusal) throw refusal
      if (!settled) {
        throw new ApiError('The answer stopped before it finished. Try again.', 0)
      }
      const body = settled
      // `AgentAnswer` reads `answer.steps` before the live list, so a pod answer takes the
      // turn's steps here; Nova's answer already carries its own.
      patchTurn(index, turn => ({ answer: fromPod ? { ...body, steps: turn.steps } : body }))
      // The answer names the conversation it joined; the next question continues it (#2466).
      setConversation(body.conversationId ?? conversation ?? null)
    } catch (e) {
      // A question the person stopped is not a failure to report (D4).
      if (controller.signal.aborted) {
        patchTurn(index, () => ({ stopped: true }))
      } else {
        // A spent budget is the API's 429: a calm notice, not a failure.
        const budget = e instanceof ApiError && e.status === 429
        patchTurn(index, () => ({ error: { message: errorMessage(e), budget } }))
      }
    } finally {
      if (abort.current === controller) abort.current = null
      inFlight.current = false
      setBusy(false)
    }
  }

  /** End the running question: the stream stops and the turn says so (D4). */
  function stop() {
    abort.current?.abort()
  }

  /** Begin again: no turns, no conversation to continue, and Ask for the next question. */
  function newConversation() {
    abort.current?.abort()
    inFlight.current = false
    setTurns([])
    setConversation(null)
    setMode('ask')
    setQuestion('')
    setBusy(false)
    setDrawer(false)
  }

  /** Show a stored conversation with every turn; the model is never asked again (#2466). */
  async function openConversation(c: AskConversationSummary) {
    try {
      const detail = await api.askConversation(c.id)
      abort.current?.abort()
      inFlight.current = false
      setBusy(false)
      const restored = restoredTurns(detail)
      setTurns(restored.map(turn => ({ ...turn, steps: turn.answer?.steps ?? [] })))
      setConversation(detail.id)
      // The conversation continues in the mode its last turn ran in (#2875).
      setMode(modeOfTurns(restored))
      setQuestion('')
      setDrawer(false)
    } catch {
      // The list stays open with its own sentence; nothing is shown half-restored.
    }
  }

  /** One History list, in the sidebar and in the phone's drawer. */
  function historyList() {
    return (
      <AgentHistory
        conversations={conversations}
        error={history.error}
        onOpen={(c) => void openConversation(c)}
      />
    )
  }

  return (
    <div className="flex h-[calc(100dvh-6.5rem-4rem)] flex-col gap-3 md:flex-row md:gap-4">
      {/* 6.5 rem: the header and main's padding; 4 rem: the Agent section's tab strip (#2880). */}
      {/* History: a sidebar from md up, a drawer below it (D3). */}
      <aside
        className="card hidden min-h-0 w-[260px] shrink-0 flex-col md:flex"
        aria-label="Conversations"
        data-testid="agent-history"
      >
        <div className="flex h-12 shrink-0 items-center border-b border-border px-3">
          <Button type="button" className="px-2 py-1 text-xs" onClick={newConversation}>
            New conversation
          </Button>
        </div>
        <div className="min-h-0 flex-1 overflow-y-auto px-2 py-2">{historyList()}</div>
      </aside>

      {/* The conversation: the turns, then the composer pinned at its foot. */}
      <section
        className="card flex min-h-0 flex-1 flex-col"
        aria-label="The conversation"
        data-testid="agent-conversation"
      >
        <div className="flex h-12 shrink-0 items-center gap-2 border-b border-border px-3">
          <span className="text-sm font-medium">Agent</span>
          <Button
            type="button"
            variant="raised"
            className="ml-auto px-2 py-1 text-xs md:hidden"
            aria-expanded={drawer}
            aria-controls="agent-history-drawer"
            onClick={() => setDrawer(value => !value)}
          >History</Button>
        </div>

        <div
          ref={scrollRef}
          className="min-h-0 flex-1 space-y-5 overflow-y-auto px-3 py-4"
          data-testid="agent-turns"
        >
          <div className="mx-auto w-full max-w-3xl space-y-5">
            {turns.length === 0 && !busy && <p className="text-sm text-text-dim">{EMPTY}</p>}
            {turns.map((turn, index) => {
              const running = busy && index === turns.length - 1 && !turn.answer && !turn.stopped && !turn.error
              return (
                <div
                  key={index}
                  className="space-y-2"
                  data-testid="agent-turn"
                  ref={el => {
                    if (el) turnRefs.current.set(index, el)
                    else turnRefs.current.delete(index)
                  }}
                >
                  <div className="ml-auto w-fit max-w-[85%] rounded-[12px] border border-accent/30 bg-accent/15 px-3 py-2 text-sm">
                    {turn.question}
                  </div>
                  {turn.error && (
                    turn.error.budget
                      ? <div role="status" className="rounded-[10px] border border-border bg-bg-soft p-3 text-sm text-text-dim">{turn.error.message}</div>
                      : <div role="alert" className="rounded-[10px] border border-red-400/40 bg-red-400/10 p-3 text-sm text-bad">{turn.error.message}</div>
                  )}
                  {turn.stopped && (
                    <div className="flex items-center gap-3">
                      <p className="text-xs text-text-mute" data-testid="agent-stopped">Stopped</p>
                      <Button
                        type="button"
                        variant="raised"
                        className="px-2 py-1 text-xs"
                        onClick={() => void send(turn.question)}
                      >Ask again</Button>
                    </div>
                  )}
                  {(turn.answer || running) && (
                    <AgentAnswer
                      answer={turn.answer}
                      question={turn.question}
                      live={running ? turn.steps : undefined}
                    />
                  )}
                </div>
              )
            })}
          </div>
        </div>

        <div className="shrink-0 border-t border-border p-3">
          <div className="mx-auto w-full max-w-3xl">
            <AgentComposer
              value={question}
              onChange={setQuestion}
              onSend={() => void send()}
              busy={busy}
              onStop={stop}
              mode={mode}
              onMode={setMode}
              agentBlocked={agentBlocked}
            >
              <div className="min-w-0">
                <AgentModelPicker
                  endpoints={endpoints}
                  selected={selected}
                  onSelect={choose}
                  promise={promise}
                  id="agent-endpoint"
                />
              </div>
              <AgentPodCard modelEndpoint={selected} />
              {(turns.length > 0 || conversation !== null) && (
                <Button type="button" variant="raised" className="px-2 py-1 text-xs" onClick={newConversation}>
                  New question
                </Button>
              )}
            </AgentComposer>
          </div>
        </div>
      </section>

      {drawer && (
        <div className="fixed inset-0 z-50 md:hidden" role="dialog" aria-label="Conversations">
          <div className="absolute inset-0 bg-black/40" onClick={() => setDrawer(false)} />
          <aside
            id="agent-history-drawer"
            className="relative flex h-full w-[85%] max-w-[320px] flex-col border-r border-border bg-bg"
          >
            <div className="flex h-12 shrink-0 items-center gap-2 border-b border-border px-3">
              <span className="mr-auto text-sm font-medium">Conversations</span>
              <Button type="button" variant="raised" className="px-2.5 py-2" aria-label="Close history" onClick={() => setDrawer(false)}>✕</Button>
            </div>
            <div className="shrink-0 px-3 py-2">
              <Button type="button" className="w-full px-2 py-1 text-xs" onClick={newConversation}>
                New conversation
              </Button>
            </div>
            <div className="min-h-0 flex-1 overflow-y-auto px-2 pb-3">{historyList()}</div>
          </aside>
        </div>
      )}
    </div>
  )
}
