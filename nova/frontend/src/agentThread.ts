/**
 * The Agent's conversation, shared by the side panel and the full-screen page
 * (stardelt/stardelt#2418, D4).
 *
 * A turn is one question and what came back; `turnsToThread` is the shape the backend reads
 * as the conversation so far (`POST /api/ask` body `thread`, stardelt/stardelt#2434) — the
 * question, and the words the person actually saw. "Open full screen" carries the panel's
 * turns and the conversation they belong to over under [`AGENT_THREAD_KEY`]
 * (stardelt/stardelt#2467, D6), so the page continues the conversation the panel began
 * rather than starting a second one.
 */
import type { AskAnswer, AskActionResult, AskConversationDetail, AskStoredAnswer, AskTurn } from './api'
import type { AgentMode } from './components/AgentComposer'

/** What one question left: its answer, or why it has none. */
export type Turn = {
  question: string
  answer?: AskAnswer
  /** `budget` marks a spent quota: a notice, never a red error. */
  error?: { message: string; budget: boolean }
  /** The person stopped the stream before the answer came (#2467, D4). */
  stopped?: boolean
}

/** The panel's turns and the conversation they belong to, as the page reads them back. */
export type CarriedThread = {
  /** The stored conversation the turns come from, or `null` for one this browser began. */
  conversation: number | null
  turns: Turn[]
  /** The mode the panel was in, so the page continues the conversation in it (#2875). */
  mode: AgentMode
}

/**
 * The mode a stored conversation continues in (#2875): its last turn's `agent`, and `ask`
 * for every other turn — an Ask turn, a `sql` one, or a row stored before modes existed.
 */
export function modeOfTurns(turns: Turn[]): AgentMode {
  return turns.length > 0 && turns[turns.length - 1].answer?.mode === 'agent' ? 'agent' : 'ask'
}

/** How many turns of the conversation one question carries (the API's limit). */
export const MAX_THREAD_TURNS = 10

/** Where the panel keeps the thread "Open full screen" hands to the page. */
export const AGENT_THREAD_KEY = 'stardelt.agent.thread'

/**
 * One answered question as the Agent reads it back: its question and the words the person
 * saw — an agent answer's `text` (and its SQL), a SQL answer's sentence and statement.
 */
export function turnToThread(turn: Turn): AskTurn {
  const answer = turn.answer as AskAnswer
  const text = answer.mode !== 'sql' ? answer.text ?? answer.sentence : answer.sentence
  const parts = [text, answer.mode !== 'sql' ? (answer.sql ? `SQL: ${answer.sql}` : '') : answer.sql ?? '']
    .filter(part => part !== '')
  return { question: turn.question, answer: parts.join('\n\n') }
}

/**
 * The conversation as the Agent reads it (#2434, D4): each answered turn's question and the
 * words the person saw. A turn that ended in an error or a budget notice is left out; the
 * last 10 stay.
 */
export function turnsToThread(turns: Turn[]): AskTurn[] {
  const thread: AskTurn[] = []
  for (const turn of turns) {
    if (!turn.answer || turn.error) continue
    thread.push(turnToThread(turn))
  }
  return thread.slice(-MAX_THREAD_TURNS)
}

/** Keep the panel's turns, their conversation and the mode for the page (#2467, D6). */
export function carryThread(value: CarriedThread): void {
  try {
    sessionStorage.setItem(AGENT_THREAD_KEY, JSON.stringify({
      conversation: value.conversation,
      turns: value.turns.slice(-MAX_THREAD_TURNS),
      mode: value.mode,
    }))
  } catch {
    // No storage: the page opens on an empty conversation instead of failing to open.
  }
}

/** The turns and conversation the panel handed over; nothing stored is an empty conversation. */
export function carriedThread(): CarriedThread {
  const empty: CarriedThread = { conversation: null, turns: [], mode: 'ask' }
  try {
    const raw = sessionStorage.getItem(AGENT_THREAD_KEY)
    if (raw == null) return empty
    const parsed: unknown = JSON.parse(raw)
    if (typeof parsed !== 'object' || parsed === null) return empty
    const value = parsed as { conversation?: unknown; turns?: unknown; mode?: unknown }
    const conversation = typeof value.conversation === 'number' ? value.conversation : null
    if (!Array.isArray(value.turns)) return empty
    // The page continues in the panel's mode; without one it starts in Ask (#2875).
    const mode: AgentMode = value.mode === 'agent' ? 'agent' : 'ask'
    const turns = value.turns
      .filter((turn): turn is Turn =>
        typeof turn === 'object' && turn !== null &&
        typeof (turn as Turn).question === 'string' &&
        ((turn as Turn).answer === undefined || typeof (turn as Turn).answer === 'object'))
      .slice(-MAX_THREAD_TURNS)
    return { conversation, turns, mode }
  } catch {
    return empty
  }
}

/**
 * A stored turn's answer as the answer card reads it (#2466, #2511): the words, the steps,
 * the statements, and the proposal the turn made with the decision since taken on it.
 * History keeps no rows, no thinking and no conversation id.
 */
export function restoredAnswer(stored: AskStoredAnswer): AskAnswer {
  const action = stored.action
  // The decision already taken, so the card opens on its outcome (#2511, D3).
  const decided: AskActionResult | null = action && action.status !== 'pending'
    ? {
        status: action.status as AskActionResult['status'],
        result: (action.result ?? null) as AskActionResult['result'],
      }
    : null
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
    mode: stored.mode === 'ask' ? 'ask' : stored.mode === 'agent' ? 'agent' : stored.mode === 'sql' ? 'sql' : undefined,
    text: stored.text ?? null,
    steps: stored.steps,
    draftSql: stored.draftSql ?? null,
    pendingAction: action
      ? {
          id: action.id,
          statement: action.statement,
          reason: action.reason,
          expiresAt: action.expiresAt,
          // History carries the stored plan steps (#3226); rows stored before
          // the change carry none, so the one statement stays the one step.
          steps: action.steps?.length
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
                }]
              : [],
        }
      : null,
    actionOutcome: decided,
  }
}

/** One stored conversation as the turns the panel and the page draw (#2466, D4). */
export function restoredTurns(detail: AskConversationDetail): Turn[] {
  return detail.turns.map(turn => ({ question: turn.question, answer: restoredAnswer(turn.answer) }))
}

/**
 * The conversation id from the Agent page's `conversation` query parameter
 * (stardelt/stardelt#3936): a positive integer only, so a user-controlled value can never
 * reach the path segment of `GET /api/ask/conversations/<id>`. Anything else is `null`.
 */
export function conversationParam(value: string | null): number | null {
  if (value === null || !/^[1-9][0-9]*$/.test(value)) return null
  const n = Number(value)
  return Number.isSafeInteger(n) ? n : null
}

/** One cell of a `sql_read` row as text; `null` reads as an empty cell. */
export function cellText(value: unknown): string {
  if (value === null || value === undefined) return ''
  if (typeof value === 'object') return JSON.stringify(value)
  return String(value)
}
