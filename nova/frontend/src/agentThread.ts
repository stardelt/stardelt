/**
 * The Agent's conversation, shared by the side panel and the full-screen page
 * (stardelt/stardelt#2418, D4).
 *
 * A turn is one question and what came back; `turnsToThread` is the shape the backend reads
 * as the conversation so far (`POST /api/ask` body `thread`, stardelt/stardelt#2434) — the
 * question, and the words the person actually saw. "Open full screen" carries that same
 * thread over under [`AGENT_THREAD_KEY`], so the page continues the conversation the panel
 * began rather than starting a second one.
 */
import type { AskAnswer, AskTurn } from './api'

/** What one question left: its answer, or why it has none. */
export type Turn = {
  question: string
  answer?: AskAnswer
  /** `budget` marks a spent quota: a notice, never a red error. */
  error?: { message: string; budget: boolean }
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
  const text = answer.mode === 'agent' ? answer.text ?? answer.sentence : answer.sentence
  const parts = [text, answer.mode === 'agent' ? (answer.sql ? `SQL: ${answer.sql}` : '') : answer.sql ?? '']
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

/** Keep the thread for the page; a browser that refuses storage simply starts a new one. */
export function carryThread(thread: AskTurn[]): void {
  try {
    sessionStorage.setItem(AGENT_THREAD_KEY, JSON.stringify(thread.slice(-MAX_THREAD_TURNS)))
  } catch {
    // No storage: the page opens on an empty thread instead of failing to open.
  }
}

/** The thread the panel handed over, as the page reads it; nothing stored is no thread. */
export function carriedThread(): AskTurn[] {
  try {
    const raw = sessionStorage.getItem(AGENT_THREAD_KEY)
    if (raw == null) return []
    const parsed: unknown = JSON.parse(raw)
    if (!Array.isArray(parsed)) return []
    return parsed
      .filter((turn): turn is AskTurn =>
        typeof turn === 'object' && turn !== null &&
        typeof (turn as AskTurn).question === 'string' &&
        typeof (turn as AskTurn).answer === 'string')
      .slice(-MAX_THREAD_TURNS)
  } catch {
    return []
  }
}

/** One cell of a `sql_read` row as text; `null` reads as an empty cell. */
export function cellText(value: unknown): string {
  if (value === null || value === undefined) return ''
  if (typeof value === 'object') return JSON.stringify(value)
  return String(value)
}
