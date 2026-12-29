/**
 * The Agent's composer, shared by the panel and the full-screen page (stardelt/stardelt#2467,
 * D5): a `textarea` that grows from one line to eight, **Enter** to send and **Shift+Enter**
 * for a new line.
 *
 * While a question runs the send button becomes **Stop**, which ends the stream (D4); the
 * mode switch, the model picker and **New question** sit beside the field as `children`.
 *
 * **Ask | Agent** is the mode the next question runs in (stardelt/stardelt#2875, D1 of
 * stardelt/stardelt#2872): Ask reads only, Agent may propose a change the person approves.
 * The person chooses it here, with a click or **Alt+M** from the field; **Shift+Tab** in the
 * field does not move focus, so the control is reachable without leaving the question.
 * **↑** in the empty field recalls the last question.
 */
import { useEffect, useRef, useState, type ReactNode, type RefObject } from 'react'
import type { ContextRef, Me, ModelEndpoint } from '../api'
import { Button } from '@/components/ui/button'
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip'
import { ContextChips, ContextPicker } from './ContextPicker'

/** One line of the field, and the most it shows before it scrolls. */
const LINE = 24
const LINES = 8

/**
 * Why Agent mode may not run (stardelt/stardelt#2879), in the words the backend refuses
 * with: the group rule first, then the endpoint's own switch.
 */
export const AGENT_GROUPS_REFUSAL =
  'agent mode is limited to the groups an administrator named (agentWriteGroups)'
export const AGENT_WRITES_REFUSAL =
  'this model may not act; an administrator allows it with spec.agentWrites, or use Ask'

/**
 * The sentence the Agent switch carries when Agent mode may not run: the caller is in none
 * of the groups `/api/me` reports, or the chosen endpoint may not act. `undefined` when it
 * may run. The test is `=== true`, like the backend's `spec.agent_writes`: a row that does
 * not say so — an older server, a fixture — may not act. On Auto, only a list where no
 * endpoint may act blocks it: the backend ranks the rest and refuses only when none is left.
 */
export function agentRefusal(
  me: Me | undefined,
  endpoints: ModelEndpoint[],
  selected: string,
): string | undefined {
  if (me?.agent_writes === false) return AGENT_GROUPS_REFUSAL
  if (selected === 'auto') {
    const some = endpoints.some(e => e.agentWrites === true)
    return endpoints.length > 0 && !some ? AGENT_WRITES_REFUSAL : undefined
  }
  const endpoint = endpoints.find(e => e.name === selected)
  return endpoint?.agentWrites !== true ? AGENT_WRITES_REFUSAL : undefined
}

/** What the chosen model sees of the person's data, said before the question (#3112). */
export const NO_VALUES_NOTE = 'This model does not see your data’s values: it gets column names and row counts only.'
export const ONE_VALUE_NOTE = 'This model sees single numbers (a count, a sum), never rows of your data.'

/**
 * The note beside the mode switch: `undefined` when the model receives rows (`sendRows`).
 * On Auto the note shows when no endpoint receives rows, and names single numbers only
 * when every endpoint allows them.
 */
export function valuesNote(endpoints: ModelEndpoint[], selected: string): string | undefined {
  const pool = selected === 'auto' ? endpoints : endpoints.filter(e => e.name === selected)
  if (pool.length === 0 || pool.some(e => e.sendRows === true)) return undefined
  return pool.every(e => e.sendAggregates === true) ? ONE_VALUE_NOTE : NO_VALUES_NOTE
}

/** The mode a question runs in, as the switch offers it and its tooltip promises. */
export const MODES = [
  { mode: 'ask', label: 'Ask', help: 'Reads only. It can explain and suggest, and it changes nothing.' },
  { mode: 'agent', label: 'Agent', help: 'May change things you may change. Each change waits for your approval.' },
] as const

/** The mode the switch is on, and how to choose another (D1 of #2872). */
export type AgentMode = (typeof MODES)[number]['mode']

export function AgentComposer({ value, onChange, onSend, busy, onStop, mode, onMode, agentBlocked, valuesNote: note, context, onContext, children, inputRef, recall }: {
  value: string
  onChange: (value: string) => void
  /** Send the question now. */
  onSend: () => void
  /** The assets pinned to this question (`@` in the composer), shown as chips. */
  context: ContextRef[]
  /** Add or remove a pinned asset, or clear them after a question is sent. */
  onContext: (context: ContextRef[]) => void
  /** A question is running: the send button is **Stop**. */
  busy: boolean
  onStop: () => void
  /** The mode this question runs in: Ask by default, Agent when the person says so. */
  mode: AgentMode
  /** The person chose a mode, by click or **Alt+M**. */
  onMode: (mode: AgentMode) => void
  /**
   * Why Agent may not run right now (#2879), or `undefined` when it may: the switch shows
   * the sentence on hover and refuses to choose Agent.
   */
  agentBlocked?: string
  /** What the model sees of the data, beside the mode switch (#3112); hidden when undefined. */
  valuesNote?: string
  /** The model picker and **New question**, beside the field. */
  children?: ReactNode
  /** The field itself, for a caller that focuses it (the panel's ArrowUp recall). */
  inputRef?: RefObject<HTMLTextAreaElement | null>
  /** The last question asked here: ↑ in the empty field puts it back (#3111 A1, both surfaces). */
  recall?: string
}) {
  const own = useRef<HTMLTextAreaElement>(null)
  const field = inputRef ?? own
  const [pickerOpen, setPickerOpen] = useState(false)

  // A restriction that appears while Agent is chosen — the person picked an endpoint that
  // may not act — puts the next question back in Ask.
  useEffect(() => {
    if (agentBlocked && mode === 'agent') onMode('ask')
  }, [agentBlocked, mode, onMode])

  // Grow with the text, from one line to eight; past that the field scrolls.
  useEffect(() => {
    const el = field.current
    if (!el) return
    el.style.height = 'auto'
    el.style.height = `${Math.min(el.scrollHeight, LINE * LINES)}px`
  }, [value, field])

  return (
    <form
      className="space-y-1"
      onSubmit={e => {
        e.preventDefault()
        onSend()
      }}
    >
      <ContextChips value={context} onRemove={index => onContext(context.filter((_, i) => i !== index))} />
      <div className="flex items-end gap-2">
        <textarea
          ref={field}
          rows={1}
          className="input flex-1 resize-none py-1.5 leading-6"
          style={{ maxHeight: LINE * LINES }}
          placeholder={mode === 'ask' ? 'Ask about your data…' : 'Tell the agent what to do…'}
          aria-label="Ask the agent a question"
          value={value}
          onChange={e => {
            const next = e.target.value
            const caret = e.target.selectionStart ?? next.length
            // `@` at the start of a word opens the picker and leaves the question intact.
            if (
              next.length === value.length + 1 &&
              caret > 0 &&
              next[caret - 1] === '@' &&
              (caret === 1 || /\s/.test(next[caret - 2] ?? ''))
            ) {
              onChange(next.slice(0, caret - 1) + next.slice(caret))
              setPickerOpen(true)
              return
            }
            onChange(next)
          }}
          onKeyDown={e => {
            // Enter sends; Shift+Enter is the newline a longer question needs.
            if (e.key === 'Enter' && !e.shiftKey) {
              e.preventDefault()
              onSend()
              return
            }
            // Shift+Tab stays in the field (#2875): the mode is chosen from here with Alt+M.
            if (e.key === 'Tab' && e.shiftKey) {
              e.preventDefault()
              return
            }
            // ↑ in an empty field recalls the last question, to ask it again or change it.
            if (e.key === 'ArrowUp' && value === '' && recall) {
              e.preventDefault()
              onChange(recall)
              return
            }
            // Alt+M toggles the mode without leaving the question. `code` catches a layout
            // where Option+M writes another character (`µ` on a Mac). A blocked Agent keeps
            // the question in Ask.
            if (e.altKey && (e.code === 'KeyM' || e.key.toLowerCase() === 'm')) {
              e.preventDefault()
              if (mode === 'ask' && agentBlocked) return
              onMode(mode === 'ask' ? 'agent' : 'ask')
            }
          }}
        />
        {busy ? (
          <Button variant="raised" size="sm" type="button" aria-label="Stop" onClick={onStop}>Stop</Button>
        ) : (
          <Button type="submit" size="sm" aria-label="Send the question">↵</Button>
        )}
      </div>
      <div className="flex flex-wrap items-center gap-2 px-1">
        <div
          className="flex items-center gap-1"
          role="group"
          aria-label="Mode"
          aria-keyshortcuts="Alt+M"
          title="Alt+M switches between Ask and Agent"
          data-testid="agent-mode"
        >
          {MODES.map(option => {
            const blocked = option.mode === 'agent' ? agentBlocked : undefined
            return (
              <Tooltip key={option.mode}>
                <TooltipTrigger
                  render={
                    // `aria-disabled`, not `disabled`: a natively disabled button fires no
                    // hover or focus, so the sentence explaining the restriction could not
                    // be read. The click and Alt+M below are the refusal.
                    <Button
                      type="button"
                      size="xs"
                      variant={mode === option.mode ? 'default' : 'raised'}
                      className={blocked ? 'cursor-not-allowed opacity-50' : undefined}
                      aria-pressed={mode === option.mode}
                      aria-disabled={blocked ? true : undefined}
                      onClick={() => { if (!blocked) onMode(option.mode) }}
                    />
                  }
                >{option.label}</TooltipTrigger>
                <TooltipContent>{blocked ?? option.help}</TooltipContent>
              </Tooltip>
            )
          })}
        </div>
        <ContextPicker value={context} onChange={onContext} open={pickerOpen} onOpenChange={setPickerOpen} />
        {note && (
          <span className="text-xs text-text-mute" data-testid="agent-values-note">{note}</span>
        )}
        {children}
      </div>
    </form>
  )
}
