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
 */
import { useEffect, useRef, type ReactNode, type RefObject } from 'react'
import { Button } from '@/components/ui/button'
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip'

/** One line of the field, and the most it shows before it scrolls. */
const LINE = 24
const LINES = 8

/** The mode a question runs in, as the switch offers it and its tooltip promises. */
export const MODES = [
  { mode: 'ask', label: 'Ask', help: 'Reads only. It can explain and suggest, and it changes nothing.' },
  { mode: 'agent', label: 'Agent', help: 'May change things you may change. Each change waits for your approval.' },
] as const

/** The mode the switch is on, and how to choose another (D1 of #2872). */
export type AgentMode = (typeof MODES)[number]['mode']

export function AgentComposer({ value, onChange, onSend, busy, onStop, mode, onMode, children, inputRef }: {
  value: string
  onChange: (value: string) => void
  /** Send the question now. */
  onSend: () => void
  /** A question is running: the send button is **Stop**. */
  busy: boolean
  onStop: () => void
  /** The mode this question runs in: Ask by default, Agent when the person says so. */
  mode: AgentMode
  /** The person chose a mode, by click or **Alt+M**. */
  onMode: (mode: AgentMode) => void
  /** The model picker and **New question**, beside the field. */
  children?: ReactNode
  /** The field itself, for a caller that focuses it (the panel's ArrowUp recall). */
  inputRef?: RefObject<HTMLTextAreaElement | null>
}) {
  const own = useRef<HTMLTextAreaElement>(null)
  const field = inputRef ?? own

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
      <div className="flex items-end gap-2">
        <textarea
          ref={field}
          rows={1}
          className="input flex-1 resize-none py-1.5 leading-6"
          style={{ maxHeight: LINE * LINES }}
          placeholder={mode === 'ask' ? 'Ask about your data…' : 'Tell the agent what to do…'}
          aria-label="Ask the agent a question"
          value={value}
          onChange={e => onChange(e.target.value)}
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
            // Alt+M toggles the mode without leaving the question. `code` catches a layout
            // where Option+M writes another character (`µ` on a Mac).
            if (e.altKey && (e.code === 'KeyM' || e.key.toLowerCase() === 'm')) {
              e.preventDefault()
              onMode(mode === 'ask' ? 'agent' : 'ask')
            }
          }}
        />
        {busy ? (
          <Button variant="raised" type="button" className="px-2.5 py-2" aria-label="Stop" onClick={onStop}>Stop</Button>
        ) : (
          <Button type="submit" className="px-2.5 py-2" aria-label="Send the question">↵</Button>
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
          {MODES.map(option => (
            <Tooltip key={option.mode}>
              <TooltipTrigger
                render={
                  <Button
                    type="button"
                    variant={mode === option.mode ? 'default' : 'raised'}
                    className="px-2 py-0.5 text-xs"
                    aria-pressed={mode === option.mode}
                    onClick={() => onMode(option.mode)}
                  />
                }
              >{option.label}</TooltipTrigger>
              <TooltipContent>{option.help}</TooltipContent>
            </Tooltip>
          ))}
        </div>
        {children}
      </div>
    </form>
  )
}
