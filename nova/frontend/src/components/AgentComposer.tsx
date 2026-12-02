/**
 * The Agent's composer, shared by the panel and the full-screen page (stardelt/stardelt#2467,
 * D5): a `textarea` that grows from one line to eight, **Enter** to send and **Shift+Enter**
 * for a new line.
 *
 * While a question runs the send button becomes **Stop**, which ends the stream (D4); the
 * model picker and **New question** sit beside the field as `children`.
 */
import { useEffect, useRef, type ReactNode, type RefObject } from 'react'
import { Button } from '@/components/ui/button'

/** One line of the field, and the most it shows before it scrolls. */
const LINE = 24
const LINES = 8

export function AgentComposer({ value, onChange, onSend, busy, onStop, children, inputRef }: {
  value: string
  onChange: (value: string) => void
  /** Send the question now. */
  onSend: () => void
  /** A question is running: the send button is **Stop**. */
  busy: boolean
  onStop: () => void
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
          placeholder="Ask the agent about your data…"
          aria-label="Ask the agent a question"
          value={value}
          onChange={e => onChange(e.target.value)}
          onKeyDown={e => {
            // Enter sends; Shift+Enter is the newline a longer question needs.
            if (e.key === 'Enter' && !e.shiftKey) {
              e.preventDefault()
              onSend()
            }
          }}
        />
        {busy ? (
          <Button variant="raised" type="button" className="px-2.5 py-2" aria-label="Stop" onClick={onStop}>Stop</Button>
        ) : (
          <Button type="submit" className="px-2.5 py-2" aria-label="Send the question">↵</Button>
        )}
      </div>
      {children != null && (
        <div className="flex flex-wrap items-center gap-2 px-1">{children}</div>
      )}
    </form>
  )
}
