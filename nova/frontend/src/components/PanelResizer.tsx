/**
 * The Agent panel's width handle (stardelt/stardelt#2468, D1–D2).
 *
 * The panel is a column on the right (stardelt-nova#1012, design nova#891 slice b); this is
 * the 6 px line on its left edge that a person drags to make it wider or narrower. Dragging
 * uses pointer events, so a capture keeps the handle even when the pointer runs over the
 * page behind it; ← and → move it 40 px, and a double click puts it back to 420 px,
 * or, at 420 px, makes it as wide as the window allows (it replaced the header's Wider
 * button, #3111). The file draws the handle and reports one number: AskPanel holds the width and remembers it.
 */
import { useEffect, useRef, useState } from 'react'

/** The narrowest the panel may be drawn. */
export const MIN_WIDTH = 360
/** What the panel is wide when nothing was chosen, and what a double click returns to. */
export const DEFAULT_WIDTH = 420
/** The widest the panel may be drawn on a wide window (60 % of it, when narrower). */
export const MAX_WIDTH = 960
/** One ← or → press. */
const STEP = 40

/** One width, held between `min` and `max` and rounded to whole CSS pixels. */
export function clampWidth(width: number, min: number, max: number): number {
  return Math.round(Math.min(Math.max(width, min), Math.max(min, max)))
}

export function PanelResizer({ width, onWidth, min, max }: {
  /** The panel's width now, in CSS pixels. */
  width: number
  /** Called with the width the person chose, already held inside `min` and `max`. */
  onWidth: (width: number) => void
  /** The narrowest and the widest the panel may be on this window. */
  min: number
  max: number
}) {
  const [dragging, setDragging] = useState(false)
  // Where the pointer went down, what the panel was wide then, and the body's own
  // `user-select` — restored when the drag ends, wherever the pointer is by then.
  const drag = useRef<{ x: number; start: number; userSelect: string } | null>(null)

  // An unmount in the middle of a drag must not leave the page unselectable.
  useEffect(() => () => {
    document.body.style.userSelect = ''
  }, [])

  function start(e: React.PointerEvent<HTMLDivElement>) {
    if (e.button !== 0) return
    e.currentTarget.setPointerCapture(e.pointerId)
    drag.current = { x: e.clientX, start: width, userSelect: document.body.style.userSelect }
    // The page must not select text while the pointer runs over it.
    document.body.style.userSelect = 'none'
    setDragging(true)
  }

  function move(e: React.PointerEvent<HTMLDivElement>) {
    const held = drag.current
    if (!held) return
    // The panel sits on the right of the page: dragging left (a negative dx) widens it.
    onWidth(clampWidth(held.start - (e.clientX - held.x), min, max))
  }

  function end(e: React.PointerEvent<HTMLDivElement>) {
    const held = drag.current
    if (!held) return
    drag.current = null
    document.body.style.userSelect = held.userSelect
    setDragging(false)
    if (e.currentTarget.hasPointerCapture(e.pointerId)) e.currentTarget.releasePointerCapture(e.pointerId)
  }

  function key(e: React.KeyboardEvent<HTMLDivElement>) {
    if (e.key === 'ArrowLeft') {
      e.preventDefault()
      onWidth(clampWidth(width + STEP, min, max))
    } else if (e.key === 'ArrowRight') {
      e.preventDefault()
      onWidth(clampWidth(width - STEP, min, max))
    }
  }

  return (
    <div
      role="separator"
      aria-orientation="vertical"
      aria-label="Resize the Agent panel"
      aria-valuenow={Math.round(width)}
      aria-valuemin={min}
      aria-valuemax={Math.round(max)}
      tabIndex={0}
      data-testid="ask-resizer"
      className="group absolute inset-y-0 left-0 z-10 hidden w-1.5 cursor-col-resize touch-none outline-none xl:block"
      onPointerDown={start}
      onPointerMove={move}
      onPointerUp={end}
      onPointerCancel={end}
      onKeyDown={key}
      onDoubleClick={() => {
        // At the usual width, as wide as this window allows; anywhere else, back to the usual width.
        const usual = clampWidth(DEFAULT_WIDTH, min, max)
        onWidth(width === usual ? clampWidth(max, min, max) : usual)
      }}
    >
      {/* The line itself: invisible until the pointer or the keyboard finds the handle. */}
      <span
        aria-hidden="true"
        className={
          'block h-full w-px transition-colors ' +
          (dragging ? 'bg-accent' : 'bg-border/0 group-hover:bg-border group-focus-visible:bg-accent')
        }
      />
    </div>
  )
}
