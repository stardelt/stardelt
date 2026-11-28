/**
 * `text/event-stream`, read as it arrives (stardelt/stardelt#2418).
 *
 * `EventSource` cannot `POST`, so the Agent's streaming route is read with `fetch` and a
 * reader. This module turns the bytes read so far into whole events and hands back the
 * unfinished tail, so a chunk that ends in the middle of an event is not lost.
 *
 * The format is the one the `text/event-stream` media type defines: events are separated by
 * a blank line; `event:` names one (absent means `message`); `data:` lines are joined with a
 * newline; a line starting with `:` is a comment, which is how the keep-alive arrives; and an
 * event that carries no data is not an event at all.
 */

/** One event of the stream: the name the server gave it, and its data. */
export type SseEvent = {
  /** `event:` from the block, or `message` when the server named none. */
  event: string
  /** Every `data:` line of the block, joined with a newline. */
  data: string
}

/** What the text read so far holds: the whole events, and the block that has not ended. */
export type SseChunk = {
  events: SseEvent[]
  /** The text after the last blank line: the start of the next event. */
  rest: string
}

/** The events in `text`, and the unfinished tail to prepend to the next read. */
export function sseEvents(text: string): SseChunk {
  // Both line endings are legal; a server may send either. Normalise once, here.
  const blocks = text.replace(/\r\n/g, '\n').split('\n\n')
  const rest = blocks.pop() ?? ''
  const events: SseEvent[] = []
  for (const block of blocks) {
    let event = 'message'
    const data: string[] = []
    for (const line of block.split('\n')) {
      if (line === '' || line.startsWith(':')) continue
      const colon = line.indexOf(':')
      const field = colon === -1 ? line : line.slice(0, colon)
      // One optional space after the colon belongs to the format, not to the value.
      const value = colon === -1 ? '' : line.slice(colon + 1).replace(/^ /, '')
      if (field === 'event') event = value
      else if (field === 'data') data.push(value)
    }
    if (data.length > 0) events.push({ event, data: data.join('\n') })
  }
  return { events, rest }
}
