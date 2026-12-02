/**
 * One statement an Agent answer showed, with **Run** beside **Copy** (stardelt/stardelt#2469).
 *
 * A reading statement runs in place, as the person, through `POST /api/query` — the engine
 * decides what they may read and Nova adds nothing (D2). The result stays on the page: the
 * first 20 rows, **Show more** for a hundred at a time up to five hundred, `<n> rows · <ms> ms`
 * and **Open in SQL editor** (D3). Nothing here reaches the model, the conversation or History
 * (D4): a result run this way is the person's, not the agent's.
 *
 * A statement that changes data never gets **Run**: it is the proposal and approval of
 * stardelt/stardelt#2417, not a button under a finished answer.
 */
import { useRef, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { toast } from 'sonner'
import { api, errorMessage, type QueryResult } from '../api'
import { cellText } from '../agentThread'
import { isReadingStatement } from '../sqlKind'
import { tokenizeSql } from '../sqlHighlight'
import { TOKEN_CLASS } from '../sqlTokens'
import { Button } from '@/components/ui/button'

/** Rows the result shows before **Show more**. */
const FIRST_ROWS = 20
/** Rows each **Show more** adds. */
const MORE_ROWS = 100
/** Rows the page holds at most, however often **Show more** is pressed. */
const MAX_ROWS = 500

/** Whether an error is the person's own **Cancel**, which is not a failure to report. */
function isAbort(e: unknown): boolean {
  return typeof e === 'object' && e !== null && 'name' in e && e.name === 'AbortError'
}

/**
 * One highlighted statement, **Copy**, **Run** when it is a read, and the result it answered
 * under it. `statementTestId` marks the `<pre>` for the answer's own test (`ask-sql`).
 */
export function SqlRunBlock({ sql, statementTestId }: { sql: string; statementTestId?: string }) {
  const navigate = useNavigate()
  const [result, setResult] = useState<QueryResult | null>(null)
  const [elapsed, setElapsed] = useState<number | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [running, setRunning] = useState(false)
  const [shown, setShown] = useState(FIRST_ROWS)
  const abort = useRef<AbortController | null>(null)

  const reading = isReadingStatement(sql)
  const rows = result?.rows ?? []
  const total = result?.row_count ?? rows.length
  const limit = Math.min(rows.length, MAX_ROWS)

  async function copy() {
    try {
      await navigator.clipboard.writeText(sql)
      toast.success('Copied')
    } catch {
      // Clipboard access can be refused (insecure origin, permissions); nothing to report.
    }
  }

  async function run() {
    if (running) return
    const controller = new AbortController()
    abort.current = controller
    setRunning(true)
    setResult(null)
    setError(null)
    setElapsed(null)
    setShown(FIRST_ROWS)
    const t0 = performance.now()
    try {
      const r = await api.query(sql, controller.signal)
      setResult(r)
      setElapsed(performance.now() - t0)
    } catch (e) {
      if (isAbort(e)) return
      setError(errorMessage(e))
      setElapsed(performance.now() - t0)
    } finally {
      if (abort.current === controller) abort.current = null
      setRunning(false)
    }
  }

  function cancel() {
    abort.current?.abort()
    abort.current = null
    setRunning(false)
  }

  return (
    <div className="space-y-1" data-testid="sql-run-block" data-sql-kind={reading ? 'read' : 'other'}>
      <pre
        data-testid={statementTestId}
        className="whitespace-pre-wrap break-words rounded-[10px] border border-border bg-bg-soft/60 p-3 font-mono text-xs"
      >
        {tokenizeSql(sql).map((token, i) => (
          <span key={i} data-token={token.kind} className={TOKEN_CLASS[token.kind]}>{token.text}</span>
        ))}
      </pre>

      <div className="flex flex-wrap items-center gap-2">
        <Button type="button" variant="raised" className="py-0.5 px-2 text-xs" onClick={() => void copy()}>
          Copy
        </Button>
        {reading && (
          <Button
            type="button"
            variant="raised"
            className="py-0.5 px-2 text-xs"
            data-testid="sql-run"
            disabled={running}
            onClick={() => void run()}
          >{result === null && error === null ? 'Run' : 'Run again'}</Button>
        )}
        {running && (
          <>
            <span
              role="status"
              className="flex items-center gap-2 text-xs text-text-mute"
              data-testid="sql-running"
            >
              <span className="inline-block h-2 w-2 animate-pulse rounded-full bg-accent" aria-hidden="true" />
              running…
            </span>
            <Button
              type="button"
              variant="raised"
              className="py-0.5 px-2 text-xs"
              data-testid="sql-cancel"
              onClick={cancel}
            >Cancel</Button>
          </>
        )}
        <Button
          type="button"
          variant="raised"
          className="py-0.5 px-2 text-xs"
          onClick={() => navigate(`/query?sql=${encodeURIComponent(sql)}`)}
        >Open in SQL editor</Button>
      </div>

      {error !== null && (
        <p className="text-xs text-bad" data-testid="sql-run-error">{error}</p>
      )}

      {result !== null && (
        <div className="space-y-1" data-testid="sql-run-result">
          <div className="overflow-x-auto">
            <table className="border-collapse text-xs" data-testid="sql-run-table">
              {result.columns.length > 0 && (
                <thead>
                  <tr>
                    {result.columns.map((column, i) => (
                      <th key={i} className="border border-border px-2 py-1 text-left font-semibold">{column.name}</th>
                    ))}
                  </tr>
                </thead>
              )}
              <tbody>
                {rows.slice(0, Math.min(shown, limit)).map((row, rowIndex) => (
                  <tr key={rowIndex}>
                    {row.map((cell, cellIndex) => (
                      <td key={cellIndex} className="border border-border px-2 py-1 align-top">{cellText(cell)}</td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            {shown < limit && (
              <Button
                type="button"
                variant="raised"
                className="py-0.5 px-2 text-xs"
                data-testid="sql-run-more"
                onClick={() => setShown(value => Math.min(value + MORE_ROWS, MAX_ROWS))}
              >Show more</Button>
            )}
            <span className="text-xs text-text-mute" data-testid="sql-run-stats">
              {total} row{total === 1 ? '' : 's'}
              {elapsed !== null && ` · ${Math.round(elapsed)} ms`}
            </span>
          </div>
        </div>
      )}
    </div>
  )
}
