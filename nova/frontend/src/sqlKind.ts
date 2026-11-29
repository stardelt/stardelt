/**
 * Which statements an Agent answer may run in place (stardelt/stardelt#2469, D1).
 *
 * The same list the Ask path reads as a read (`nova/backend/src/ask.rs`): `SELECT`, `WITH`,
 * `VALUES`, `SHOW`, `DESCRIBE`, `TABLE` and `EXPLAIN` without `ANALYZE`. A statement that
 * changes data never gets **Run** here — it goes through the proposal and approval of
 * stardelt/stardelt#2417 — and neither does one `;` that carries a second statement behind it.
 *
 * Pure: no React, no DOM.
 */

/** The keywords that begin a statement Nova runs for reading only. */
const READING: ReadonlySet<string> = new Set([
  'SELECT', 'WITH', 'VALUES', 'SHOW', 'DESCRIBE', 'TABLE', 'EXPLAIN',
])

/**
 * Split `sql` at its first `;` outside a string, dropping comments as it goes: `body` is the
 * first statement, `rest` whatever text follows it (comments alone are not text).
 */
function splitFirst(sql: string): { body: string; rest: string } {
  let body = ''
  let rest = ''
  let afterSemicolon = false
  const keep = (text: string) => {
    if (afterSemicolon) rest += text
    else body += text
  }

  let i = 0
  while (i < sql.length) {
    const ch = sql[i]
    const next = sql[i + 1]

    // `--` line comment: dropped, the newline stays.
    if (ch === '-' && next === '-') {
      let j = i + 2
      while (j < sql.length && sql[j] !== '\n') j++
      i = j
      continue
    }

    // `/* … */` block comment; an unclosed one runs to the end of the input.
    if (ch === '/' && next === '*') {
      const close = sql.indexOf('*/', i + 2)
      i = close === -1 ? sql.length : close + 2
      continue
    }

    // A quoted string or identifier, with its doubled quote, copied as it is.
    if (ch === "'" || ch === '"') {
      let j = i + 1
      while (j < sql.length) {
        if (sql[j] === ch) {
          if (sql[j + 1] === ch) {
            j += 2
            continue
          }
          j++
          break
        }
        j++
      }
      keep(sql.slice(i, j))
      i = j
      continue
    }

    if (ch === ';') {
      afterSemicolon = true
      i++
      continue
    }

    keep(ch)
    i++
  }

  return { body, rest }
}

/**
 * Whether `sql` is one statement Nova may run for the person to read: its first keyword,
 * after comments, is a read, there is nothing after its `;`, and an `EXPLAIN` is not
 * `EXPLAIN ANALYZE` (which runs the statement it explains).
 */
export function isReadingStatement(sql: string): boolean {
  const { body, rest } = splitFirst(sql)
  if (rest.trim() !== '') return false
  const statement = body.trim()
  if (statement === '') return false
  const keyword = /^[A-Za-z_]+/.exec(statement)?.[0]?.toUpperCase() ?? ''
  if (!READING.has(keyword)) return false
  if (keyword === 'EXPLAIN') {
    // `EXPLAIN ANALYZE` and `EXPLAIN (ANALYZE …)` run the statement: not a read.
    return !/^explain(\s*\([^)]*\))?\s*analyze\b/i.test(statement)
  }
  return true
}
