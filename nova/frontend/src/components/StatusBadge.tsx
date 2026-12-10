import type { ReactNode } from 'react'
import { Badge } from '@/components/ui/badge'

/**
 * One status pill for the whole UI (#3111 N3): five tones, the word always written, so colour
 * is never the only signal. The tones paint from the theme tokens (`--c-ok`, `--c-info`,
 * `--c-warn`, `--c-bad`), never the raw palette, so all four themes keep their contrast.
 */
export type StatusTone = 'ok' | 'running' | 'warn' | 'bad' | 'neutral'

const TONES: Record<StatusTone, string> = {
  ok: 'border-ok/40 bg-ok/10 text-ok',
  running: 'border-info/40 bg-info/10 text-info',
  warn: 'border-warn/40 bg-warn/10 text-warn',
  bad: 'border-bad/40 bg-bad/10 text-bad',
  neutral: 'border-border bg-bg-soft text-text-dim',
}

export function StatusBadge({ tone, label, icon, reason }: {
  tone: StatusTone
  /** The word; required, it is what a screen reader and a colour-blind person read. */
  label: string
  /** An optional glyph before the word, hidden from assistive technology. */
  icon?: ReactNode
  /** Why this status, as a native tooltip. */
  reason?: string
}) {
  return (
    <Badge variant="outline" className={TONES[tone]} title={reason}>
      {icon !== undefined && <span aria-hidden="true">{icon}</span>}
      {label}
    </Badge>
  )
}
