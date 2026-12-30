import type { ReactNode } from 'react'
import { cn } from 'cn'

export interface PageToolbarProps {
  /** Left-side filters, search inputs, and toggles. */
  children: ReactNode
  /** Right-side secondary controls (e.g. Columns menu, live status). */
  trailing?: ReactNode
  className?: string
}

/**
 * Shared filter/action toolbar row beneath a PageHeader (#4280).
 */
export default function PageToolbar({ children, trailing, className }: PageToolbarProps) {
  return (
    <div className={cn('flex flex-wrap items-center justify-between gap-2.5', className)}>
      <div className="flex flex-wrap items-center gap-2.5 min-w-0">{children}</div>
      {trailing && <div className="flex flex-wrap items-center gap-2 shrink-0">{trailing}</div>}
    </div>
  )
}
