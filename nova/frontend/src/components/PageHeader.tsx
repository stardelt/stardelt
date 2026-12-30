import type { ReactNode } from 'react'
import { cn } from 'cn'
import Breadcrumb, { type BreadcrumbItem } from './Breadcrumb'

export interface PageHeaderProps {
  title: ReactNode
  /** Optional raw title attribute for long/truncated mono headings. */
  titleAttr?: string
  /** Monospace title styling for object names (tables, streams, volumes). */
  mono?: boolean
  /** Optional subtitle below the h1; always styled `text-sm text-text-dim mt-1`. */
  description?: ReactNode
  /** Optional breadcrumb trail rendered above the title row. */
  breadcrumbs?: BreadcrumbItem[]
  /** Optional badges/links inline beside the h1. */
  badges?: ReactNode
  /** Right-aligned action cluster (`flex flex-wrap items-center gap-2 shrink-0`). */
  actions?: ReactNode
  /** Optional metadata or inline alerts rendered beneath the title row. */
  meta?: ReactNode
  className?: string
}

/**
 * Canonical page header for Nova routes (#4280): one consistent heading rhythm,
 * breadcrumb placement, subtitle ink (`text-text-dim`), and responsive action alignment.
 */
export default function PageHeader({
  title,
  titleAttr,
  mono,
  description,
  breadcrumbs,
  badges,
  actions,
  meta,
  className,
}: PageHeaderProps) {
  return (
    <header className={cn('min-w-0 space-y-2', className)}>
      {breadcrumbs && breadcrumbs.length > 0 && <Breadcrumb items={breadcrumbs} />}
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div className="min-w-0 flex-1">
          <div className="flex min-w-0 flex-wrap items-center gap-2">
            <h1
              title={titleAttr}
              className={cn(
                'text-2xl font-bold tracking-tight break-words',
                mono && 'font-mono break-all',
              )}
            >
              {title}
            </h1>
            {badges}
          </div>
          {description && (
            <p className="mt-1 text-sm text-text-dim">{description}</p>
          )}
        </div>
        {actions && (
          <div className="flex flex-wrap items-center gap-2 shrink-0">
            {actions}
          </div>
        )}
      </div>
      {meta}
    </header>
  )
}
