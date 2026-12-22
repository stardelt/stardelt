import { Link } from 'react-router-dom'
import { cn } from 'cn'

export type BreadcrumbItem = { label: string; to?: string; mono?: boolean }

/**
 * Where the person is, on every detail page: parents link back to their level, the last part
 * is the page itself and carries `aria-current="page"`. Long names wrap at 360 px.
 */
export default function Breadcrumb({ items }: { items: BreadcrumbItem[] }) {
  if (items.length === 0) return null

  return (
    <nav aria-label="Breadcrumb" className="min-w-0">
      <ol className="flex flex-wrap items-center gap-x-2 gap-y-0.5 text-sm">
        {items.map((item, i) => {
          const last = i === items.length - 1
          return (
            <li key={`${i}-${item.label}`} className="flex min-w-0 items-center gap-x-2">
              {i > 0 && <span aria-hidden="true" className="text-text-mute">›</span>}
              {!last && item.to ? (
                <Link
                  to={item.to}
                  className={cn('min-w-0 break-all text-text-dim hover:text-text', item.mono && 'font-mono')}
                >
                  {item.label}
                </Link>
              ) : (
                <span
                  aria-current={last ? 'page' : undefined}
                  className={cn('min-w-0 break-all text-text', item.mono && 'font-mono')}
                >
                  {item.label}
                </span>
              )}
            </li>
          )
        })}
      </ol>
    </nav>
  )
}
