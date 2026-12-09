import type { ReactNode } from 'react'
import { NavLink } from 'react-router-dom'
import { cn } from 'cn'
import { tabsListVariants } from '@/components/ui/tabs'
import type { NavSection } from '../nav'

/**
 * The tabs of a navigation section (#2880): one route link per page of the section, the
 * current one marked `aria-current="page"` by React Router. Links, not a Base UI `tablist`:
 * a tab here changes the URL and has no panel. `trailing` is room for one extra link after
 * the tabs (the IdP's user console in the Admin section, slice 3).
 */
export default function SectionTabs({ section, trailing }: { section: NavSection; trailing?: ReactNode }) {
  return (
    <nav aria-label={`${section.label} pages`} className="mb-4">
      <div
        data-variant="line"
        className={cn(tabsListVariants({ variant: 'line' }), 'h-auto w-full flex-wrap justify-start gap-1 border-b border-border pb-2')}
      >
        {section.tabs.map((tab) => (
          <NavLink
            key={tab.to}
            to={tab.to}
            end={tab.end}
            className={({ isActive }) =>
              cn(
                'px-3 py-1.5 rounded-[8px] text-sm border transition-colors',
                isActive
                  ? 'bg-accent/15 border-accent/30 text-text'
                  : 'border-transparent text-text-dim hover:text-text hover:bg-bg-soft',
              )
            }
          >
            {tab.label}
          </NavLink>
        ))}
        {trailing}
      </div>
    </nav>
  )
}