import { Link } from 'react-router-dom'
import type { Me } from '../api'
import { useMenuFirstItemFocus } from '../hooks'
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuLinkItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu'

/**
 * The top-left card answers "where am I working?": the stage this Nova is (one
 * `PlatformInstance`) and a way to the sibling stages. What a person's SQL runs on is on
 * Compute → SQL. The default *catalog* that used to sit here (`me.warehouse`) stays on the SQL editor's
 * picker and on Platform settings — it is not compute and it cannot be chosen.
 */

/** The host of a peer's URL, for the muted second column; the raw value when it is not a URL. */
function hostOf(url: string): string {
  try {
    return new URL(url).host
  } catch {
    return url
  }
}

export default function StageCard({ me, collapsed }: { me?: Me | null; collapsed: boolean }) {
  const menu = useMenuFirstItemFocus<HTMLDivElement>()
  const name = me?.stage_name ?? window.location.host
  const kind = me?.stage_kind ?? null
  const peers = me?.peers ?? []
  const switchable = peers.length > 0

  const dotColour =
    kind === 'prod' ? 'bg-warn' : kind === 'test' ? 'bg-accent' : 'bg-text-mute'

  // A peer opens another deployment: same page, other host.
  const here = window.location.pathname + window.location.search

  const body = (
    <>
      {collapsed ? (
        // The rail shows the dot alone.
        <span className="relative inline-flex shrink-0 h-4 w-4 items-center justify-center">
          <span className={`h-2 w-2 rounded-full ${dotColour}`} />
        </span>
      ) : (
        <span className={`h-2 w-2 rounded-full shrink-0 ${dotColour}`} />
      )}
      <div className={collapsed ? 'min-w-0 md:hidden' : 'min-w-0'}>
        <div className="text-[11px] uppercase tracking-widest text-text-mute">
          {me?.stage_name ? 'Stage' : 'Platform'}
        </div>
        <div className="text-sm font-medium truncate" title={name}>{name}</div>
      </div>
    </>
  )

  const cardClass = [
    'w-full rounded-xl border border-border bg-card/80 text-left flex items-center gap-2 transition-colors',
    switchable ? 'hover:bg-bg-soft' : '',
    collapsed ? 'md:justify-center md:px-2 md:py-2 px-3 py-2' : 'px-3 py-2',
  ].filter(Boolean).join(' ')

  if (!switchable) {
    return <div className={cardClass} data-testid="stage-card" title={collapsed ? name : undefined}>{body}</div>
  }

  return (
    <DropdownMenu onOpenChange={menu.onOpenChange}>
      <DropdownMenuTrigger
        type="button"
        className={cardClass}
        data-testid="stage-card"
        title={collapsed ? name : 'Switch stage'}
      >
        {body}
      </DropdownMenuTrigger>
      <DropdownMenuContent ref={menu.ref} align="start" aria-label="Switch stage" className="min-w-[15rem]">
        {peers.map((peer) => (
          <DropdownMenuLinkItem
            key={peer.url}
            className="justify-between gap-3"
            closeOnClick
            render={<a href={peer.url.replace(/\/$/, '') + here} />}
          >
            <span className="truncate">{peer.name}</span>
            <span className="text-[11px] text-text-mute truncate">{hostOf(peer.url)}</span>
          </DropdownMenuLinkItem>
        ))}
        <DropdownMenuSeparator />
        <DropdownMenuLinkItem closeOnClick render={<Link to="/deployments" />}>Compare stages</DropdownMenuLinkItem>
      </DropdownMenuContent>
    </DropdownMenu>
  )
}
