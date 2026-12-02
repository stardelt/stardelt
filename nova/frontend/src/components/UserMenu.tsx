import { useRef } from 'react'
import { Link } from 'react-router-dom'
import { isAdmin } from '../roles'
import type { Me } from '../api'
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuGroup,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu'

function initial(name?: string | null): string {
  const s = (name ?? '').trim()
  if (!s) return '?'
  return s.slice(0, 1).toUpperCase()
}

export default function UserMenu({ me }: { me?: Me }) {
  const content = useRef<HTMLDivElement>(null)
  const admin = isAdmin(me)
  const name = me?.user ?? (me ? 'unknown user' : 'loading…')
  const email = me?.email ?? null
  const authMode = me?.auth_mode
  const dev = authMode === 'static-dev'

  return (
    <DropdownMenu
      onOpenChange={(open) => {
        if (!open) return
        // A pointer press leaves focus on the popup; the first item takes it, as before the
        // primitive. A keyboard open already focused an item; leave that one where it is.
        requestAnimationFrame(() => {
          const el = content.current
          if (el && !el.querySelector('[role="menuitem"]:focus')) {
            el.querySelector<HTMLElement>('[role="menuitem"]')?.focus()
          }
        })
      }}
    >
      <DropdownMenuTrigger
        type="button"
        className="btn-ghost py-1.5 text-sm flex items-center gap-2"
        aria-label={`Account menu for ${name}`}
      >
        <div className="w-7 h-7 rounded-full bg-accent/20 border border-accent/30 grid place-items-center text-xs font-semibold text-accent">
          {initial(name)}
        </div>
        <span className="hidden sm:inline truncate max-w-[12rem]" title={name}>
          {name}
        </span>
      </DropdownMenuTrigger>
      <DropdownMenuContent
        ref={content}
        align="end"
        aria-label="Account menu"
        className="min-w-[16rem] max-w-[calc(100vw-1rem)]"
      >
        <DropdownMenuGroup>
          <DropdownMenuLabel className="px-3 py-2 border-b border-border mb-1 text-text">
            <div className="text-sm font-medium break-words">{name}</div>
            {email && <div className="text-[11px] text-text-mute break-words">{email}</div>}
            {admin && <div className="text-[11px] text-accent mt-1">Administrator</div>}
            {dev && (
              <div className="text-[11px] text-text-mute mt-1">Development mode (no sign-in)</div>
            )}
          </DropdownMenuLabel>
        </DropdownMenuGroup>
        <DropdownMenuItem render={<Link to="/profile" />}>Profile</DropdownMenuItem>
        <DropdownMenuItem render={<Link to="/preferences" />}>Preferences</DropdownMenuItem>
        {admin && (
          <DropdownMenuItem render={<Link to="/settings" />}>Platform settings</DropdownMenuItem>
        )}
        {authMode === 'oidc' && (
          <>
            <DropdownMenuSeparator />
            <form method="post" action="/api/auth/logout" className="w-full">
              <DropdownMenuItem
                nativeButton
                render={
                  <button
                    type="submit"
                    className="w-full"
                    title="Sign out of Nova and all connected apps"
                    aria-label="Sign out of Nova and all connected apps"
                  />
                }
              >
                Sign out
              </DropdownMenuItem>
            </form>
          </>
        )}
      </DropdownMenuContent>
    </DropdownMenu>
  )
}
