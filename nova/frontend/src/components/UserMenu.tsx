import { Link } from 'react-router-dom'
import { isAdmin } from '../roles'
import type { Me } from '../api'
import { api } from '../api'
import { useMenuFirstItemFocus } from '../hooks'
import { THEMES, applyTheme, isTheme, useTheme } from '../theme'
import { buttonVariants } from '@/components/ui/button'
import { cn } from 'cn'
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuGroup,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuLinkItem,
  DropdownMenuRadioGroup,
  DropdownMenuRadioItem,
  DropdownMenuSeparator,
  DropdownMenuSub,
  DropdownMenuSubContent,
  DropdownMenuSubTrigger,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu'

function initial(name?: string | null): string {
  const s = (name ?? '').trim()
  if (!s) return '?'
  return s.slice(0, 1).toUpperCase()
}

export default function UserMenu({ me }: { me?: Me }) {
  const menu = useMenuFirstItemFocus<HTMLDivElement>()
  const admin = isAdmin(me)
  const name = me?.user ?? (me ? 'unknown user' : 'loading…')
  const email = me?.email ?? null
  const authMode = me?.auth_mode
  const dev = authMode === 'static-dev'
  const theme = useTheme()

  // The one theme control besides Preferences (#3111): the four themes, the current one checked.
  // It writes the same two places as Preferences; a missing state store keeps it in this browser.
  function chooseTheme(value: unknown) {
    if (!isTheme(value)) return
    applyTheme(value)
    void api.putSetting('theme', value).catch(() => {})
  }

  return (
    <DropdownMenu onOpenChange={menu.onOpenChange}>
      <DropdownMenuTrigger
        type="button"
        className={cn(buttonVariants({ variant: 'raised', className: 'py-1.5 text-sm flex items-center gap-2' }))}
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
        ref={menu.ref}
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
        <DropdownMenuLinkItem closeOnClick render={<Link to="/profile" />}>Profile</DropdownMenuLinkItem>
        <DropdownMenuLinkItem closeOnClick render={<Link to="/preferences" />}>Preferences</DropdownMenuLinkItem>
        <DropdownMenuSub>
          <DropdownMenuSubTrigger>Theme</DropdownMenuSubTrigger>
          <DropdownMenuSubContent aria-label="Theme">
            <DropdownMenuRadioGroup value={theme} onValueChange={chooseTheme}>
              {THEMES.map((t) => (
                <DropdownMenuRadioItem key={t.id} value={t.id}>{t.label}</DropdownMenuRadioItem>
              ))}
            </DropdownMenuRadioGroup>
          </DropdownMenuSubContent>
        </DropdownMenuSub>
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
