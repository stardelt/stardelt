import { useMe, useMenuFirstItemFocus, useNavBadges } from '../hooks'
import { useEffect, useState } from 'react'
import { Link, Outlet, useLocation } from 'react-router-dom'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { api } from '../api'
import { ASK_RUNS_KEY, subscribeRunStarted, useAskRuns } from '../agentRuns'
import { bindUser } from '../catalogCache'
import { buildLabel } from '../buildLabel'
import { Icon } from './Icon'
import { isAdmin } from '../roles'
import { NAV_SECTIONS, badgeText, sectionBadge, sectionOf, type NavSection } from '../nav'
import NavCount from './NavCount'
import AskPanel from './AskPanel'
import { askEndpointsOf } from './AgentModelPicker'
import CommandPalette from './CommandPalette'
import ErrorBoundary from './ErrorBoundary'
import SectionTabs from './SectionTabs'
import StageBadge from './StageBadge'
import StageCard from './StageCard'
import UserMenu from './UserMenu'
import { Badge } from '@/components/ui/badge'
import { Button, buttonVariants } from '@/components/ui/button'
import { cn } from 'cn'
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuLinkItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu'
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip'

const titles: Record<string, string> = {
  '/': 'Overview',
  '/catalog': 'Catalog',
  '/agent': 'Agent',
  '/query': 'SQL editor',
  '/data': 'Load & transfer',
  '/connections': 'Connections',
  '/queries': 'Query log',
  '/pipelines': 'Pipelines',
  '/runs': 'Runs',
  '/proposals': 'Proposals',
  '/deployments': 'Deployments',
  '/admin/catalogs': 'Catalogs',
  '/admin/agent-calls': 'Agent calls',
  '/admin/models': 'Models',
  '/lineage': 'Lineage',
  '/streams': 'Streams',
  '/compute': 'Compute',
  '/dashboards': 'Dashboards',
  '/notebooks': 'Notebooks',
  '/platform': 'Platform',
  '/settings': 'Platform settings',
  '/preferences': 'Preferences',
  '/profile': 'Profile',
}

/**
 * Every page the sidebar links to has a tab title, without a second list to keep in step.
 * `titles` stays for the pages that are not in the sidebar (preferences, profile).
 */
const navTitles: Record<string, string> = Object.fromEntries(
  NAV_SECTIONS.flatMap((section) => section.tabs.map((tab) => [tab.to, tab.label])),
)

/** The app detail route carries its own id, so the header can be specific. */
function titleFor(pathname: string): string {
  const app = pathname.match(/^\/apps\/([^/]+)$/)
  if (app) return `${app[1]} — app detail`
  const nameOf = (segment: string) => {
    try {
      return decodeURIComponent(segment)
    } catch {
      // A malformed escape is shown as it arrived; nothing here builds a URL from it.
      return segment
    }
  }
  // A run's executed notebook (#3108): the pipeline's name and the page's own.
  const runNotebook = pathname.match(/^\/pipelines\/[^/]+\/([^/]+)\/runs\/[^/]+\/notebook\/[^/]+$/)
  if (runNotebook) return `${nameOf(runNotebook[1])} · Notebook`
  // One published notebook (#3108): its file name.
  const notebook = pathname.match(/^\/notebooks\/[^/]+\/([^/]+)$/)
  if (notebook) return `${nameOf(notebook[1])} · Notebooks`
  // One run of a pipeline (#1111): the pipeline's name and the page's own.
  const run = pathname.match(/^\/pipelines\/[^/]+\/([^/]+)\/runs\/[^/]+$/)
  if (run) return `${nameOf(run[1])} · Run`
  // A pipeline's page is named after the pipeline, so the tab says which one.
  const pipeline = pathname.match(/^\/pipelines\/[^/]+\/([^/]+)$/)
  if (pipeline) return `${nameOf(pipeline[1])} · Pipelines`
  const volume = pathname.match(/^\/volumes\/([^/]+)$/)
  if (volume) return `${nameOf(volume[1])} · Volumes`
  const stream = pathname.match(/^\/streams\/[^/]+\/([^/]+)$/)
  if (stream) return `${nameOf(stream[1])} · Streams`
  const deployment = pathname.match(/^\/deployments\/([^/]+)$/)
  if (deployment) return `${nameOf(deployment[1])} · Deployments`
  const report = pathname.match(/^\/reports\/[^/]+\/([^/]+)$/)
  if (report) return `${nameOf(report[1])} · Report`
  if (pathname === '/agent/jobs') return 'Agent jobs'
  // Anything else that is not a known route is the catch-all, and says so.
  return titles[pathname] ?? navTitles[pathname] ?? 'Not found'
}

function navClass({ isActive }: { isActive: boolean }) {
  return [
    'flex items-center gap-2.5 px-3 py-1.5 rounded-[10px] text-sm transition-colors',
    isActive
      ? 'bg-accent/15 text-text border border-accent/30'
      : 'text-text-dim hover:text-text hover:bg-bg-soft border border-transparent',
  ].join(' ')
}


/**
 * The header's app switcher. `/platform` is an operator page (workloads, images), so a
 * data engineer has no other way to reach Superset, Airflow or JupyterHub without
 * knowing the hostname. The list is status-free on purpose: liveness is operator
 * information, and this control is for everyone.
 */
function AppSwitcher() {
  const links = useQuery({ queryKey: ['app-links'], queryFn: api.links, staleTime: 60_000 })
  const menu = useMenuFirstItemFocus<HTMLDivElement>()

  const apps = links.data ?? []
  // Nothing to offer (no base domain, or every app is down to zero entries): no button.
  // The fallback covers a stub or an old backend that answers with an object: the old
  // inline menu only ever mapped the list once it was open.
  if (!Array.isArray(apps) || apps.length === 0) return null

  return (
    <DropdownMenu onOpenChange={menu.onOpenChange}>
      <DropdownMenuTrigger type="button" className={cn(buttonVariants({ variant: 'raised', size: 'sm' }))}>
        <Icon name="grid" className="w-4 h-4" />
        Apps
      </DropdownMenuTrigger>
      <DropdownMenuContent ref={menu.ref} align="end" aria-label="Open another app" className="min-w-[14rem]">
        {apps.map((app) => (
          <DropdownMenuLinkItem
            key={app.id}
            className="justify-between gap-6"
            closeOnClick
            render={<a href={app.external_url} target="_blank" rel="noreferrer" />}
          >
            <span>{app.name}</span>
            <span className="text-[11px] text-text-mute">{app.category}</span>
          </DropdownMenuLinkItem>
        ))}
      </DropdownMenuContent>
    </DropdownMenu>
  )
}

export default function Shell() {
  const me = useMe()
  // The catalog tree's browser cache belongs to this person (stardelt-nova#644).
  useEffect(() => { if (me.data) bindUser(me.data.sub) }, [me.data])
  const location = useLocation()
  const title = titleFor(location.pathname)
  const admin = isAdmin(me.data)
  const section = sectionOf(location.pathname)
  const sectionTabs = section && section.tabs.length > 1 && (!section.admin || admin) ? section : undefined
  // The rows of the sidebar (#2880): one per section, the admin one only for an administrator.
  const visibleSections = NAV_SECTIONS.filter((s) => !s.admin || admin)
  const badges = useNavBadges()
  const sectionRow = (s: NavSection) => (
    <Link
      key={s.label}
      to={s.to}
      aria-current={section === s ? 'page' : undefined}
      className={navClass({ isActive: section === s })}
      title={collapsed ? s.label : undefined}
    >
      <Icon name={s.icon} className="w-4 h-4 shrink-0" />
      <span className={collapsed ? 'md:sr-only' : ''}>{s.label}</span>
      <NavCount text={badgeText(sectionBadge(s, badges))} className={collapsed ? 'md:hidden' : 'ml-auto'} />
    </Link>
  )
  const [navOpen, setNavOpen] = useState(false)
  const [paletteOpen, setPaletteOpen] = useState(false)
  useEffect(() => { setNavOpen(false) }, [location.pathname])

  // Ask is on when an endpoint may answer it: purpose `ask`, the probe found it
  // reachable, and it answers in a JSON shape — the rule the backend applies to itself
  // (`backend/src/ask.rs`, `ready_ask_endpoints`). Without one the button never shows, and
  // the panel's switcher offers every one that has it (#2342).
  const endpoints = useQuery({ queryKey: ['model-endpoints'], queryFn: api.modelEndpoints, staleTime: 60_000 })
  // What the footer names: the release number, or — on an install that follows main
  // (`channel` other than `release`) — "dev build" and the commit, because such a build is
  // not that release. Until the answer arrives, the version this bundle was built with.
  const running = useQuery({ queryKey: ['version'], queryFn: api.version, staleTime: Infinity })
  const build = buildLabel(running.data)
  // The endpoint list is an array or nothing; an answer that is neither leaves Ask off
  // rather than taking the shell down with it. The filter is the page's own (#2418).
  const askEndpoints = askEndpointsOf(endpoints.data)
  const askReady = askEndpoints.length > 0
  const queryClient = useQueryClient()
  // The person's running Agent runs, for the header indicator only (#3723 slice 3): polled
  // slowly here; the panel and the page poll every 5 s while they are open.
  const runs = useAskRuns(30_000, askReady)
  const agentWorking = runs.some(run => run.state === 'running')
  // Another tab's run start: refresh at once instead of waiting for the 30 s poll.
  useEffect(() => subscribeRunStarted(() => {
    void queryClient.invalidateQueries({ queryKey: ASK_RUNS_KEY })
  }), [queryClient])
  const [askOpen, setAskOpen] = useState(false)
  // A question handed to the panel by the ⌘K row; cleared once the panel has asked it.
  const [askQuestion, setAskQuestion] = useState<string | null>(null)
  useEffect(() => { if (!askReady) setAskOpen(false) }, [askReady])

  // ⌘J / Ctrl+J opens Ask — when an endpoint can answer it, and never from a field where
  // the person is typing a question.
  useEffect(() => {
    if (!askReady) return
    const onKey = (e: KeyboardEvent) => {
      if (!(e.metaKey || e.ctrlKey) || e.key.toLowerCase() !== 'j') return
      const target = e.target as HTMLElement | null
      if (target && (target.tagName === 'INPUT' || target.tagName === 'TEXTAREA')) return
      e.preventDefault()
      setAskOpen(v => !v)
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [askReady])

  // ⌘K / Ctrl+K opens the page palette. The SQL editor owns Ctrl/⌘+Enter, so nothing
  // else is bound here.
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
        e.preventDefault()
        setPaletteOpen(v => !v)
      }
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [])

  // The navigation collapses to a 64 px icon rail, remembered per person like the theme.
  // The browser copy is the first paint; the server value wins when the state store has one.
  const NAV_KEY = 'stardelt-nova:nav'
  const [collapsed, setCollapsed] = useState(() => {
    try { return localStorage.getItem(NAV_KEY) === 'collapsed' } catch { return false }
  })
  useEffect(() => {
    void api.settings().then(s => {
      if (s.nav === 'collapsed' || s.nav === 'expanded') setCollapsed(s.nav === 'collapsed')
    }).catch(() => {})
  }, [])
  // The public demo's note (#3111 S1): one line above the page until this browser dismisses it.
  const DEMO_NOTE_KEY = 'stardelt-nova:demo-note'
  const [demoNoteHidden, setDemoNoteHidden] = useState(() => {
    try { return localStorage.getItem(DEMO_NOTE_KEY) === 'dismissed' } catch { return false }
  })
  function dismissDemoNote() {
    setDemoNoteHidden(true)
    try { localStorage.setItem(DEMO_NOTE_KEY, 'dismissed') } catch { /* no store: hidden until reload */ }
  }
  function toggleNav() {
    const next = !collapsed
    setCollapsed(next)
    try { localStorage.setItem(NAV_KEY, next ? 'collapsed' : 'expanded') } catch { /* no store */ }
    void api.putSetting('nav', next ? 'collapsed' : 'expanded').catch(() => {})
  }

  useEffect(() => {
    const base = title === 'Nova' ? 'stardelt Nova' : `${title} · stardelt Nova`
    const stripped = base.replace(/^\[[^\]]+\] /, '')
    document.title = me.data?.stage_name ? `[${me.data.stage_name}] ${stripped}` : stripped
  }, [title, me.data?.stage_name])

  return (
    <div className={[
      'h-full grid grid-cols-1',
      collapsed ? 'md:grid-cols-[64px_minmax(0,1fr)]' : 'md:grid-cols-[250px_minmax(0,1fr)]',
    ].join(' ')}>
      {me.data?.stage_kind === 'prod' && me.data?.stage_name && (
        <div aria-hidden="true" className="fixed inset-x-0 top-0 h-[3px] bg-warn z-50 pointer-events-none" />
      )}
      <a
        href="#main"
        className={buttonVariants({ className: 'sr-only focus:not-sr-only focus:fixed focus:left-3 focus:top-3 focus:z-50' })}
        onClick={e => {
          e.preventDefault()
          document.getElementById('main')?.focus()
        }}
      >
        Skip to content
      </a>
      {navOpen && (
        <button
          type="button"
          aria-label="Close menu"
          className="fixed inset-0 z-30 bg-black/50 md:hidden"
          onClick={() => setNavOpen(false)}
        />
      )}
      <CommandPalette open={paletteOpen} onClose={() => setPaletteOpen(false)} admin={admin}
        askReady={askReady}
        onAsk={(q) => { setAskQuestion(q); setAskOpen(true) }} />
      <aside
        id="primary-nav"
        className={[
          'border-r border-border bg-bg-elev flex flex-col min-h-0',
          'fixed inset-y-0 left-0 z-40 w-[250px] transition-transform',
          'md:static md:z-auto md:translate-x-0 md:bg-bg-elev/50 md:backdrop-blur',
          navOpen ? 'translate-x-0' : '-translate-x-full',
          collapsed ? 'md:w-16' : 'md:w-[250px]',
        ].join(' ')}
      >
        <div className={[
          'p-5 flex items-center gap-2.5',
          // 64 px cannot hold the 28 px brand and a 28 px toggle side by side, so the
          // header stacks them in the rail; the expanded header keeps its row.
          collapsed && 'md:flex-col md:justify-center md:gap-1 md:px-2 md:py-3',
        ].filter(Boolean).join(' ')}>
          {/* The brand asset, not a stand-in: `logo-wordmark.svg` is the same file the
              favicon and the docs use, so the product and its documentation cannot drift. */}
          {collapsed
            ? <img src="/logo.svg" alt="stardelt" className="h-7 w-7" />
            : <><img src="/logo-wordmark.svg" alt="stardelt" className="h-7 w-auto" />
                <div className="text-[11px] text-text-mute leading-tight">Nova</div></>}
          <Tooltip>
            <TooltipTrigger
              render={
                <button
                  type="button"
                  onClick={toggleNav}
                  aria-label={collapsed ? 'Expand navigation' : 'Collapse navigation'}
                  aria-expanded={!collapsed}
                  aria-controls="primary-nav"
                  className={cn(buttonVariants({ variant: 'raised', className: ['p-1.5 hidden md:inline-flex', collapsed ? '' : 'ml-auto'].join(' ') }))}
                />
              }
            >
              <Icon name={collapsed ? 'panel-left-open' : 'panel-left-close'} className="w-4 h-4" />
            </TooltipTrigger>
            <TooltipContent>
              {collapsed ? `Expand navigation · stardelt ${build.text}` : 'Collapse navigation'}
            </TooltipContent>
          </Tooltip>
        </div>

        <div className="px-3 pb-3">
          <StageCard me={me.data} collapsed={collapsed} />
        </div>

        <nav aria-label="Sections" className="px-3 pb-4 flex-1 min-h-0 overflow-y-auto flex flex-col">
          <div className="space-y-1">
            {visibleSections.filter((s) => s.placement === 'top').map(sectionRow)}
          </div>
          <div className="mt-auto pt-2 border-t border-border space-y-1">
            {visibleSections.filter((s) => s.placement === 'bottom').map(sectionRow)}
          </div>
        </nav>



        {/* The project names itself: the version that is running, and where to read more
            or report a problem. A person should not have to leave Nova to find them. */}
        <footer className={['px-3 pb-3 pt-2 border-t border-border', collapsed && 'md:hidden'].filter(Boolean).join(' ')}>
          <div className="px-2 text-[11px] text-text-mute" data-testid="build-label" title={build.title}>
            stardelt{' '}
            {build.dev ? (
              <>
                <span className="font-medium text-warn">dev build</span>
                {build.commitUrl && (
                  <>
                    {' · '}
                    <a
                      href={build.commitUrl}
                      target="_blank"
                      rel="noopener noreferrer"
                      className="font-mono underline underline-offset-2 hover:text-text focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent"
                    >
                      {build.commit}
                    </a>
                  </>
                )}
              </>
            ) : (
              `v${build.version}`
            )}
          </div>
          <div className="px-2 mt-1 flex flex-wrap gap-x-3 gap-y-1">
            <a
              href="https://stardelt.io"
              target="_blank"
              rel="noopener noreferrer"
              className="text-[11px] text-text-dim hover:text-text underline underline-offset-2 rounded focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent"
            >
              Documentation
            </a>
            <a
              href="https://github.com/stardelt"
              target="_blank"
              rel="noopener noreferrer"
              className="text-[11px] text-text-dim hover:text-text underline underline-offset-2 rounded focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent"
            >
              Source
            </a>
            {me.data?.shared_account && (
              <>
                <a
                  href="https://github.com/stardelt/stardelt"
                  target="_blank"
                  rel="noopener noreferrer"
                  className="text-[11px] text-text-dim hover:text-text underline underline-offset-2 rounded-sm focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent"
                >
                  <span aria-hidden="true">★ </span>Star it on GitHub
                </a>
                <a
                  href="https://stardelt.io/docs/getting-started/quickstart"
                  target="_blank"
                  rel="noopener noreferrer"
                  className="text-[11px] text-text-dim hover:text-text underline underline-offset-2 rounded-sm focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent"
                >
                  Install it yourself
                </a>
              </>
            )}
          </div>
        </footer>
      </aside>

      <div className="flex flex-col min-w-0 min-h-0">
        <header className="h-14 shrink-0 border-b border-border bg-bg/30 backdrop-blur flex items-center gap-2 sm:gap-4 px-3 sm:px-6">
          <Button
            type="button"
            variant="raised"
            size="icon-sm"
            className="md:hidden"
            aria-label="Open menu"
            aria-controls="primary-nav"
            aria-expanded={navOpen}
            onClick={() => setNavOpen(true)}
          >☰</Button>
          <div className="text-sm font-medium truncate min-w-0 mr-auto">{title}</div>
          {/* One search, the palette (#3111 S3.7): the button opens it; ⌘K / Ctrl+K does too. */}
          <Button
            type="button"
            variant="raised"
            size="sm"
            className="text-text-dim"
            aria-label="Search pages, catalogs, tables and queries"
            aria-keyshortcuts="Control+K Meta+K"
            onClick={() => setPaletteOpen(true)}
          >
            <Icon name="search" className="w-4 h-4" />
            <span className="hidden lg:inline">Search…</span>
            <kbd className="hidden lg:inline rounded-sm border border-border px-1 font-sans text-[11px] text-text-mute">⌘K</kbd>
          </Button>
          <span className="md:hidden"><StageBadge me={me.data} /></span>
          {askReady && (
            <Button
              type="button"
              variant="raised"
              size="sm"
              aria-label="Agent: ask about your data"
              aria-expanded={askOpen}
              aria-controls="ask-panel"
              onClick={() => setAskOpen(v => !v)}
            >
              <Icon name="spark" className="w-4 h-4" />
              <span className="hidden sm:inline">Agent</span>
              <kbd className="hidden lg:inline rounded-sm border border-border px-1 font-sans text-[11px] text-text-mute">⌘J</kbd>
            </Button>
          )}
          {askReady && agentWorking && (
            <Badge
              variant="outline"
              render={<Link to="/agent" />}
              data-testid="agent-working-indicator"
              aria-label="Agent working"
              className="h-8 gap-1.5 border-border bg-bg-soft px-2.5 py-1 text-xs text-text-mute hover:text-text focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent"
            >
              <span className="inline-block h-2 w-2 animate-pulse rounded-full bg-accent" aria-hidden="true" />
              <span className="hidden sm:inline">Agent working</span>
            </Badge>
          )}
          <AppSwitcher />
          <UserMenu me={me.data} />
        </header>

        {me.data?.shared_account && !demoNoteHidden && (
          <div role="note" className="shrink-0 flex items-center gap-3 border-b border-warn/30 bg-warn/10 px-3 sm:px-6 py-1.5 text-sm text-warn">
            <span className="min-w-0 flex-1">
              Public demo: everyone signs in as this account and can see what you type and save. Everything is deleted every night at 03:00 UTC. Please do not enter personal data.
            </span>
            <Button type="button" variant="ghost" size="xs" onClick={dismissDemoNote}>Dismiss</Button>
          </div>
        )}
        <div className="flex flex-1 min-h-0">
          <main id="main" tabIndex={-1} className="flex-1 min-h-0 min-w-0 overflow-auto p-3 sm:p-6 outline-none">
            {/* User management is the IdP's job, not a Nova screen: Keycloak owns
                the realm and its console does it properly. The backend computes the
                URL from the configured issuer; absent (dev mode, non-Keycloak issuer)
                means no link, and non-admins never see this group. */}
            {sectionTabs && (
              <SectionTabs
                section={sectionTabs}
                badges={badges}
                trailing={sectionTabs.admin && me.data?.admin_console_url ? (
                  <a
                    href={me.data.admin_console_url}
                    target="_blank"
                    rel="noreferrer"
                    title="Manage users in the platform identity provider"
                    className="px-3 py-1.5 rounded-md text-sm border border-transparent text-text-dim hover:text-text hover:bg-bg-soft"
                  >
                    Users<span aria-hidden="true"> ↗</span>
                  </a>
                ) : undefined}
              />
            )}
            <ErrorBoundary key={location.pathname}>
              <Outlet />
            </ErrorBoundary>
          </main>
          {askOpen && askReady && (
            <AskPanel
              endpoints={askEndpoints}
              onClose={() => setAskOpen(false)}
              initialQuestion={askQuestion ?? undefined}
              onInitialQuestion={() => setAskQuestion(null)}
            />
          )}
        </div>
      </div>
    </div>
  )
}
