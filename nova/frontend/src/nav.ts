import type { IconName } from './components/Icon'

/** One page link: a sidebar row while its section is a legacy group, a section tab afterwards (#2880). */
export type NavTab = { to: string; label: string; icon: IconName; end?: boolean; badge?: NavBadge }

/** A number a tab and its section's row can carry (#3093); `useNavBadges` in `hooks.ts` reads them. */
export type NavBadge = 'proposals'

/** One count per badge, with `capped` when the count is a lower bound (shown as `20+`). */
export type NavBadges = Partial<Record<NavBadge, { count: number; capped: boolean }>>

/** The text of a badge: nothing for zero or an unknown count. */
export function badgeText(value: { count: number; capped: boolean } | undefined): string | null {
  if (!value || value.count <= 0) return null
  return value.capped ? `${value.count}+` : String(value.count)
}

/** A section's badge: the sum of its tabs' badges. */
export function sectionBadge(section: NavSection, badges: NavBadges): { count: number; capped: boolean } | undefined {
  let count = 0
  let capped = false
  for (const tab of section.tabs) {
    const value = tab.badge ? badges[tab.badge] : undefined
    if (value) {
      count += value.count
      capped ||= value.capped
    }
  }
  return count > 0 ? { count, capped } : undefined
}

/**
 * A section of the navigation (#2880): one sidebar row that opens `to`, and the tabs its pages share.
 * `admin: true` hides the whole section from non-admins (see `roles.ts`).
 * `placement` is where the row sits in the sidebar: `top`, or `bottom` above the footer.
 */
export type NavSection = {
  label: string
  icon: IconName
  to: string
  tabs: NavTab[]
  admin?: boolean
  placement: 'top' | 'bottom'
}

/**
 * The one list of pages: the sidebar renders it, and the command palette searches it,
 * so a page that is reachable in navigation is reachable from ⌘K and the two cannot drift.
 */
export const NAV_SECTIONS: NavSection[] = [
  {
    label: 'Home',
    icon: 'grid',
    to: '/',
    placement: 'top',
    tabs: [{ to: '/', label: 'Overview', icon: 'grid', end: true }],
  },
  {
    label: 'Data',
    icon: 'database',
    to: '/catalog',
    placement: 'top',
    tabs: [
      { to: '/catalog', label: 'Catalog', icon: 'database' },
      { to: '/volumes', label: 'Volumes', icon: 'volume' },
      { to: '/shares', label: 'Shares', icon: 'users' },
      { to: '/lineage', label: 'Lineage', icon: 'lineage' },
      { to: '/products', label: 'Data products', icon: 'grid' },
      { to: '/data', label: 'Load & transfer', icon: 'upload' },
    ],
  },
  {
    label: 'SQL',
    icon: 'terminal',
    to: '/query',
    placement: 'top',
    tabs: [
      { to: '/query', label: 'SQL editor', icon: 'terminal' },
      { to: '/queries', label: 'Query log', icon: 'table' },
      { to: '/accelerations', label: 'Accelerations', icon: 'clock' },
    ],
  },
  {
    // The order a data engineer works in (#618): build, schedule, watch, review.
    label: 'Workflows',
    icon: 'play',
    to: '/pipelines',
    placement: 'top',
    tabs: [
      { to: '/pipelines', label: 'Pipelines', icon: 'play' },
      { to: '/notebooks', label: 'Notebooks', icon: 'notebook' },
      { to: '/runs', label: 'Runs', icon: 'list' },
      { to: '/streams', label: 'Streams', icon: 'pulse' },
      { to: '/proposals', label: 'Proposals', icon: 'circle-check', badge: 'proposals' },
    ],
  },
  {
    label: 'Dashboards',
    icon: 'chart',
    to: '/dashboards',
    placement: 'top',
    tabs: [{ to: '/dashboards', label: 'Dashboards', icon: 'chart' }],
  },
  {
    // The full-screen Agent; the header button opens the same conversation as a panel (⌘J).
    label: 'Agent',
    icon: 'spark',
    to: '/agent',
    placement: 'top',
    tabs: [
      { to: '/agent', label: 'Chat', icon: 'spark', end: true },
      { to: '/agent/jobs', label: 'Jobs', icon: 'list' },
    ],
  },
  {
    // Where the work runs and what it reaches: set up once, then rarely visited.
    label: 'Workspace',
    icon: 'key',
    to: '/compute',
    placement: 'bottom',
    tabs: [
      { to: '/compute', label: 'Compute', icon: 'spark' },
      { to: '/connections', label: 'Connections', icon: 'key' },
      { to: '/destinations', label: 'Destinations', icon: 'mail' },
    ],
  },
  {
    // Operating the platform is not a data-engineering task: an analyst has no use for
    // the service inventory, the workload list or the settings page, and the noise
    // makes the parts they do use harder to find.
    label: 'Admin',
    icon: 'sliders',
    to: '/platform',
    admin: true,
    placement: 'bottom',
    tabs: [
      { to: '/platform', label: 'Platform', icon: 'grid' },
      { to: '/admin/catalogs', label: 'Catalogs', icon: 'database' },
      { to: '/admin/models', label: 'Models', icon: 'chip' },
      { to: '/evals', label: 'Evals', icon: 'list' },
      { to: '/admin/agent-calls', label: 'Agent calls', icon: 'eye' },
      { to: '/admin/agent-tools', label: 'Agent tools', icon: 'spark' },
      // What `stardelt bundle deploy` published, by bundle and stage: an administrator's
      // overview, not the list of a data engineer (stardelt-nova#516, nova#618).
      { to: '/deployments', label: 'Deployments', icon: 'arrow' },
      { to: '/settings', label: 'Settings', icon: 'sliders' },
    ],
  },
]

/**
 * The section a path belongs to: the first one with a tab that is the path itself or, for a tab
 * without `end`, a parent of it (`/deployments/42` belongs to the tab `/deployments`).
 */
export function sectionOf(pathname: string): NavSection | undefined {
  return NAV_SECTIONS.find((section) =>
    section.tabs.some((tab) =>
      tab.end ? pathname === tab.to : pathname === tab.to || pathname.startsWith(`${tab.to}/`),
    ),
  )
}