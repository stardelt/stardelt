import type { IconName } from './components/Icon'

/** One page link: a sidebar row while its section is a legacy group, a section tab afterwards (#2880). */
export type NavTab = { to: string; label: string; icon: IconName; end?: boolean }

/**
 * A section of the navigation (#2880): one sidebar row that opens `to`, and the tabs its pages share.
 * `admin: true` hides the whole section from non-admins (see `roles.ts`).
 * `placement` is where the row sits in the sidebar: `top`, or `bottom` above the footer.
 * `legacyGroup: true` keeps the pre-#2880 rendering: a heading and one sidebar row per tab, and no
 * tab strip on its pages. Each #2880 slice removes it from the section it builds; the last one
 * removes the field.
 */
export type NavSection = {
  label: string
  icon: IconName
  to: string
  tabs: NavTab[]
  admin?: boolean
  placement: 'top' | 'bottom'
  legacyGroup?: true
}

/**
 * The one list of pages: the sidebar renders it, and the command palette searches it,
 * so a page that is reachable in navigation is reachable from ⌘K and the two cannot drift.
 */
export const NAV_SECTIONS: NavSection[] = [
  {
    label: 'Explore',
    icon: 'grid',
    to: '/',
    placement: 'top',
    legacyGroup: true,
    tabs: [
      { to: '/', label: 'Overview', icon: 'grid', end: true },
      { to: '/catalog', label: 'Catalog', icon: 'database' },
      { to: '/volumes', label: 'Volumes', icon: 'volume' },
      { to: '/query', label: 'SQL editor', icon: 'terminal' },
      { to: '/queries', label: 'Query log', icon: 'table' },
      { to: '/evals', label: 'Evals', icon: 'list' },
      { to: '/accelerations', label: 'Accelerations', icon: 'clock' },
      { to: '/lineage', label: 'Lineage', icon: 'lineage' },
    ],
  },
  {
    label: 'Build',
    icon: 'play',
    to: '/notebooks',
    placement: 'top',
    legacyGroup: true,
    tabs: [
      { to: '/notebooks', label: 'Notebooks', icon: 'notebook' },
      { to: '/pipelines', label: 'Pipelines', icon: 'play' },
      { to: '/runs', label: 'Runs', icon: 'list' },
      { to: '/proposals', label: 'Proposals', icon: 'circle-check' },
      { to: '/streams', label: 'Streams', icon: 'pulse' },
      { to: '/compute', label: 'Compute', icon: 'spark' },
      { to: '/connections', label: 'Connections', icon: 'key' },
      { to: '/destinations', label: 'Destinations', icon: 'mail' },
      { to: '/data', label: 'Load & transfer', icon: 'upload' },
    ],
  },
  {
    label: 'Share',
    icon: 'chart',
    to: '/products',
    placement: 'top',
    legacyGroup: true,
    tabs: [
      { to: '/products', label: 'Data products', icon: 'grid' },
      { to: '/dashboards', label: 'Dashboards', icon: 'chart' },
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
    legacyGroup: true,
    tabs: [
      { to: '/admin/agent-calls', label: 'Agent calls', icon: 'eye' },
      { to: '/admin/models', label: 'Models', icon: 'chip' },
      { to: '/admin/catalogs', label: 'Catalogs', icon: 'database' },
      { to: '/platform', label: 'Platform', icon: 'grid' },
      { to: '/settings', label: 'Platform settings', icon: 'sliders' },
      // What `stardelt bundle deploy` published, by bundle and stage: an administrator's
      // overview, not the list of a data engineer (stardelt-nova#516, nova#618).
      { to: '/deployments', label: 'Deployments', icon: 'arrow' },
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