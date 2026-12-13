import { useMe } from '../hooks'
import { useQuery } from '@tanstack/react-query'
import { api, errorMessage } from '../api'
import { isAdmin } from '../roles'
import PublishedNotebooks from '../components/PublishedNotebooks'
import WorkspaceCard from '../components/WorkspaceCard'
import { safeHttpUrl } from '../format'

// JupyterHub runs as its own app. Prefer the deployed app URL (from /api/apps,
// which derives it from NOVA_BASE_DOMAIN); fall back to a port-forward
// (`kubectl -n stardelt port-forward svc/proxy-public 8000:80`).
const FALLBACK = (import.meta.env.VITE_JUPYTERHUB_URL as string | undefined) ?? 'http://localhost:8000'

// The workspace card is the one way into the server: its `open` is the hub root
// (`/hub/`), which redirects a signed-in person to their own server (JupyterLab —
// or the spawn page when they have none), while `/hub/home` is the control panel
// and stays put. No loose hub-link row lives here: a second Start/hub set next to
// the card's Start/Stop/Open is how the page showed two starts (#3484).

/**
 * Notebooks: the published notebooks of the caller's groups, and the way into
 * JupyterHub. The embedded frame is gone on purpose (2026-11-02) — JupyterHub is
 * a first-class app in the launcher (`/apps`), and an app the browser frames badly
 * is worse than a button that opens it properly. What stays here is what this page
 * is for: the published notebooks, and the way into the hub. The VS Code steps,
 * the server and the API tokens are personal settings and live on Profile (Profile
 * card "Notebooks: your server, tokens and VS Code", stardelt-nova#516).
 */
export default function Notebooks() {
  const apps = useQuery({ queryKey: ['embeds'], queryFn: api.embeds, refetchInterval: 15_000 })
  const me = useMe()
  const admin = isAdmin(me.data)
  const jupyter = apps.data?.find(a => a.id === 'jupyterhub')
  const up = jupyter?.status === 'up'
  // Only http(s) URLs may reach `href`; anything else falls back, then to nothing.
  const base = (safeHttpUrl(jupyter?.external_url) ?? safeHttpUrl(FALLBACK))?.replace(/\/+$/, '')
  const at = (path: string) => (up && base ? `${base}${path}` : undefined)
  const open = at('/hub/')
  // Start goes to the hub's own spawn route: it renews an aged-out sign-in through the SSO
  // session, which Nova's API-based start cannot (nova#808).
  const spawn = at('/hub/spawn')

  return (
    <div className="space-y-5">
      <header className="flex flex-wrap items-start justify-between gap-4">
        <div className="min-w-0">
          <h1 className="text-2xl font-bold tracking-tight">Notebooks</h1>
          <p className="text-text-dim text-sm mt-1">
            Published notebooks from your groups. Write and run them in JupyterHub, with the same sign-in and the same catalogs.
          </p>
        </div>
      </header>

      {/* The caller's own server: state, idle stop, Start and Stop, and the way in (#653).
          `hubUnknown` while `/api/embeds` is unanswered: the card must not offer Nova's API
          start in that window, because it cannot know yet whether the hub's spawn route is the
          way to start a server (nova#829). */}
      <WorkspaceCard open={open} spawn={spawn} hubUnknown={apps.isPending} />

      {!(up && base) && (
        <div className="card px-5 py-4 text-sm text-text-dim">
          {apps.isLoading
            ? 'Checking whether JupyterHub is deployed…'
            : apps.isError
              ? <>Could not read the app list ({errorMessage(apps.error)}).</>
              : admin
                ? <>JupyterHub is not installed in this platform. Add it with <span className="font-mono">make install-notebooks</span>.</>
                : 'Notebooks are not available yet. Ask your platform administrator to enable them.'}
        </div>
      )}

      <PublishedNotebooks />
    </div>
  )
}
