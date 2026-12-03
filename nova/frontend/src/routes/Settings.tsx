import { useState } from 'react'
import { useMe } from '../hooks'
import { useQuery } from '@tanstack/react-query'
import { Link } from 'react-router-dom'
import { api, type UpdateCheck } from '../api'
import { ClusterNotice } from '../components/ClusterNotice'
import { isAdmin } from '../roles'
import { Button, buttonVariants } from '@/components/ui/button'
import { cn } from 'cn'

/**
 * Platform settings, for administrators.
 *
 * Deliberately assembled from what Nova already knows about itself — the session's
 * identity, the workloads it can read, the apps it probes — instead of a page of
 * editable fields that would imply Nova holds state it does not: the platform lives in
 * CRDs and values, and Nova is a viewport onto it (master spec §4).
 */
export default function Settings() {
  const me = useMe()
  const workloads = useQuery({ queryKey: ['workloads'], queryFn: api.workloads, refetchInterval: 30_000 })
  const apps = useQuery({ queryKey: ['apps'], queryFn: api.apps, refetchInterval: 30_000 })

  const snapshot = workloads.data
  const rows = snapshot?.workloads ?? []
  const images = [...new Set(rows.map(w => w.image).filter(Boolean))]
  // A workload scaled to zero (`user-placeholder` is 0/0) is a fact, not a pod that failed
  // to start: it is not part of "running", so it is not part of the count either (#70).
  const active = rows.filter(w => w.desired > 0)
  const running = active.filter(w => w.ready === w.desired).length
  // Same rule for apps: one the cluster holds no workload for was never installed, so it is
  // not an app that failed to answer (#70).
  const installed = (apps.data ?? []).filter(a => a.status !== 'not-installed')
  const up = installed.filter(a => a.status === 'up').length

  const version = useQuery({ queryKey: ['version'], queryFn: api.version })
  const [check, setCheck] = useState<UpdateCheck | null>(null)
  const [checking, setChecking] = useState(false)
  const [checkError, setCheckError] = useState<string | null>(null)
  async function checkForUpdates() {
    setChecking(true)
    setCheckError(null)
    try {
      setCheck(await api.updateCheck())
    } catch (error) {
      setCheckError(error instanceof Error ? error.message : 'the check did not answer')
    } finally {
      setChecking(false)
    }
  }

  // A count is a fact only while the cluster answers. `stale` is still worth showing —
  // it is the last known state, and the notice above says so — but an unanswered read is
  // not a zero, so it shows as `—` instead of "0 workloads".
  const workloadCount = workloads.isLoading
    ? '…'
    : snapshot && snapshot.state !== 'unreachable'
      ? `${running}/${active.length}`
      : '—'

  return (
    <div className="max-w-5xl space-y-6">
      <header>
        <h1 className="text-2xl font-bold tracking-tight">Platform settings</h1>
        <p className="text-text-dim text-sm mt-1">
          What this Nova knows about the platform it runs on.
        </p>
      </header>

      <ClusterNotice snapshot={snapshot} />

      <section className="grid lg:grid-cols-2 gap-4">
        <div className="card p-5">
          <div className="label mb-3">Identity</div>
          <dl className="text-sm space-y-2">
            <Row label="Signed in as" value={me.data?.user ?? '—'} />
            <Row label="Email" value={me.data?.email ?? '—'} />
            <Row label="Mode" value={me.data?.auth_mode ?? '—'} />
            <Row
              label="Role"
              value={isAdmin(me.data) ? 'administrator' : 'user'}
              hint={me.data?.auth_mode === 'oidc' ? 'from the IdP group claim' : 'no IdP configured'}
            />
            <Row label="Groups" value={(me.data?.groups ?? []).join(', ') || '—'} />
          </dl>
          <p className="text-xs text-text-mute mt-4">
            Tokens never reach the browser: the session is an <span className="font-mono">HttpOnly</span>{' '}
            cookie and Nova reports claims, not credentials.
          </p>
        </div>

        <div className="card p-5">
          <div className="label mb-3">Platform</div>
          <dl className="text-sm space-y-2">
            <Row label="Default catalog" value={me.data?.warehouse ?? '—'} />
            <Row
              label="Workloads running"
              value={workloadCount}
              hint={snapshot?.state === 'stale' ? 'last known state' : undefined}
            />
            <Row label="Apps reachable" value={apps.isLoading ? '…' : `${up}/${installed.length}`} />
            <Row label="Distinct images" value={String(images.length)} />
          </dl>
          <div className="flex gap-2 mt-4">
            <Link to="/platform" className={cn(buttonVariants({ variant: 'raised', className: 'py-1.5 px-3 text-xs' }))}>Platform →</Link>
          </div>
        </div>
      </section>

      <section className="card p-5">
        <div className="label mb-3">Updates</div>
        <dl className="text-sm space-y-2">
          <Row
            label="Running version"
            value={version.data?.version ?? '…'}
            hint={version.data && version.data.commit !== 'unknown' ? version.data.commit : undefined}
          />
          {check && (
            <Row
              label="Newest release"
              value={check.latest?.version ?? '—'}
              hint={check.cached ? 'from the 15-minute cache' : undefined}
            />
          )}
        </dl>
        <p className="text-sm text-text-dim mt-3">
          {check
            ? check.state === 'newer-available'
              ? <>A newer release exists — <a className="underline" href={check.latest?.notes_url}>read its notes</a>.</>
              : check.state === 'up-to-date'
                ? 'This is the newest release.'
                : 'The feed lists no final release yet.'
            : 'Nothing is fetched until you ask; Nova never calls the release feed on its own.'}
        </p>
        <div className="flex gap-2 mt-4 items-center">
          <Button type="button" variant="raised" className="py-1.5 px-3 text-xs" onClick={checkForUpdates} disabled={checking}>
            {checking ? 'Checking…' : 'Check for updates'}
          </Button>
          {checkError && <span className="text-xs text-red-500">{checkError}</span>}
        </div>
      </section>

      <section className="card p-5">
        <div className="label mb-3">Identity forwarding</div>
        <p className="text-sm text-text-dim">
          {me.data?.identity_forwarding
            ? 'Nova forwards your token to Trino and Lakekeeper, so the catalog sees you — not Nova.'
            : 'Nova talks to Trino and Lakekeeper with its own service connection, so the catalog currently sees Nova rather than you. Query and catalog requests carry no user identity until identity forwarding is switched on.'}
        </p>
      </section>

      <section className="card p-5">
        <div className="label mb-3">Running images</div>
        {images.length === 0 ? (
          <p className="text-sm text-text-mute">
            {snapshot?.state === 'ok'
              ? "The cluster answered — no workloads in Nova's namespace to read images from."
              : 'No cluster access — Nova lists images only when it can read its own namespace.'}
          </p>
        ) : (
          <ul className="space-y-1 text-[11px] font-mono text-text-dim">
            {images.map(image => (
              <li key={image} className="truncate" title={image}>{image}</li>
            ))}
          </ul>
        )}
      </section>

      <section className="card p-5">
        <div className="label mb-3">What Nova can and cannot do</div>
        <ul className="text-sm text-text-dim space-y-2 list-disc pl-5">
          <li>
            It reads <span className="font-mono">deployments</span> and{' '}
            <span className="font-mono">statefulsets</span> in its own namespace, and nothing else —
            that is its entire cluster permission.
          </li>
          <li>It writes no cluster state: platform changes belong in CRDs and values, applied by the operator.</li>
          <li>It holds no user database and no passwords; the identity provider does.</li>
        </ul>
      </section>
    </div>
  )
}

function Row({ label, value, hint }: { label: string; value: string; hint?: string }) {
  return (
    <div className="flex items-baseline gap-3">
      <dt className="text-text-mute text-xs w-36 shrink-0">{label}</dt>
      <dd className="min-w-0">
        <span className="truncate">{value}</span>
        {hint && <span className="text-text-mute text-xs ml-2">({hint})</span>}
      </dd>
    </div>
  )
}
