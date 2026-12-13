/**
 * The person's managed agent pod (#2384 slice 4a): the phase the operator reports, Start with
 * the model the picker chose, and Stop. The routes are Nova's (`/api/agent-pods`); the pod, its
 * ServiceAccount and its NetworkPolicy are the operator's.
 *
 * An install without `NOVA_AGENT_IMAGE` answers 503 with its own sentence: an admin sees it — it
 * names the setting to change — and everyone else sees nothing, because they cannot set it.
 */
import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { api, errorMessage } from '../api'
import { useMe } from '../hooks'
import { isAdmin } from '../roles'
import { Button } from '@/components/ui/button'

export function AgentPodCard({ modelEndpoint }: { modelEndpoint: string }) {
  const me = useMe()
  const pods = useQuery({
    queryKey: ['agent-pods'],
    queryFn: api.agentPods,
    retry: false,
    enabled: me.data?.agent_pods !== false,
    // The operator renders the Pod on its next pass; nothing else changes on its own.
    refetchInterval: query => (query.state.data?.[0]?.phase === 'Pending' ? 10_000 : false),
  })
  const [busy, setBusy] = useState(false)
  const [failure, setFailure] = useState<string | null>(null)
  const pod = pods.data?.[0]

  async function run(action: () => Promise<unknown>) {
    setBusy(true)
    setFailure(null)
    try {
      await action()
      await pods.refetch()
    } catch (e) {
      setFailure(errorMessage(e))
    } finally {
      setBusy(false)
    }
  }

  if (pods.error || me.data?.agent_pods === false) {
    // Managed pods are off: an admin sees the static note without issuing the request
    // (the sentence mirrors AGENT_PODS_OFF in nova/backend/src/agent_pods.rs), and
    // everyone else sees nothing, because they cannot set it.
    if (me.data?.agent_pods === false) {
      if (!isAdmin(me.data)) return null
      return (
        <p className="text-[11px] text-text-mute" data-testid="agent-pod-note">
          Managed agent pods are not switched on for this platform (NOVA_AGENT_IMAGE); an administrator can turn them on.
        </p>
      )
    }
    // The 503 names a setting only an admin can change (D1): the rest see nothing.
    if (!isAdmin(me.data)) return null
    return (
      <p className="text-[11px] text-text-mute" data-testid="agent-pod-note">
        {errorMessage(pods.error)}
      </p>
    )
  }
  if (pods.isLoading) return null

  const phase = pod?.phase ?? ''
  const canStart = !pod || phase === 'Stopped' || phase === 'Failed'
  return (
    <div className="flex flex-wrap items-center gap-2 text-[11px]" data-testid="agent-pod">
      <span
        className="text-text-mute"
        title="Your own agent pod for longer tasks. It runs as you and stops on its own after a while without a call."
      >Managed pod</span>

      <span className="text-text-dim" data-testid="agent-pod-phase">
        {pod ? phase || 'Starting' : 'not running'}
      </span>
      {pod?.podName && <span className="text-text-mute">{pod.podName}</span>}
      {pod && <span className="text-text-mute">stops after {pod.idleStopMinutes} min without a call</span>}
      {phase === 'Running' && (
        <span className="text-text-mute" data-testid="agent-pod-history-note">
          answers here are not saved in History
        </span>
      )}
      {pod?.message && <span className="text-warn" data-testid="agent-pod-message">{pod.message}</span>}
      {canStart ? (
        <Button
          type="button"
          variant="raised"
          className="px-2 py-0.5 text-[11px] leading-[calc(1.25/0.875)]"
          disabled={busy}
          onClick={() => run(() => api.startAgentPod(modelEndpoint))}
        >Start</Button>
      ) : (
        <Button
          type="button"
          variant="raised"
          className="px-2 py-0.5 text-[11px] leading-[calc(1.25/0.875)]"
          disabled={busy}
          onClick={() => pod && run(() => api.stopAgentPod(pod.name))}
        >Stop</Button>
      )}
      {failure && <span className="text-warn" data-testid="agent-pod-failure">{failure}</span>}
    </div>
  )
}
