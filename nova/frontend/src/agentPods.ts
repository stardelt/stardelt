import { ApiError, api } from './api'

const POLL_MS = 2000
const MAX_POLLS = 90

function wait(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      reject(new DOMException('The request was aborted.', 'AbortError'))
      return
    }
    const onAbort = () => {
      clearTimeout(timer)
      reject(new DOMException('The request was aborted.', 'AbortError'))
    }
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort)
      resolve()
    }, ms)
    signal.addEventListener('abort', onAbort, { once: true })
  })
}

/**
 * Wait until the person's managed pod reports `Running`, polling `GET /api/agent-pods`
 * every two seconds for at most three minutes (#3918). A pod that is `Failed` or
 * `Stopped` ends the wait with an `ApiError` sentence, as does a pod still starting after
 * the last poll; an abort stops the wait between polls.
 */
export async function waitForAgentPodRunning(name: string, signal: AbortSignal): Promise<void> {
  for (let poll = 0; poll < MAX_POLLS; poll++) {
    const rows = await api.agentPods()
    const row = rows.find(p => p.name === name)
    if (row?.phase === 'Running') return
    if (row?.phase === 'Failed' || row?.phase === 'Stopped') {
      throw new ApiError(
        'Your workspace did not start. Check the managed pod status on the Agent page and try again.',
        0,
      )
    }
    if (poll < MAX_POLLS - 1) await wait(POLL_MS, signal)
  }
  throw new ApiError(
    'Your workspace is still starting. Try Continue in my workspace again in a minute.',
    0,
  )
}
