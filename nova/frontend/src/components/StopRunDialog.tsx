import { useId, useRef, useState } from 'react'
import { api, errorMessage, type PipelineView, type RunView } from '../api'
import { Button } from '@/components/ui/button'
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog'

/**
 * The one destructive confirmation of the Pipelines page: stopping an active run.
 *
 * The generated dialog traps focus, makes the page behind it inert, closes on Escape and
 * ignores a click on the backdrop. Focus starts on Cancel, returns to the button that
 * opened it when it closes, and the confirm button sends exactly one request.
 *
 * The wording is the promise the backend keeps: the run is marked failed, the loader
 * cancels the running statement, and the remaining tasks are skipped — but nothing that
 * already committed is undone.
 */
export default function StopRunDialog({
  pipeline,
  run,
  onClose,
  onStopped,
}: {
  pipeline: PipelineView
  run: RunView
  onClose: () => void
  onStopped: (runId: string) => void
}) {
  const cancel = useRef<HTMLButtonElement>(null)
  const inFlight = useRef(false)
  const id = useId()
  const titleId = `${id}-title`
  const [submitting, setSubmitting] = useState(false)
  const [error, setError] = useState<string | null>(null)

  async function confirm() {
    if (inFlight.current) return
    inFlight.current = true
    setSubmitting(true)
    setError(null)
    try {
      await api.stopPipelineRun(pipeline.namespace, pipeline.name, run.runId)
      onStopped(run.runId)
    } catch (e: unknown) {
      setError(errorMessage(e))
      setSubmitting(false)
      inFlight.current = false
    }
  }

  return (
    <Dialog open onOpenChange={(open) => { if (!open) onClose() }} disablePointerDismissal>
      <DialogContent
        aria-labelledby={titleId}
        showCloseButton={false}
        initialFocus={cancel}
        overlayClassName="bg-black/60 backdrop-blur-none!"
        className="sm:max-w-[min(32rem,calc(100vw-2rem))] gap-0 p-0"
      >
        <div className="flex max-h-[85vh] flex-col">
          <DialogHeader className="px-5 pt-5">
            <DialogTitle id={titleId} className="text-lg font-semibold">Stop this run?</DialogTitle>
          </DialogHeader>
          <div className="min-h-0 overflow-y-auto px-5 py-4 space-y-3 text-sm">
            <p className="text-text-dim">
              The running statement is cancelled and the remaining tasks are skipped. A change that was
              already committed is not undone.
            </p>
            <p className="break-words">
              Run <span className="font-mono">{run.runId}</span> of{' '}
              <span className="font-mono">{pipeline.name}</span>.
            </p>
            {error && (
              <div
                role="alert"
                className="rounded-[10px] border border-red-500/40 bg-red-500/10 p-3 text-sm text-bad break-words"
              >
                {error}
              </div>
            )}
          </div>
          <DialogFooter className="border-t border-border px-5 py-3">
            <Button type="button" variant="destructive" disabled={submitting} onClick={() => void confirm()}>
              {submitting ? 'Stopping…' : 'Stop run'}
            </Button>
            <button ref={cancel} type="button" className="btn-ghost" onClick={onClose}>
              Cancel
            </button>
          </DialogFooter>
        </div>
      </DialogContent>
    </Dialog>
  )
}
