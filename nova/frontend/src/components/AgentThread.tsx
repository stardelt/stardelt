import type { AskStep, AskTaskBudgetStatus } from '../api'
import type { Turn } from '../agentThread'
import { AgentAnswer } from './AgentAnswer'
import { Button } from '@/components/ui/button'

/** One question in the Agent: the shared turn, plus the steps and budget its answer is taking. */
export type ThreadTurn = Turn & { steps: AskStep[]; budget?: AskTaskBudgetStatus }

/**
 * The Agent's turn list, drawn the same way in the panel and on the page (#3111 A1): your
 * question, a budget notice or an error, Stopped with **Ask again**, and the answer, which
 * shows its steps live while the last turn runs. The surface keeps its own scroll logic; it
 * reads each turn's element and each answer's element through the two callbacks.
 */
export function AgentThread({ turns, busy, variant, onAskAgain, onContinueInWorkspace, continuingInWorkspace, turnRef, answerRef }: {
  turns: ThreadTurn[]
  /** A question is running: the last turn without an answer is the live one. */
  busy: boolean
  /** `page` keeps the page's test ids (`agent-turn`, `agent-stopped`), `panel` the panel's (`ask-stopped`). */
  variant: 'panel' | 'page'
  /** Ask this question again, as a new turn of the same conversation. */
  onAskAgain: (question: string) => void
  /** Continue the latest answer in the managed pod when its inline budget is spent (#3729). */
  onContinueInWorkspace?: (question: string) => void
  /** A hand-off to the managed pod is starting or streaming. */
  continuingInWorkspace?: boolean
  turnRef?: (index: number, el: HTMLElement | null) => void
  answerRef?: (index: number, el: HTMLElement | null) => void
}) {
  return (
    <>
      {turns.map((turn, i) => {
        const running = busy && i === turns.length - 1 && !turn.answer && !turn.stopped && !turn.error
        return (
          <div
            key={i}
            className="space-y-2"
            data-testid={variant === 'page' ? 'agent-turn' : undefined}
            ref={el => turnRef?.(i, el)}
          >
            <div className="ml-auto w-fit max-w-[85%] rounded-xl border bg-bg-soft px-3 py-2 text-sm">
              {turn.question}
            </div>
            {turn.error && (
              turn.error.budget
                ? <div role="status" className="rounded-[10px] border border-border bg-bg-soft p-3 text-sm text-text-dim">{turn.error.message}</div>
                : <div role="alert" className="rounded-[10px] border border-red-400/40 bg-red-400/10 p-3 text-sm text-bad">{turn.error.message}</div>
            )}
            {turn.stopped && (
              <div className="flex items-center gap-3">
                <p className="text-xs text-text-mute" data-testid={variant === 'page' ? 'agent-stopped' : 'ask-stopped'}>Stopped</p>
                <Button type="button" variant="raised" className="px-2 py-1 text-xs" onClick={() => onAskAgain(turn.question)}>
                  Ask again
                </Button>
              </div>
            )}
            {(turn.answer || running) && (
              <div ref={el => answerRef?.(i, el)}>
                <AgentAnswer
                  answer={turn.answer}
                  question={turn.question}
                  live={running ? turn.steps : undefined}
                  liveBudget={running ? turn.budget : undefined}
                  onContinueInWorkspace={i === turns.length - 1 && onContinueInWorkspace
                    ? () => onContinueInWorkspace(turn.question)
                    : undefined}
                  continuingInWorkspace={i === turns.length - 1 ? continuingInWorkspace : undefined}
                />
              </div>
            )}
          </div>
        )
      })}
    </>
  )
}
