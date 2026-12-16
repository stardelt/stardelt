import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { api, errorMessage } from '../api'
import { formatTime, relativeTime } from '../format'
import { Icon } from './Icon'
import { buttonVariants } from '@/components/ui/button'
import { cn } from 'cn'
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuGroup,
  DropdownMenuLabel,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu'

/** The last few of the caller's calls shown in the menu. */
const RECENT = 5

/** The Ask panel header's "Your usage" menu (stardelt/stardelt#121, #3715). */
export default function AskUsageMenu() {
  const [open, setOpen] = useState(false)
  const usage = useQuery({
    queryKey: ['ask', 'my-usage'],
    queryFn: api.myModelUsage,
    enabled: open,
    // Every open is a fresh read of the month and the last calls (a new question just ran).
    staleTime: 0,
  })

  const data = usage.data
  const total = data ? data.tokensIn + data.tokensOut : 0

  return (
    <DropdownMenu onOpenChange={setOpen}>
      <DropdownMenuTrigger
        type="button"
        className={cn(
          buttonVariants({
            variant: 'ghost',
            size: 'icon-sm',
            className: 'text-text-dim hover:text-text',
          }),
        )}
        aria-label="Your usage"
      >
        <Icon name="chart" className="w-4 h-4" />
      </DropdownMenuTrigger>
      <DropdownMenuContent
        align="end"
        aria-label="Your usage"
        className="min-w-[18rem] max-w-[calc(100vw-1rem)] p-3"
      >
        <DropdownMenuGroup>
          <DropdownMenuLabel className="px-0 pt-0">Your usage</DropdownMenuLabel>
        </DropdownMenuGroup>
        {usage.isLoading ? (
          <p className="text-xs text-text-dim">Loading…</p>
        ) : usage.error ? (
          <p className="text-xs text-bad" role="status">{errorMessage(usage.error)}</p>
        ) : !data ? null : data.calls === 0 ? (
          <p className="text-xs text-text-dim">No model calls yet this month.</p>
        ) : (
          <div className="space-y-2 text-xs">
            <div className="flex items-baseline justify-between gap-3">
              <span className="text-text-dim">{data.month}</span>
              <span className="text-text-mute">
                {data.calls.toLocaleString('en-US')} calls
              </span>
            </div>
            <div className="text-sm">
              <span className="font-medium">{total.toLocaleString('en-US')}</span> tokens
              {data.estimatedCalls > 0 && (
                <span className="text-text-mute text-xs"> about</span>
              )}
            </div>
            {data.recent.slice(0, RECENT).map((call, i) => (
              <div
                key={`${call.atMs}-${i}`}
                className="border-t border-border/70 pt-2 space-y-0.5"
              >
                <div className="flex items-baseline justify-between gap-2">
                  <span className="font-mono break-words">{call.endpoint}</span>
                  <span className="text-text-mute whitespace-nowrap" title={formatTime(call.atMs)}>
                    {relativeTime(call.atMs)}
                  </span>
                </div>
                <div className="text-text-dim break-words">{call.model}</div>
                <div className="flex items-baseline justify-between gap-2 text-text-mute">
                  <span>{call.feature}</span>
                  <span className="whitespace-nowrap">
                    {(call.tokensIn + call.tokensOut).toLocaleString('en-US')} tokens
                  </span>
                </div>
              </div>
            ))}
          </div>
        )}
      </DropdownMenuContent>
    </DropdownMenu>
  )
}
