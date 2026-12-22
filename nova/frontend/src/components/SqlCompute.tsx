import { useQuery } from '@tanstack/react-query'
import { api } from '../api'
import ErrorBox from './ErrorBox'
import { StatusBadge, type StatusTone } from './StatusBadge'
import WarehouseNote, { warehouseHint } from './WarehouseNote'

/**
 * Compute → SQL: which class this person's queries run in, and what each class allows. The
 * engine decides the pick (the first selector the person's groups match, largest class
 * first); Nova repeats it as `yours` on `GET /api/warehouses`.
 *
 * Same `['warehouses']` key as the SQL editor's `WarehouseNote`, so both read one answer.
 */

const ENGINE_TONES: Record<string, StatusTone> = {
  Running: 'ok',
  Starting: 'running',
  Stopped: 'neutral',
}

export default function SqlCompute() {
  const warehouses = useQuery({ queryKey: ['warehouses'], queryFn: api.warehouses })
  const rows = Array.isArray(warehouses.data) ? [...warehouses.data] : []
  // Yours first, the rest in the order the engine listed them.
  rows.sort((a, b) => Number(b.yours) - Number(a.yours))
  const phase = rows.find(w => w.yours)?.scale?.phase ?? rows.find(w => w.scale)?.scale?.phase ?? 'Unknown'

  return (
    <div className="flex flex-col gap-4">
      <div className="rounded-lg border border-border bg-bg-soft/40 p-3 flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2">
          <span className="font-medium">Shared SQL engine</span>
          <StatusBadge tone={ENGINE_TONES[phase] ?? 'neutral'} label={phase} />
        </div>
        <p className="text-sm text-text-dim">
          All queries run on one shared SQL engine; your resource class sets concurrency and memory share per group.
        </p>
      </div>

      <WarehouseNote className="text-sm text-text-dim" />

      {warehouses.isLoading && <div className="text-text-mute text-sm">loading…</div>}
      {warehouses.isError && (
        <ErrorBox error={warehouses.error} onRetry={() => warehouses.refetch()} />
      )}
      {warehouses.isSuccess && rows.length === 0 && (
        <p className="text-sm text-text-dim">No SQL compute classes are defined.</p>
      )}

      {rows.length > 0 && (
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <caption className="sr-only">SQL resource classes on the shared engine</caption>
            <thead>
              <tr className="border-b border-border text-left text-text-dim">
                <th className="py-2 pr-3 font-medium">Class</th>
                <th className="py-2 pr-3 font-medium">Size</th>
                <th className="py-2 pr-3 font-medium">Limits</th>
                <th className="py-2 font-medium">Access</th>
              </tr>
            </thead>
            <tbody>
              {rows.map(w => (
                <tr key={w.name} className="border-b border-border/60">
                  <td className="py-2 pr-3 font-medium">
                    <div className="flex flex-wrap items-center gap-2">
                      <span>{w.displayName ?? w.name}</span>
                      {w.yours && <StatusBadge tone="ok" label="yours" />}
                    </div>
                  </td>
                  <td className="py-2 pr-3">{w.size ?? '—'}</td>
                  <td className="py-2 pr-3 font-mono text-xs text-text-dim">{warehouseHint(w)}</td>
                  <td className="py-2 text-text-dim">
                    {w.canUse ? 'your groups may use it' : 'not granted to your groups'}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  )
}
