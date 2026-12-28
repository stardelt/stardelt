import { useQuery } from '@tanstack/react-query'
import { Link } from 'react-router-dom'
import { api, type VolumeView } from '../api'
import { EmptyState } from '../components/EmptyState'
import ErrorBox from '../components/ErrorBox'
import { Badge } from '@/components/ui/badge'

/**
 * Volumes (stardelt/stardelt#93 slice 2): the volumes the caller may use, and the verbs their
 * own grants give them. A readable volume's name opens its folder view.
 */

/** The two purposes the API answers, as a person reads them. */
const PURPOSES: Record<string, string> = { data: 'Data', libraries: 'Libraries' }

function access(verbs: string[]) {
  if (verbs.length === 0) return <span className="text-xs text-text-mute">No grant</span>
  return (
    <span className="flex flex-wrap gap-1">
      {verbs.map((verb) => (
        <span key={verb} className="badge border-border bg-bg-soft text-text-dim">
          {verb}
        </span>
      ))}
    </span>
  )
}

export default function Volumes() {
  const volumes = useQuery({ queryKey: ['volumes'], queryFn: api.volumes })
  const rows: VolumeView[] = volumes.data ?? []

  return (
    <div className="max-w-5xl space-y-5">
      <header className="min-w-0">
        <h1 className="text-2xl font-bold tracking-tight">Volumes</h1>
        <p className="text-text-dim text-sm mt-1">
          Files you and your pipelines can read and write, outside the tables. Your grants decide
          what each volume lets you do.
        </p>
      </header>

      {volumes.isLoading && <p className="text-sm text-text-mute">Loading…</p>}
      {volumes.isError && <ErrorBox error={volumes.error} onRetry={() => void volumes.refetch()} />}

      {volumes.data && rows.length === 0 && (
        <EmptyState icon="volume" title="No volumes yet">
          An administrator creates a Volume for a catalog; it appears here with your grants.
        </EmptyState>
      )}

      {rows.length > 0 && (
        <div className="card overflow-x-auto">
          <table className="w-full text-sm">
            <caption className="sr-only">The volumes you may use, and your access.</caption>
            <thead className="bg-bg-soft/50">
              <tr>
                <th scope="col" className="th px-3 py-2.5">Name</th>
                <th scope="col" className="th px-3 py-2.5">Catalog</th>
                <th scope="col" className="th px-3 py-2.5">Purpose</th>
                <th scope="col" className="th px-3 py-2.5">Your access</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((volume) => (
                <tr key={volume.name}>
                  <td className="td px-3 font-mono text-xs">
                    <span className="inline-flex items-center gap-1.5">
                      {volume.verbs.includes('read') ? (
                        <Link to={`/volumes/${encodeURIComponent(volume.name)}`} className="hover:underline">{volume.name}</Link>
                      ) : volume.name}
                      {volume.storage === 'external' && (
                        <Badge variant="outline" className="h-auto font-sans text-text-mute" title="Files in a customer's own bucket">
                          External
                        </Badge>
                      )}
                    </span>
                  </td>
                  <td className="td px-3">{volume.catalog}</td>
                  <td className="td px-3">{PURPOSES[volume.purpose] ?? volume.purpose}</td>
                  <td className="td px-3">{access(volume.verbs)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  )
}
