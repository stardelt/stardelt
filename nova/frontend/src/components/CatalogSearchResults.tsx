import { useQuery } from '@tanstack/react-query'
import { Link } from 'react-router-dom'
import { api } from '../api'
import { EmptyState } from './EmptyState'
import ErrorBox from './ErrorBox'

/** The header search's matches on `/catalog`: every table matching the query, linked. */
export default function CatalogSearchResults({ query }: { query: string }) {
  const search = useQuery({
    queryKey: ['catalog-search', query],
    queryFn: () => api.searchAllTables(query, 20),
    enabled: query.trim().length >= 2,
    staleTime: 30_000,
    retry: false,
  })

  if (search.isLoading) return <div className="text-sm text-text-mute">Searching…</div>
  if (search.isError) return <ErrorBox error={search.error} />

  const matches = search.data?.matches ?? []
  if (matches.length === 0) {
    return (
      <EmptyState icon="table" title={`No table matches “${query.trim()}”`}>
        <span className="text-text-dim">
          Search matches a table's schema and name; clear the search to browse the catalogs.
        </span>
      </EmptyState>
    )
  }

  return (
    <div className="space-y-2">
      <div className="overflow-x-auto">
        <table className="w-full text-sm">
          <caption className="sr-only">Tables that match the search.</caption>
          <thead>
            <tr className="border-b border-border text-left text-text-dim">
              <th className="py-2 pr-3 font-medium">Catalog</th>
              <th className="py-2 pr-3 font-medium">Schema</th>
              <th className="py-2 font-medium">Table</th>
            </tr>
          </thead>
          <tbody>
            {matches.map((m, i) => (
              <tr key={`${m.catalog}/${m.namespace}/${m.table}/${i}`} className="border-b border-border/60 align-top">
                <td className="py-2 pr-3 break-words" title={m.catalog}>{m.catalog}</td>
                <td className="py-2 pr-3 break-words" title={m.namespace}>{m.namespace}</td>
                <td className="py-2 break-words">
                  <Link
                    to={`/catalog?catalog=${encodeURIComponent(m.catalog)}&ns=${encodeURIComponent(m.namespace)}&tbl=${encodeURIComponent(m.table)}`}
                    className="font-mono underline"
                    title={m.table}
                  >
                    {m.table}
                  </Link>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {search.data?.truncated && (
        <p className="text-xs text-text-dim">Showing the first 20 matches; make the search more specific.</p>
      )}
    </div>
  )
}
