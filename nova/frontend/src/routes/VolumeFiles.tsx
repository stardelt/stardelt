import { useInfiniteQuery, useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useRef } from 'react'
import { Link, useParams, useSearchParams } from 'react-router-dom'
import { api, errorMessage, volumeFileUrl, type VolumeEntry } from '../api'
import { EmptyState } from '../components/EmptyState'
import ErrorBox from '../components/ErrorBox'
import { Icon } from '../components/Icon'
import { Button } from '../components/ui/button'
import { formatBytes, formatTime } from '../format'

/**
 * One volume, one folder at a time (stardelt/stardelt#93 slice 2): a breadcrumb, the entries
 * of the folder paged with the gateway's cursor, a download link per file for a caller with
 * `read` and an upload button for a caller with `write`. The API checks the grant anyway; the
 * page only hides what the caller cannot do. Names are rendered as text, never as markup.
 */

/** The last segment of a path, without a folder's trailing `/`. */
function leaf(path: string): string {
  const parts = path.replace(/\/$/, '').split('/')
  return parts[parts.length - 1] || path
}

/** The page of one folder; the root carries no `?prefix=`. */
function folderHref(volume: string, prefix: string): string {
  const base = `/volumes/${encodeURIComponent(volume)}`
  return prefix ? `${base}?${new URLSearchParams({ prefix }).toString()}` : base
}

export default function VolumeFiles() {
  const { name = '' } = useParams()
  const [params] = useSearchParams()
  const prefix = params.get('prefix') ?? ''
  const queryClient = useQueryClient()
  const chooser = useRef<HTMLInputElement>(null)

  // The caller's verbs come from the list the Volumes page loads (the same query key).
  const volumes = useQuery({ queryKey: ['volumes'], queryFn: api.volumes })
  const verbs = volumes.data?.find((volume) => volume.name === name)?.verbs ?? []
  const listing = useInfiniteQuery({
    queryKey: ['volume-files', name, prefix],
    initialPageParam: undefined as string | undefined,
    queryFn: ({ pageParam }) => api.volumeList(name, prefix, pageParam),
    getNextPageParam: (page) => page.nextCursor ?? undefined,
  })
  // Folders first, then files, page by page; a folder is a row with no size and no time.
  const entries: VolumeEntry[] = (listing.data?.pages ?? []).flatMap((page) => [
    ...page.folders.map((path) => ({ path, size: 0, lastModified: null })),
    ...page.files,
  ])
  const upload = useMutation({
    mutationFn: (file: File) => api.volumeUpload(name, `${prefix}${file.name}`, file),
    onSuccess: () => queryClient.invalidateQueries({ queryKey: ['volume-files', name, prefix] }),
  })

  // `Volumes › landing › raw › 2026`: every part but the last links to its folder.
  const segments = prefix.split('/').filter(Boolean)
  const crumbs = [
    { label: name, href: folderHref(name, '') },
    ...segments.map((segment, i) => ({
      label: segment,
      href: folderHref(name, `${segments.slice(0, i + 1).join('/')}/`),
    })),
  ]

  return (
    <div className="max-w-5xl space-y-5">
      <header className="min-w-0 space-y-2">
        <nav aria-label="Breadcrumb" className="min-w-0">
          <ol className="flex flex-wrap items-center gap-x-2 gap-y-0.5 text-sm">
            <li className="flex items-center gap-x-2">
              <Link to="/volumes" className="text-text-dim hover:text-text">Volumes</Link>
            </li>
            {crumbs.map((crumb, i) => (
              <li key={crumb.href} className="flex min-w-0 items-center gap-x-2">
                <span aria-hidden="true" className="text-text-mute">›</span>
                {i === crumbs.length - 1 ? (
                  <span aria-current="page" className="min-w-0 break-all font-mono text-text">{crumb.label}</span>
                ) : (
                  <Link to={crumb.href} className="min-w-0 break-all font-mono text-text-dim hover:text-text">
                    {crumb.label}
                  </Link>
                )}
              </li>
            ))}
          </ol>
        </nav>
        <div className="flex flex-wrap items-center justify-between gap-3">
          <h1 className="text-2xl font-bold tracking-tight break-all">{leaf(prefix) || name}</h1>
          {verbs.includes('write') && (
            <>
              <input
                ref={chooser}
                type="file"
                className="sr-only"
                aria-label="Choose a file to upload"
                onChange={(event) => {
                  const file = event.target.files?.[0]
                  if (file) upload.mutate(file)
                  event.target.value = ''
                }}
              />
              <Button variant="outline" disabled={upload.isPending} onClick={() => chooser.current?.click()}>
                <Icon name="upload" />
                {upload.isPending ? 'Uploading…' : 'Upload'}
              </Button>
            </>
          )}
        </div>
        {upload.isError && (
          <p role="alert" className="text-sm text-destructive">{errorMessage(upload.error)}</p>
        )}
      </header>

      {listing.isLoading && <p className="text-sm text-text-mute">Loading…</p>}
      {listing.isError && <ErrorBox error={listing.error} onRetry={() => void listing.refetch()} />}

      {listing.isSuccess && entries.length === 0 && (
        <EmptyState icon="folder" title="This folder is empty">
          Files you upload here appear in this list.
        </EmptyState>
      )}

      {entries.length > 0 && (
        <div className="card overflow-x-auto">
          <table className="w-full text-sm">
            <caption className="sr-only">The files and folders in this folder.</caption>
            <thead className="bg-bg-soft/50">
              <tr>
                <th scope="col" className="th px-3 py-2.5">Name</th>
                <th scope="col" className="th px-3 py-2.5">Size</th>
                <th scope="col" className="th px-3 py-2.5">Modified</th>
                <th scope="col" className="th px-3 py-2.5"><span className="sr-only">Actions</span></th>
              </tr>
            </thead>
            <tbody>
              {entries.map((entry) => {
                const folder = entry.path.endsWith('/')
                return (
                  <tr key={entry.path}>
                    <td className="td px-3 font-mono text-xs break-all">
                      {folder ? (
                        <Link to={folderHref(name, entry.path)} className="inline-flex items-center gap-1.5 hover:underline">
                          <Icon name="folder" />
                          {leaf(entry.path)}
                        </Link>
                      ) : (
                        leaf(entry.path)
                      )}
                    </td>
                    <td className="td px-3">{folder ? '—' : formatBytes(entry.size)}</td>
                    <td className="td px-3">{folder || !entry.lastModified ? '—' : formatTime(entry.lastModified)}</td>
                    <td className="td px-3 text-right">
                      {!folder && verbs.includes('read') && (
                        <a
                          href={volumeFileUrl(name, entry.path)}
                          download={leaf(entry.path)}
                          aria-label={`Download ${leaf(entry.path)}`}
                          className="inline-flex items-center gap-1 text-text-dim hover:text-text"
                        >
                          <Icon name="download" />
                        </a>
                      )}
                    </td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
      )}

      {listing.hasNextPage && (
        <Button variant="outline" disabled={listing.isFetchingNextPage} onClick={() => void listing.fetchNextPage()}>
          {listing.isFetchingNextPage ? 'Loading…' : 'Load more'}
        </Button>
      )}
    </div>
  )
}
