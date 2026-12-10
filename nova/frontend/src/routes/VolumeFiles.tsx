import { useInfiniteQuery, useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useId, useRef, useState } from 'react'
import { Link, useNavigate, useParams, useSearchParams } from 'react-router-dom'
import { api, errorMessage, volumeFileUrl, type VolumeEntry } from '../api'
import { EmptyState } from '../components/EmptyState'
import ErrorBox from '../components/ErrorBox'
import { Icon } from '../components/Icon'
import { Button } from '../components/ui/button'
import { formatBytes, formatTime } from '../format'
import { toast } from 'sonner'
import { Dialog, DialogContent, DialogFooter, DialogHeader, DialogTitle } from '../components/ui/dialog'
import { Input } from '../components/ui/input'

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
  const navigate = useNavigate()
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
  // Several files (chosen or dropped) go up one after another; the first refusal stops the rest.
  const [progress, setProgress] = useState<{ done: number; total: number } | null>(null)
  const upload = useMutation({
    mutationFn: async (files: File[]) => {
      for (const [i, file] of files.entries()) {
        setProgress({ done: i, total: files.length })
        await api.volumeUpload(name, `${prefix}${file.name}`, file)
      }
    },
    onSettled: () => {
      setProgress(null)
      void queryClient.invalidateQueries({ queryKey: ['volume-files', name, prefix] })
    },
  })
  const [deleting, setDeleting] = useState<string | null>(null)
  const [newFolder, setNewFolder] = useState<string | null>(null)
  const [dragging, setDragging] = useState(false)
  const canWrite = verbs.includes('write')

  async function copyPath(path: string) {
    try {
      await navigator.clipboard.writeText(path)
      toast.success(`Copied ${path}`)
    } catch {
      // Clipboard access can be refused (insecure origin, permissions); nothing to report.
    }
  }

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
          {canWrite && (
            <>
              <input
                ref={chooser}
                type="file"
                className="sr-only"
                aria-label="Choose files to upload"
                multiple
                onChange={(event) => {
                  const files = [...(event.target.files ?? [])]
                  if (files.length > 0) upload.mutate(files)
                  event.target.value = ''
                }}
              />
              <div className="flex flex-wrap items-center gap-2">
                <Button variant="outline" onClick={() => setNewFolder('')}>
                  <Icon name="folder" />
                  New folder
                </Button>
                <Button variant="outline" disabled={upload.isPending} onClick={() => chooser.current?.click()}>
                  <Icon name="upload" />
                  {progress ? `Uploading ${progress.done + 1} of ${progress.total}…` : 'Upload'}
                </Button>
              </div>
            </>
          )}
        </div>
        {newFolder !== null && (
          <NewFolderForm
            value={newFolder}
            onChange={setNewFolder}
            onCancel={() => setNewFolder(null)}
            onCreate={(folder) => {
              setNewFolder(null)
              navigate(folderHref(name, `${prefix}${folder}/`))
            }}
          />
        )}
        {upload.isError && (
          <p role="alert" className="text-sm text-destructive">{errorMessage(upload.error)}</p>
        )}
      </header>

      {/* A writer may drop files anywhere on the listing; they go into the open folder. */}
      <section
        aria-label="Files"
        className={dragging ? 'space-y-5 rounded-[14px] outline-2 outline-dashed outline-accent' : 'space-y-5'}
        onDragOver={(event) => {
          if (!canWrite) return
          event.preventDefault()
          setDragging(true)
        }}
        onDragLeave={() => setDragging(false)}
        onDrop={(event) => {
          if (!canWrite) return
          event.preventDefault()
          setDragging(false)
          const files = [...event.dataTransfer.files]
          if (files.length > 0) upload.mutate(files)
        }}
      >
      {listing.isLoading && <p className="text-sm text-text-mute">Loading…</p>}
      {listing.isError && <ErrorBox error={listing.error} onRetry={() => void listing.refetch()} />}

      {listing.isSuccess && entries.length === 0 && (
        <EmptyState icon="folder" title="This folder is empty">
          {canWrite
            ? 'Upload files or drop them here. A new folder exists once it holds a file.'
            : 'Files uploaded here appear in this list.'}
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
                      <div className="inline-flex items-center gap-1">
                      {!folder && (
                        <Button variant="ghost" size="xs" onClick={() => void copyPath(entry.path)} aria-label={`Copy the path of ${leaf(entry.path)}`}>
                          Copy path
                        </Button>
                      )}
                      {!folder && canWrite && (
                        <Button variant="ghost" size="xs" onClick={() => setDeleting(entry.path)} aria-label={`Delete ${leaf(entry.path)}`}>
                          Delete
                        </Button>
                      )}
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
                      </div>
                    </td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
      )}

      </section>

      {listing.hasNextPage && (
        <Button variant="outline" disabled={listing.isFetchingNextPage} onClick={() => void listing.fetchNextPage()}>
          {listing.isFetchingNextPage ? 'Loading…' : 'Load more'}
        </Button>
      )}

      {deleting && (
        <DeleteFileDialog
          volume={name}
          path={deleting}
          onClose={() => setDeleting(null)}
          onDeleted={() => {
            setDeleting(null)
            void queryClient.invalidateQueries({ queryKey: ['volume-files', name, prefix] })
          }}
        />
      )}
    </div>
  )
}

/** The name of a new folder: one path segment, never `.` or `..`, at most 255 characters. */
function folderNameError(value: string): string | null {
  const name = value.trim()
  if (!name) return 'Name the folder.'
  if (name.includes('/')) return 'A folder name has no "/".'
  if (name === '.' || name === '..') return 'A folder cannot be named "." or "..".'
  if (name.length > 255) return 'At most 255 characters.'
  return null
}

/**
 * A new folder is only a name in the address: object storage has no empty folders, so the
 * folder exists once the first file is uploaded into it (#93 slice 3).
 */
function NewFolderForm({ value, onChange, onCancel, onCreate }: {
  value: string
  onChange: (value: string) => void
  onCancel: () => void
  onCreate: (folder: string) => void
}) {
  const error = value ? folderNameError(value) : null
  return (
    <form
      className="flex flex-wrap items-start gap-2"
      onSubmit={(event) => {
        event.preventDefault()
        if (!folderNameError(value)) onCreate(value.trim())
      }}
    >
      <div className="min-w-0 flex-1 basis-60 space-y-1">
        <Input
          autoFocus
          aria-label="Folder name"
          aria-invalid={error ? true : undefined}
          placeholder="Folder name"
          value={value}
          onChange={(event) => onChange(event.target.value)}
        />
        {error && <p className="text-xs text-bad">{error}</p>}
      </div>
      <Button type="submit" disabled={folderNameError(value) !== null}>Open folder</Button>
      <Button type="button" variant="ghost" onClick={onCancel}>Cancel</Button>
    </form>
  )
}

/** The delete confirmation, as on Destinations: focus starts on Cancel. */
function DeleteFileDialog({ volume, path, onClose, onDeleted }: {
  volume: string
  path: string
  onClose: () => void
  onDeleted: () => void
}) {
  const titleId = useId()
  const cancel = useRef<HTMLButtonElement>(null)
  const remove = useMutation({
    mutationFn: () => api.volumeDelete(volume, path),
    onSuccess: onDeleted,
  })
  return (
    <Dialog open onOpenChange={(open) => { if (!open) onClose() }} disablePointerDismissal>
      <DialogContent
        aria-labelledby={titleId}
        showCloseButton={false}
        initialFocus={cancel}
        overlayClassName="bg-black/60 backdrop-blur-none!"
        className="sm:max-w-[min(30rem,calc(100vw-2rem))] gap-0 p-0"
      >
        <DialogHeader className="px-5 pt-5">
          <DialogTitle id={titleId} className="text-lg font-semibold break-all">Delete “{leaf(path)}”?</DialogTitle>
        </DialogHeader>
        <div className="px-5 py-4 space-y-3 text-sm">
          <p className="text-text-dim break-all">{volume}/{path} is removed for everyone. This cannot be undone.</p>
          {remove.isError && <ErrorBox error={remove.error} />}
        </div>
        <DialogFooter className="flex-wrap items-center border-t border-border px-5 py-3">
          <Button ref={cancel} type="button" variant="raised" onClick={onClose}>Cancel</Button>
          <Button type="button" disabled={remove.isPending} onClick={() => remove.mutate()}>
            {remove.isPending ? 'Deleting…' : 'Delete'}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}
