import { useInfiniteQuery, useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useId, useMemo, useRef, useState } from 'react'
import { Link, useNavigate, useParams, useSearchParams } from 'react-router-dom'
import { ApiError, api, errorMessage, volumeFileUrl, type VolumeEntry } from '../api'
import { EmptyState } from '../components/EmptyState'
import Breadcrumb from '../components/Breadcrumb'
import ErrorBox from '../components/ErrorBox'
import { Icon } from '../components/Icon'
import { Badge } from '@/components/ui/badge'
import { Button } from '../components/ui/button'
import { formatBytes, formatTime } from '../format'
import { toast } from 'sonner'
import { Dialog, DialogContent, DialogFooter, DialogHeader, DialogTitle } from '../components/ui/dialog'
import { Input } from '../components/ui/input'
import { Label } from '../components/ui/label'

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
  const volume = volumes.data?.find((entry) => entry.name === name)
  const verbs = volume?.verbs ?? []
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
  const [moving, setMoving] = useState<VolumeEntry | null>(null)
  const [previewing, setPreviewing] = useState<VolumeEntry | null>(null)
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
    { label: name, to: folderHref(name, ''), mono: true },
    ...segments.map((segment, i) => ({
      label: segment,
      to: folderHref(name, `${segments.slice(0, i + 1).join('/')}/`),
      mono: true,
    })),
  ]

  return (
    <div className="max-w-5xl space-y-5">
      <header className="min-w-0 space-y-2">
        <Breadcrumb items={[{ label: 'Volumes', to: '/volumes' }, ...crumbs]} />
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex min-w-0 flex-wrap items-center gap-2">
            <h1 className="text-2xl font-bold tracking-tight break-all">{leaf(prefix) || name}</h1>
            {volume?.storage === 'external' && (
              <Badge variant="outline" className="h-auto font-sans text-text-mute" title="Files in a customer's own bucket">
                External
              </Badge>
            )}
          </div>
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
                      {!folder && verbs.includes('read') && previewKind(entry.path) && (
                        <Button variant="ghost" size="xs" onClick={() => setPreviewing(entry)} aria-label={`Preview ${leaf(entry.path)}`}>
                          Preview
                        </Button>
                      )}
                      {!folder && (
                        <Button variant="ghost" size="xs" onClick={() => void copyPath(entry.path)} aria-label={`Copy the path of ${leaf(entry.path)}`}>
                          Copy path
                        </Button>
                      )}
                      {canWrite && (
                        <Button variant="ghost" size="xs" onClick={() => setMoving(entry)} aria-label={`Move ${leaf(entry.path)}`}>
                          Move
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

      {previewing && <PreviewDialog volume={name} entry={previewing} onClose={() => setPreviewing(null)} />}

      {moving && (
        <MoveDialog
          volume={name}
          entry={moving}
          onClose={() => setMoving(null)}
          onMoved={() => setMoving(null)}
        />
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

/** Short user-facing words for a move refusal, from the backend code. */
function moveErrorMessage(error: unknown, volume: string): string {
  if (!(error instanceof ApiError)) return 'Something went wrong. Try again.'
  switch (error.code) {
    case 'file_exists':
      return `That path already exists in ${volume}. Tick “Replace existing files” to replace it.`
    case 'bad_path':
      return 'That destination path is not valid. Check it and try again.'
    case 'too_many_objects':
      return 'A folder move can hold at most 200 files. Split it into smaller moves.'
    case 'move_partial':
      return 'The move stopped partway. Check the folder, tick “Replace existing files”, and try again.'
    case 'store_unavailable':
    case 'cluster_unavailable':
      return 'The volume storage did not answer. Try again.'
    default:
      return error.message
  }
}

/** Move or rename one file or folder to another path in the same volume (#4144). */
function MoveDialog({ volume, entry, onClose, onMoved }: {
  volume: string
  entry: VolumeEntry
  onClose: () => void
  onMoved: () => void
}) {
  const titleId = useId()
  const inputId = useId()
  const folder = entry.path.endsWith('/')
  const [to, setTo] = useState(entry.path)
  const [overwrite, setOverwrite] = useState(false)
  // A folder destination always ends with `/`; the API refuses a file/folder mismatch.
  const destination = folder && to !== '' && !to.endsWith('/') ? `${to}/` : to
  const blocked = destination === '' || destination === entry.path
  const queryClient = useQueryClient()
  const move = useMutation({
    mutationFn: () => api.volumeMove(volume, { from: entry.path, to: destination, overwrite }),
    onSuccess: onMoved,
    onError: (error) => {
      // A partial folder move moved some files; the retry should be allowed to replace them.
      if (error instanceof ApiError && error.code === 'move_partial') setOverwrite(true)
    },
    // A partial folder move (502) moved some files before it failed; refresh even on error.
    onSettled: () => {
      void queryClient.invalidateQueries({ queryKey: ['volume-files', volume] })
    },
  })
  return (
    <Dialog open onOpenChange={(open) => { if (!open) onClose() }} disablePointerDismissal>
      <DialogContent
        aria-labelledby={titleId}
        showCloseButton={false}
        className="sm:max-w-[min(30rem,calc(100vw-2rem))] gap-0 p-0"
      >
        <DialogHeader className="px-5 pt-5">
          <DialogTitle id={titleId} className="text-lg font-semibold break-all">Move “{leaf(entry.path)}”</DialogTitle>
        </DialogHeader>
        <form
          onSubmit={(event) => {
            event.preventDefault()
            if (!blocked && !move.isPending) move.mutate()
          }}
        >
          <div className="space-y-3 px-5 py-4 text-sm">
            <p className="text-text-dim break-all">{volume}/{entry.path}</p>
            <div className="space-y-1.5">
              <Label htmlFor={inputId}>Destination</Label>
              <Input
                id={inputId}
                autoFocus
                value={to}
                onChange={(event) => {
                  setTo(event.target.value)
                  move.reset()
                }}
                placeholder={folder ? 'archive/raw/' : 'renamed.csv'}
                aria-invalid={blocked && to !== entry.path ? true : undefined}
              />
              <p className="text-xs text-text-mute">
                {folder
                  ? 'A folder path ends with "/". Every file inside moves with it, the originals are deleted, and one move holds at most 200 files.'
                  : 'The full path from the volume root.'}
              </p>
            </div>
            <label className="flex items-center gap-2 text-sm">
              <input
                type="checkbox"
                className="accent-accent"
                checked={overwrite}
                onChange={(event) => {
                  setOverwrite(event.target.checked)
                  move.reset()
                }}
              />
              Replace existing files
            </label>
            {move.isError && <ErrorBox error={move.error} message={moveErrorMessage(move.error, volume)} />}
          </div>
          <DialogFooter className="flex-wrap items-center border-t border-border px-5 py-3">
            <Button type="button" variant="raised" onClick={onClose}>Cancel</Button>
            <Button type="submit" disabled={blocked || move.isPending}>
              {move.isPending ? 'Moving…' : 'Move'}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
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

/**
 * What the preview can show, by the lower-cased extension: the gateway's inline allowlist
 * (`served_type` in `nova/backend/src/volume_files.rs`). Anything else is only downloaded.
 */
type PreviewKind = 'text' | 'csv' | 'json' | 'image'

function previewKind(path: string): PreviewKind | null {
  const dot = path.lastIndexOf('.')
  const ext = dot > path.lastIndexOf('/') ? path.slice(dot + 1).toLowerCase() : ''
  if (ext === 'txt' || ext === 'log' || ext === 'md') return 'text'
  if (ext === 'csv') return 'csv'
  if (ext === 'json') return 'json'
  if (ext === 'png' || ext === 'jpg' || ext === 'jpeg' || ext === 'gif' || ext === 'webp') return 'image'
  return null
}

/** The largest text file the preview reads; a bigger one says so and offers the download. */
const PREVIEW_MAX_BYTES = 1024 * 1024
/** The rows and lines the preview shows. */
const PREVIEW_ROWS = 50
const PREVIEW_LINES = 200

/** One CSV line as fields: commas split, double quotes group, `""` is one quote. */
function csvFields(line: string): string[] {
  const out: string[] = []
  let field = ''
  let quoted = false
  for (let i = 0; i < line.length; i++) {
    const c = line[i]
    if (quoted) {
      if (c === '"' && line[i + 1] === '"') { field += '"'; i++ }
      else if (c === '"') quoted = false
      else field += c
    } else if (c === '"') quoted = true
    else if (c === ',') { out.push(field); field = '' }
    else field += c
  }
  out.push(field)
  return out
}

/** The preview of one file: an image as itself, text as lines, CSV as a table, JSON indented. */
function PreviewDialog({ volume, entry, onClose }: { volume: string; entry: VolumeEntry; onClose: () => void }) {
  const titleId = useId()
  const kind = previewKind(entry.path)
  const tooLarge = kind !== 'image' && entry.size > PREVIEW_MAX_BYTES
  const text = useQuery({
    queryKey: ['volume-preview', volume, entry.path],
    queryFn: () => api.volumeText(volume, entry.path),
    enabled: kind !== 'image' && !tooLarge,
    retry: false,
  })
  const shown = useMemo(() => {
    if (!text.data) return null
    if (kind === 'json') {
      try {
        return JSON.stringify(JSON.parse(text.data), null, 2).split('\n').slice(0, PREVIEW_LINES).join('\n')
      } catch {
        return text.data.split('\n').slice(0, PREVIEW_LINES).join('\n')
      }
    }
    return text.data.split('\n').slice(0, PREVIEW_LINES).join('\n')
  }, [text.data, kind])
  const rows = useMemo(
    () => (kind === 'csv' && text.data ? text.data.split(/\r?\n/).filter((l) => l !== '').slice(0, PREVIEW_ROWS + 1).map(csvFields) : []),
    [text.data, kind],
  )
  const href = volumeFileUrl(volume, entry.path)
  return (
    <Dialog open onOpenChange={(open) => { if (!open) onClose() }}>
      <DialogContent aria-labelledby={titleId} showCloseButton={false} className="sm:max-w-[min(56rem,calc(100vw-2rem))] gap-0 p-0">
        <div className="flex max-h-[85vh] flex-col">
          <DialogHeader className="px-5 pt-5">
            <DialogTitle id={titleId} className="text-lg font-semibold break-all">{leaf(entry.path)}</DialogTitle>
            <p className="text-xs text-text-mute">
              {formatBytes(entry.size)}
              {entry.lastModified ? ` · ${formatTime(entry.lastModified)}` : ''}
            </p>
          </DialogHeader>
          <div className="min-h-0 overflow-auto px-5 py-4 text-sm">
            {kind === 'image' && <img src={href} alt={leaf(entry.path)} className="max-h-[60vh] max-w-full" />}
            {tooLarge && (
              <p className="text-text-dim">
                This file is larger than {formatBytes(PREVIEW_MAX_BYTES)}, too large to preview. Download it instead.
              </p>
            )}
            {text.isLoading && <p className="text-text-mute">Loading…</p>}
            {text.isError && <ErrorBox error={text.error} />}
            {kind === 'csv' && rows.length > 0 && (
              <table className="w-full text-xs">
                <caption className="sr-only">The first {PREVIEW_ROWS} rows of {leaf(entry.path)}.</caption>
                <thead>
                  <tr>{rows[0].map((cell, i) => <th key={i} scope="col" className="px-2 py-1.5 text-left font-medium text-text-dim">{cell}</th>)}</tr>
                </thead>
                <tbody>
                  {rows.slice(1).map((row, r) => (
                    <tr key={r}>{row.map((cell, i) => <td key={i} className="border-t border-border px-2 py-1 font-mono">{cell}</td>)}</tr>
                  ))}
                </tbody>
              </table>
            )}
            {kind !== 'csv' && kind !== 'image' && shown !== null && (
              <pre className="whitespace-pre-wrap break-all font-mono text-xs" data-testid="volume-preview-text">{shown}</pre>
            )}
          </div>
          <DialogFooter className="flex-wrap items-center border-t border-border px-5 py-3">
            <a href={href} download={leaf(entry.path)} className="text-sm text-text-dim hover:text-text">Download</a>
            <Button type="button" variant="raised" onClick={onClose}>Close</Button>
          </DialogFooter>
        </div>
      </DialogContent>
    </Dialog>
  )
}
