import { Badge } from '@/components/ui/badge'

/**
 * The external marker a `Catalog` carries (#71): an external catalog reads a remote Iceberg
 * REST catalog and is read-only in v1, even for administrators. The optional source
 * environment is declared by the `Catalog` resource, never a connection URI or secret.
 */
export default function ExternalBadge({
  external,
  className,
}: {
  external?: { readOnly?: boolean; environment?: string | null } | null
  className?: string
}) {
  if (!external) return null
  const environment = external.environment?.trim()
  return (
    <Badge
      variant="outline"
      className={[
        'h-auto max-w-full whitespace-normal break-words text-text-dim',
        className,
      ]
        .filter(Boolean)
        .join(' ')}
      title="An external catalog is read-only, even for administrators"
    >
      External
      {environment ? <span className="text-text-mute">· {environment}</span> : null}
    </Badge>
  )
}
