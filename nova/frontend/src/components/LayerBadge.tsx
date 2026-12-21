import { useCatalogLayers } from '../catalogList'

/**
 * The configured layer a catalog belongs to (stardelt-nova#109): the API sends the layer
 * as written and the configured list (`NOVA_CATALOG_LAYERS`). The badge renders every
 * value as text — React escapes it — never interpreted, and colours it by its position in
 * the configured list, never by its name.
 */

/** The badge tone for `index` in a configuration of `count` layers: first, last, else middle. */
export function layerTone(index: number, count: number): string {
  if (index === 0) return 'border-info/40 bg-info/10 text-info'
  if (index === count - 1) return 'border-ok/40 bg-ok/10 text-ok'
  return 'border-accent/40 bg-accent/10 text-accent'
}

export default function LayerBadge({ layer, className }: { layer?: string | null; className?: string }) {
  const layers = useCatalogLayers()
  const value = layer?.trim()
  if (!value) return null
  const index = layers.findIndex((item) => item.toLowerCase() === value.toLowerCase())
  return (
    <span
      className={[
        'badge max-w-full break-words',
        index >= 0 ? layerTone(index, layers.length) : 'border-border bg-bg-soft text-text-dim',
        className,
      ].filter(Boolean).join(' ')}
    >
      {value}
    </span>
  )
}
