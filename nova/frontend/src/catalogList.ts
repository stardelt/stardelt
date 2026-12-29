import { useQuery } from '@tanstack/react-query'
import { api, type CatalogList } from './api'
import { recall, remember } from './catalogCache'

/**
 * The catalogs the person may browse (stardelt-nova#234). One query key, so a page that
 * also reads the list — the Catalog page has to tell "denied" from "one catalog" — shares
 * the answer instead of asking twice.
 *
 * The last answer is in the browser (stardelt-nova#644): the list shows at once and the
 * query refreshes it in the background. `enabled` lets a picker that is closed avoid the
 * request until it opens.
 */
export function useCatalogs({ enabled = true }: { enabled?: boolean } = {}) {
  return useQuery({
    queryKey: ['catalog', 'catalogs'],
    queryFn: async () => remember('catalogs', await api.catalogs()),
    placeholderData: () => recall<CatalogList>('catalogs'),
    staleTime: 300_000,
    enabled,
  })
}

/** The configured layer order, folding case-insensitive duplicates while keeping the first spelling. */
export function configuredLayers(layers: string[]): string[] {
  const seen = new Set<string>()
  return layers.filter((layer) => {
    const key = layer.toLowerCase()
    if (seen.has(key)) return false
    seen.add(key)
    return true
  })
}

/** The configured layer order (`NOVA_CATALOG_LAYERS`); empty when layers are off. */
export function useCatalogLayers(): string[] {
  return configuredLayers(useCatalogs().data?.layers ?? [])
}
