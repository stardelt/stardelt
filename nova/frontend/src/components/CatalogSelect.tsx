import { useSearchParams } from 'react-router-dom'
import { type Catalog } from '../api'
import { useCatalogs } from '../catalogList'
import { Select, SelectContent, SelectGroup, SelectItem, SelectLabel, SelectTrigger, SelectValue } from './ui/select'

export { useCatalogs } from '../catalogList'

/** One `<optgroup>` of the switcher; `key` is stable and `label` is what a person reads. */
type CatalogGroup = { key: string; label: string; catalogs: Catalog[] }

/**
 * The configured layers as groups (stardelt-nova#109), or `null` when no catalog matches
 * one: a flat list is what the switcher showed before layers existed, and a group header
 * with nothing to group would only add noise. The API sends the catalogs already ordered
 * by the configured layer order, then alphabetically; this keeps that order inside each
 * group and in `Other`, which holds every catalog whose layer is not configured.
 *
 * A layer value the API never sends is not invented as a group label: the catalog stays
 * in the API's order under `Other`.
 */
function catalogGroups(catalogs: Catalog[], layers: string[]): CatalogGroup[] | null {
  const unique: string[] = []
  const seen = new Set<string>()
  for (const layer of layers) {
    const key = layer.toLowerCase()
    if (seen.has(key)) continue
    seen.add(key)
    unique.push(layer)
  }
  const buckets = new Map(unique.map((layer) => [layer.toLowerCase(), [] as Catalog[]]))
  const other: Catalog[] = []
  for (const catalog of catalogs) {
    const layer = catalog.layer?.trim().toLowerCase()
    const bucket = layer ? buckets.get(layer) : undefined
    if (bucket) bucket.push(catalog)
    else other.push(catalog)
  }
  const groups: CatalogGroup[] = unique
    .map((layer) => ({
      key: `layer:${layer.toLowerCase()}`,
      label: layer,
      catalogs: buckets.get(layer.toLowerCase()) ?? [],
    }))
    .filter((group) => group.catalogs.length > 0)
  if (groups.length === 0) return null
  if (other.length > 0) groups.push({ key: 'group:other', label: 'Other', catalogs: other })
  return groups
}

/**
 * The catalog switcher: a menu naming the catalogs the API says the person
 * may browse. A catalog they may not browse never reaches the list, and Nova does not
 * re-implement that rule (design/multitenant-catalogs.md §5.4).
 *
 * With configured layers (stardelt-nova#109) the options are grouped by the API's layer
 * list then `Other`; without a match anywhere the select stays one flat list.
 *
 * The choice lives in the URL (`?catalog=`), so the table list, the table detail, a
 * reload and a pasted link all agree on it, and Back returns to the previous catalog.
 * With one catalog — a single-warehouse install — there is nothing to choose
 * and the component renders nothing at all, exactly as the page looked before.
 *
 * Changing the catalog drops `ns`/`tbl`: a table name belongs to the catalog it was
 * chosen in, so the new catalog starts on its own list instead of inheriting a stale one.
 */
export default function CatalogSelect({ className }: { className?: string }) {
  const [params, setParams] = useSearchParams()
  const catalogs = useCatalogs()
  const list = catalogs.data?.catalogs ?? []
  const names = list.map((catalog) => catalog.name)
  if (names.length < 2) return null

  const wanted = params.get('catalog')
  const fallback = catalogs.data?.default
  const value = wanted && names.includes(wanted)
    ? wanted
    : fallback && names.includes(fallback)
      ? fallback
      : names[0]

  function choose(name: string) {
    const next = new URLSearchParams(params)
    next.set('catalog', name)
    next.delete('ns')
    next.delete('tbl')
    setParams(next)
  }

  const groups = catalogGroups(list, catalogs.data?.layers ?? [])

  return (
    <Select value={value} onValueChange={(next) => choose(next as string)}>
      <SelectTrigger aria-label="Catalog" size="sm" className={className}>
        <SelectValue />
      </SelectTrigger>
      <SelectContent>
        {groups
          ? groups.map((group) => (
            <SelectGroup key={group.key}>
              <SelectLabel>{group.label}</SelectLabel>
              {group.catalogs.map((catalog) => (
                <SelectItem key={catalog.name} value={catalog.name}>{catalog.name}</SelectItem>
              ))}
            </SelectGroup>
          ))
          : list.map((catalog) => (
            <SelectItem key={catalog.name} value={catalog.name}>{catalog.name}</SelectItem>
          ))}
      </SelectContent>
    </Select>
  )
}
