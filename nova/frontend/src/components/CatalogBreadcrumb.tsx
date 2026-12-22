import Breadcrumb from './Breadcrumb'

/** The catalog page's URL: `?catalog=C` (stardelt-nova#585). */
function catalogHref(catalog: string): string {
  return `/catalog?${new URLSearchParams({ catalog }).toString()}`
}

/** The schema page's URL: `?catalog=C&ns=S`. */
function schemaHref(catalog: string, ns: string): string {
  return `/catalog?${new URLSearchParams({ catalog, ns }).toString()}`
}

/**
 * Where the person is: `catalog › schema › table`, only the parts that exist
 * (stardelt-nova#585). Every part except the last links to its level, so each level is one
 * click back; the last part is the page itself and carries `aria-current="page"`.
 */
export default function CatalogBreadcrumb({
  catalog,
  ns,
  tbl,
}: {
  catalog?: string | null
  ns?: string | null
  tbl?: string | null
}) {
  // A table only exists inside a schema, a schema inside a catalog.
  const items = [
    ...(catalog ? [{ label: catalog, to: catalogHref(catalog), mono: true }] : []),
    ...(catalog && ns ? [{ label: ns, to: schemaHref(catalog, ns), mono: true }] : []),
    ...(catalog && ns && tbl ? [{ label: tbl, mono: true }] : []),
  ]
  return <Breadcrumb items={items} />
}
