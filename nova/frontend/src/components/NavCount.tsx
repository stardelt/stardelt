/**
 * The number on a navigation row or tab (#3093): what waits for the person. The visible digits
 * are hidden from assistive technology, which reads the words instead ("2 waiting for you").
 */
export default function NavCount({ text, className = '' }: { text: string | null; className?: string }) {
  if (!text) return null
  return (
    <>
      <span aria-hidden="true" className={`ml-1.5 inline-flex min-w-5 justify-center rounded-full bg-accent/15 px-1.5 text-xs font-medium tabular-nums text-text ${className}`}>
        {text}
      </span>
      <span className="sr-only">{` (${text} waiting for you)`}</span>
    </>
  )
}
