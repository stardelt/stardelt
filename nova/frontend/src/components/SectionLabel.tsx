import type { ComponentPropsWithoutRef } from 'react'
import { cn } from 'cn'

export type SectionLabelAs = 'div' | 'h2' | 'h3' | 'legend' | 'span'

export type SectionLabelProps<T extends SectionLabelAs = 'div'> = {
  as?: T
} & ComponentPropsWithoutRef<T>

/**
 * Semantic uppercase eyebrow/section label (#4280), replacing legacy `.label`
 * on non-form elements (form controls use shadcn `<Label>`).
 */
export default function SectionLabel<T extends SectionLabelAs = 'div'>({
  as,
  className,
  ...props
}: SectionLabelProps<T>) {
  const Tag = (as ?? 'div') as SectionLabelAs
  return (
    <Tag
      className={cn('text-[11px] font-medium uppercase tracking-widest text-text-mute', className)}
      {...(props as ComponentPropsWithoutRef<'div'>)}
    />
  )
}
