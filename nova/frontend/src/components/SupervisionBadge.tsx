import { Badge } from '@/components/ui/badge'
import { cn } from 'cn'

/** The three write-governance tiers a catalog declares (#4225). */
export type Supervision = 'sandbox' | 'curated' | 'production'

export type SupervisionTier = {
  value: Supervision
  label: string
  description: string
  tone: string
}

export const SUPERVISION_TIERS: SupervisionTier[] = [
  {
    value: 'sandbox',
    label: 'Sandbox',
    description: 'Direct writes and destructive statements are allowed.',
    tone: 'border-border bg-bg-soft text-text-dim',
  },
  {
    value: 'curated',
    label: 'Curated',
    description: 'Pipelines and agents default to proposals.',
    tone: 'border-warn/40 bg-warn/10 text-warn',
  },
  {
    value: 'production',
    label: 'Production',
    description:
      'Destructive or schema-breaking changes need a proposal approved by an administrator or the catalog owner.',
    tone: 'border-bad/40 bg-bad/10 text-bad',
  },
]

/** The tier for an API value, or `undefined` for an unknown or absent one. */
export function supervisionTier(value?: string | null): SupervisionTier | undefined {
  const tier = value?.trim().toLowerCase()
  if (!tier) return undefined
  return SUPERVISION_TIERS.find((candidate) => candidate.value === tier)
}

/**
 * The catalog's supervision tier as a badge. An unknown or absent value renders nothing, so
 * an older API answer does not gain a guessed marker.
 */
export default function SupervisionBadge({
  supervision,
  className,
}: {
  supervision?: string | null
  className?: string
}) {
  const tier = supervisionTier(supervision)
  if (!tier) return null
  return (
    <Badge
      variant="outline"
      className={cn(tier.tone, 'max-w-full whitespace-normal break-words', className)}
      title={`Supervision: ${tier.description}`}
    >
      {tier.label}
    </Badge>
  )
}
