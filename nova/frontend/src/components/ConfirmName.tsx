import { useMe } from '../hooks'
import { useId, useState, type ReactNode } from 'react'

/** On a prod stage, a destructive dialog asks for the object's name (internal#106 decision 9). */
export function useConfirmName(name: string) {
  const me = useMe()
  const needed = me.data?.stage_kind === 'prod'
  const [typed, setTyped] = useState('')
  return { needed, ok: !needed || typed.trim() === name, typed, setTyped }
}

export function ConfirmNameField({ name, typed, setTyped, label }: {
  name: string
  typed: string
  setTyped: (v: string) => void
  label?: ReactNode
}) {
  const id = useId()
  return (
    <div className="mt-3">
      <label htmlFor={id} className="block text-sm text-text-dim">
        {label ?? (
          <>This is <strong>production</strong>. Type <span className="font-mono text-text">{name}</span> to confirm.</>
        )}
      </label>
      <input id={id} className="input mt-1 w-full font-mono" autoComplete="off" spellCheck={false}
        value={typed} onChange={(e) => setTyped(e.target.value)} />
    </div>
  )
}
