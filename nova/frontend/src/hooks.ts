// Hooks more than one screen uses. A read that many pages share has its query key here, once.

import { useQuery } from '@tanstack/react-query'
import { useEffect, useRef, useState } from 'react'
import { api } from './api'

/** The signed-in person (`GET /api/me`): one query key for every page and component. */
export function useMe() {
  return useQuery({ queryKey: ['me'], queryFn: api.me })
}

/** A value typed into a box, applied once the person stops typing for `ms` milliseconds. */
export function useDebounced<T>(value: T, ms: number): T {
  const [debounced, setDebounced] = useState(value)
  useEffect(() => {
    const timer = setTimeout(() => setDebounced(value), ms)
    return () => clearTimeout(timer)
  }, [value, ms])
  return debounced
}

/**
 * The first menu item takes focus when a menu opens by pointer (stardelt/stardelt#2866).
 * A keyboard open already focused an item, so leave that one where it is.
 */
export function useMenuFirstItemFocus<T extends HTMLElement>() {
  const ref = useRef<T>(null)
  const onOpenChange = (open: boolean) => {
    if (!open) return
    requestAnimationFrame(() => {
      const el = ref.current
      if (el && !el.querySelector('[role="menuitem"]:focus')) {
        el.querySelector<HTMLElement>('[role="menuitem"]')?.focus()
      }
    })
  }
  return { ref, onOpenChange }
}
