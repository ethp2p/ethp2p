// Theme = `?theme=` when present, else the last choice made with the toggle, else the OS.
// index.html applies the same rule before first paint, so there is no flash of the wrong theme.
import { useEffect, useSyncExternalStore } from 'react'
import { navigate, useLocation } from './router'

export type Theme = 'light' | 'dark'
const KEY = 'ethp2p-theme'
const DARK = '(prefers-color-scheme: dark)'

const isTheme = (v: unknown): v is Theme => v === 'light' || v === 'dark'
const subscribe = (l: () => void) => {
  const q = matchMedia(DARK)
  q.addEventListener('change', l)
  return () => q.removeEventListener('change', l)
}
const system = (): Theme => (matchMedia(DARK).matches ? 'dark' : 'light')
const stored = (): Theme | null => {
  try {
    const v = localStorage.getItem(KEY)
    return isTheme(v) ? v : null
  } catch {
    return null
  }
}

export function useTheme() {
  const { params, path, hash } = useLocation()
  const os = useSyncExternalStore(subscribe, system)
  const param = params.get('theme')
  const theme: Theme = isTheme(param) ? param : (stored() ?? os)
  useEffect(() => {
    document.documentElement.dataset.theme = theme
  }, [theme])
  return {
    theme,
    toggle() {
      const next: Theme = theme === 'dark' ? 'light' : 'dark'
      try {
        localStorage.setItem(KEY, next)
      } catch {
        /* private mode: the URL still pins it */
      }
      const p = new URLSearchParams(params)
      p.set('theme', next)
      navigate(`${path}?${p}${hash}`, { replace: true })
    },
  }
}
