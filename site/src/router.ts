// A history-API router small enough to read in one go. The location is an external store, so
// the tree reads it urgently (the highlight paints on the click's frame) while the reader reads
// a deferred copy (markdown renders after, and a loading doc keeps the old one on screen).
// The app speaks clean paths ("/broadcast/reed-solomon"); the deploy base (VITE_BASE, e.g.
// "/ethp2p/" on GitHub Pages) is added only to what leaves the app: hrefs and history entries.
import { useSyncExternalStore } from 'react'
import { normalizeBase, stripBase, withBase } from './base'

export const BASE = normalizeBase(import.meta.env.BASE_URL)

const listeners = new Set<() => void>()
const emit = () => listeners.forEach(l => l())
addEventListener('popstate', emit)

const subscribe = (l: () => void) => {
  listeners.add(l)
  return () => listeners.delete(l)
}
const snapshot = () => location.pathname + location.search + location.hash

export type Loc = { path: string; params: URLSearchParams; hash: string; key: string }

const cache = new Map<string, Loc>()
function parse(key: string): Loc {
  let loc = cache.get(key)
  if (!loc) {
    const url = new URL(key, location.origin)
    // Outside the base there is no app page: keep the raw path, which matches no leaf.
    const path = stripBase(BASE, url.pathname) ?? url.pathname
    loc = { path: path.replace(/\/+$/, '') || '/', params: url.searchParams, hash: url.hash, key }
    cache.set(key, loc)
  }
  return loc
}

export const useLocation = (): Loc => parse(useSyncExternalStore(subscribe, snapshot))

/** The URL of an app path: under the base, with the pinned theme carried over, so a theme
 *  survives every in-app move. */
export function href(to: string): string {
  const url = new URL(withBase(BASE, to), location.origin)
  const theme = new URLSearchParams(location.search).get('theme')
  if (theme && !url.searchParams.has('theme')) url.searchParams.set('theme', theme)
  return url.pathname + url.search + url.hash
}

/** Moves to an app path. */
export function navigate(to: string, { replace = false } = {}) {
  const url = new URL(href(to), location.href)
  if (url.href === location.href) return
  history[replace ? 'replaceState' : 'pushState'](null, '', url)
  emit()
}

/** Same-origin <a> clicks under the base become in-app moves; modified clicks, new tabs and
 *  links elsewhere on the origin (a sibling Pages project) stay native. */
export function interceptLinks() {
  document.addEventListener('click', e => {
    if (e.defaultPrevented || e.button !== 0 || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return
    const a = (e.target as Element | null)?.closest?.('a[href]') as HTMLAnchorElement | null
    if (!a || a.target || a.hasAttribute('download') || a.origin !== location.origin) return
    const path = stripBase(BASE, a.pathname)
    if (path === null) return
    e.preventDefault()
    navigate(path + a.search + a.hash)
  })
}
