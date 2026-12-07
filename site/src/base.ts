// The deploy base, as pure functions so Node (vite.config.ts, e2e) and the browser share them.
// The app speaks clean paths ("/", "/broadcast/reed-solomon"); only URLs that leave the app
// (an <a href>, history entries, rendered doc links) carry the base ("/ethp2p/broadcast/…").

/** "/", or "/x/" / "/x/y/": leading and trailing slash, no doubles. */
export function normalizeBase(raw: string | undefined): string {
  const parts = (raw ?? '').split('/').filter(Boolean)
  return parts.length ? `/${parts.join('/')}/` : '/'
}

/** An app path ("/", "/a/b#x", "/a?q") under `base`. */
export function withBase(base: string, appPath: string): string {
  if (base === '/') return appPath
  const head = base.slice(0, -1)
  return appPath === '/' ? base : appPath.startsWith('/') ? head + appPath : base + appPath
}

/** The app path of a URL pathname, or null when it lies outside `base` ("/ethp2pfoo" is not
 *  under "/ethp2p/"). The bare base without its slash ("/ethp2p") is the landing. */
export function stripBase(base: string, pathname: string): string | null {
  if (base === '/') return pathname
  const head = base.slice(0, -1)
  if (pathname === head || pathname === base) return '/'
  return pathname.startsWith(base) ? pathname.slice(head.length) : null
}
