import { groups, type Group, type Leaf } from 'virtual:ethp2p/manifest'
import { useDeferredValue, useEffect, useLayoutEffect, useRef, useState, useSyncExternalStore } from 'react'
import { Reader } from './Reader'
import { moveFocus, Tree } from './Tree'
import { href, navigate, useLocation } from './router'
import { useTheme } from './theme'

type Shown = { group: Group; leaf: Leaf; hash: string }
/** Matches --split-ms in index.css. */
const SPLIT_MS = 420
/** The site's name: the wordmark plus its tagline, as the document title. */
const SITE = 'ethp2p research program'

const PHONE = '(max-width: 767.98px)'
const onPhoneChange = (l: () => void) => {
  const q = matchMedia(PHONE)
  q.addEventListener('change', l)
  return () => q.removeEventListener('change', l)
}
const isPhone = () => matchMedia(PHONE).matches

const byUrl = new Map<string, { group: Group; leaf: Leaf }>(groups.flatMap(g => g.leaves.map(l => [l.url, { group: g, leaf: l }] as const)))

function ThemeToggle() {
  const { theme, toggle } = useTheme()
  const next = theme === 'dark' ? 'light' : 'dark'
  return (
    <button type="button" className="theme-toggle" onClick={toggle} aria-label={`Switch to ${next} theme`} title={`Switch to ${next} theme`}>
      {theme === 'dark' ? (
        <svg viewBox="0 0 16 16" aria-hidden>
          <circle cx="8" cy="8" r="3" fill="none" stroke="currentColor" strokeWidth="1.25" />
          <path d="M8 1v2M8 13v2M1 8h2M13 8h2M3.05 3.05l1.4 1.4M11.55 11.55l1.4 1.4M3.05 12.95l1.4-1.4M11.55 4.45l1.4-1.4" stroke="currentColor" strokeWidth="1.25" />
        </svg>
      ) : (
        <svg viewBox="0 0 16 16" aria-hidden>
          <path d="M13.5 9.8A5.75 5.75 0 0 1 6.2 2.5a5.75 5.75 0 1 0 7.3 7.3z" fill="none" stroke="currentColor" strokeWidth="1.25" strokeLinejoin="round" />
        </svg>
      )}
    </button>
  )
}

export function App() {
  const loc = useLocation()
  const hit = byUrl.get(loc.path)
  const kind = loc.path === '/' ? 'landing' : hit ? 'leaf' : 'not-found'
  const open = kind !== 'landing'
  const phone = useSyncExternalStore(onPhoneChange, isPhone)

  // The reader renders from a deferred copy: the click paints the highlight and the split on
  // its own frame, and the doc follows. While the reader closes it keeps exactly what it showed
  // (leaf and anchor), so the pane slides shut over unchanged content; once the slide is over
  // it unmounts, so the next open never restyles a stale doc first.
  const shown = useDeferredValue(loc)
  const frozen = useRef<Shown | null>(null)
  const shownHit = byUrl.get(shown.path)
  if (open && shownHit) frozen.current = { ...shownHit, hash: shown.hash }
  const [lingering, setLingering] = useState(false)
  useEffect(() => {
    if (open) {
      setLingering(true)
      return
    }
    const t = setTimeout(() => {
      frozen.current = null
      setLingering(false)
    }, SPLIT_MS + 60)
    return () => clearTimeout(t)
  }, [open])
  const reader = open || lingering ? frozen.current : null

  const root = document.getElementById('root')!
  useEffect(() => {
    root.dataset.page = kind
    if (kind !== 'leaf') delete root.dataset.doc
    // Back into a leaf whose reader is still sliding shut: the note never left the DOM, so the
    // Reader's own effect won't run again; mark it rendered here. (A fresh note marks itself.)
    else if (hit && root.querySelector(`article[data-doc-id="${hit.leaf.id}"]`)) root.dataset.doc = hit.leaf.id
    document.title = hit ? `${hit.leaf.title.replaceAll('`', '')} — ${SITE}` : SITE
  }, [kind, hit, root])

  const treePane = useRef<HTMLDivElement>(null)
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape' && open) {
        e.preventDefault()
        navigate('/')
        return
      }
      // From an unfocused page (fresh load, deep link), j/k or ↑/↓ step into the tree, starting
      // from the open leaf when there is one.
      if (document.activeElement === document.body && treePane.current && /^(j|k|ArrowDown|ArrowUp)$/.test(e.key)) {
        e.preventDefault()
        moveFocus(treePane.current, e.key === 'j' || e.key === 'ArrowDown' ? 1 : -1)
      }
    }
    addEventListener('keydown', onKey)
    return () => removeEventListener('keydown', onKey)
  }, [open])

  // However the reader closes (Esc, ×, ← Tree, the wordmark, Back), focus never stays in the
  // hidden pane: it returns to the leaf that was open, so ↑/↓ continue from there.
  const lastLeaf = useRef<string | null>(null)
  if (hit) lastLeaf.current = hit.leaf.url
  useLayoutEffect(() => {
    const pane = treePane.current
    if (open || !pane || pane.contains(document.activeElement)) return
    pane.querySelector<HTMLElement>(`a[data-leaf="${lastLeaf.current}"]`)?.focus({ preventScroll: true })
  }, [open])

  // The open leaf stays in view: on a deep link, and when opening restacks the tree (two
  // columns → one) under the click. Only when it has left the visible band, and only the tree
  // pane scrolls (scrollIntoView would also nudge the overflow:hidden panes).
  const activeUrl = hit ? hit.leaf.url : null
  useLayoutEffect(() => {
    const pane = treePane.current
    const leaf = activeUrl ? pane?.querySelector(`a[data-leaf="${activeUrl}"]`) : null
    if (!pane || !leaf) return
    const r = leaf.getBoundingClientRect()
    const s = pane.getBoundingClientRect()
    if (r.top >= s.top + 24 && r.bottom <= s.bottom - 24) return
    pane.scrollTop += r.top - s.top - (s.height - r.height) / 2
  }, [activeUrl])

  return (
    <div className="app" data-open={open || undefined}>
      <div className="pane pane-tree" inert={open && phone}>
        <ThemeToggle />
        <div className="tree-scroll scroll-thin" ref={treePane}>
          <Tree active={activeUrl} />
        </div>
      </div>
      <div className="pane pane-reader" inert={!reader && !open} aria-hidden={!open || undefined}>
        {kind === 'not-found' ? (
          <div className="reader">
            <div className="doc typeset">
              <h1>Not here</h1>
              <p>
                No page at <code>{loc.path}</code>. Pick a leaf from the tree, or{' '}
                <a href={href('/')}>return to the start</a>.
              </p>
            </div>
          </div>
        ) : (
          reader && <Reader group={reader.group} leaf={reader.leaf} hash={reader.hash} />
        )}
      </div>
    </div>
  )
}
