import { groups, type Group, type Regime } from 'virtual:ethp2p/manifest'
import { memo, useState, type KeyboardEvent } from 'react'
import { Dot, STATUS_LABEL, Ticks, type Rollup } from './bits'
import { preload } from './docs'
import { href } from './router'

/** ● all shipped · ○ all proposals · ◐ both. */
const rollup = (g: Group): Rollup => {
  const shipped = g.leaves.filter(l => l.status === 'shipped').length
  return shipped === g.leaves.length ? 'shipped' : shipped === 0 ? 'proposal' : 'mixed'
}

/** A group whose leaves all belong to one regime dims with them under the other's spotlight. */
const onlyRegime = (g: Group): Regime | undefined => {
  const r = g.leaves[0]?.regime
  return r !== 'dual' && g.leaves.every(l => l.regime === r) ? r : undefined
}

/** The regimes a reader can spotlight; the shared `dual` core stays lit under both. */
type Spotlight = Exclude<Regime, 'dual'>
const SPOTLIGHTS: Spotlight[] = ['classical', 'pqai']

// Memoised so a spotlight toggle is one attribute write on the stage, and CSS does the rest.
const GroupNode = memo(function GroupNode({ group, active }: { group: Group; active: string | null }) {
  return (
    <li className="tree-group" data-node="group" data-name={group.slug} data-only={onlyRegime(group)}>
      <div className="group-row">
        <Dot status={rollup(group)} />
        <span className="group-title">{group.title}</span>
        <span className="sr-only">{`, ${STATUS_LABEL[rollup(group)]}`}</span>
        <span className="group-count" data-count>{`[${group.count[0]}/${group.count[1]}]`}</span>
      </div>
      <ul className="tree-children">
        {group.leaves.map(l => (
          <li key={l.slug} className="tree-leaf" data-node="leaf" data-status={l.status} data-regime={l.regime}>
            <a
              href={href(l.url)}
              data-leaf={l.url}
              className="leaf-row"
              aria-current={l.url === active ? 'page' : undefined}
              onPointerEnter={() => preload(l.id)}
              onFocus={() => preload(l.id)}
            >
              <Dot status={l.status} />
              <span className="leaf-title">
                <Ticks text={l.title} />
              </span>
              {l.regime === 'pqai' && (
                <span className="regime-mark" aria-hidden>
                  pqai
                </span>
              )}
              <span className="sr-only">{`, ${STATUS_LABEL[l.status]}${l.regime === 'pqai' ? ', Post-Quantum & AI' : ''}`}</span>
            </a>
          </li>
        ))}
      </ul>
    </li>
  )
})

/** ↑/↓ or j/k move between visible leaves; Enter opens (native link activation). */
export function moveFocus(root: ParentNode, dir: 1 | -1) {
  const leaves = [...root.querySelectorAll<HTMLAnchorElement>('a[data-leaf]')].filter(a => a.checkVisibility())
  if (!leaves.length) return
  const at = leaves.indexOf(document.activeElement as HTMLAnchorElement)
  const from = at >= 0 ? at : leaves.findIndex(a => a.getAttribute('aria-current') === 'page')
  const next = from < 0 ? (dir > 0 ? 0 : leaves.length - 1) : Math.min(leaves.length - 1, Math.max(0, from + dir))
  leaves[next].focus()
  leaves[next].scrollIntoView({ block: 'nearest' })
}

export function Tree({ active }: { active: string | null }) {
  const [spotlight, setSpotlight] = useState<Spotlight | null>(null)
  const onKeyDown = (e: KeyboardEvent<HTMLElement>) => {
    if (e.metaKey || e.ctrlKey || e.altKey) return
    const dir = e.key === 'ArrowDown' || e.key === 'j' ? 1 : e.key === 'ArrowUp' || e.key === 'k' ? -1 : 0
    if (!dir) return
    e.preventDefault()
    moveFocus(e.currentTarget, dir)
  }
  return (
    <nav className="stage" aria-label="ethp2p documentation" onKeyDown={onKeyDown} data-spotlight={spotlight ?? undefined}>
      <div className="stage-head">
        <a href={href('/')} className="wordmark" aria-label="ethp2p research program, home">
          ethp2p<span className="wordmark-tag">research program</span>
        </a>
        <div className="whisper">
          <p className="legend" aria-label="Legend">
            <span><Dot status="shipped" />shipped</span>
            <span><Dot status="proposal" />proposal</span>
          </p>
          <span className="whisper-tick" aria-hidden />
          <div className="spotlight" role="group" aria-label="Spotlight a regime">
            {SPOTLIGHTS.map(r => (
              <button
                key={r}
                type="button"
                className="spotlight-toggle"
                data-regime={r}
                aria-pressed={spotlight === r}
                title={spotlight === r ? 'Show every leaf' : `Spotlight ${r === 'pqai' ? 'Post-Quantum & AI' : 'Classical'} Ethereum`}
                onClick={() => setSpotlight(s => (s === r ? null : r))}
              >
                {r}
              </button>
            ))}
          </div>
        </div>
      </div>
      <div className="tree-cols">
        <ul className="tree tree-trunk">
          {groups.filter(g => g.side === 'trunk').map(g => <GroupNode key={g.slug} group={g} active={active} />)}
        </ul>
        <ul className="tree tree-aside">
          {groups.filter(g => g.side === 'aside').map(g => <GroupNode key={g.slug} group={g} active={active} />)}
        </ul>
      </div>
    </nav>
  )
}
