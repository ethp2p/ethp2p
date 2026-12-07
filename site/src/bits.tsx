import type { Status } from 'virtual:ethp2p/manifest'
import { Fragment } from 'react'

/** A leaf is shipped or a proposal; a group that holds both rolls up to `mixed`. */
export type Rollup = Status | 'mixed'

/** ● shipped · ○ proposal · ◐ mixed (groups only), drawn rather than typed so every face renders it the same. */
export function Dot({ status }: { status: Rollup }) {
  return (
    <svg className="dot" data-status={status} viewBox="0 0 7 7" aria-hidden>
      {status === 'shipped' && <circle cx="3.5" cy="3.5" r="3.5" fill="currentColor" />}
      {status !== 'shipped' && <circle cx="3.5" cy="3.5" r="3" fill="none" stroke="currentColor" strokeWidth="1" />}
      {status === 'mixed' && <path d="M3.5 0a3.5 3.5 0 0 0 0 7z" fill="currentColor" />}
    </svg>
  )
}

export const STATUS_LABEL: Record<Rollup, string> = { shipped: 'shipped', proposal: 'proposal', mixed: 'shipped and proposals' }

/** Renders `backticked` spans of a plain title as code. */
export function Ticks({ text }: { text: string }) {
  return (
    <>
      {text.split('`').map((part, i) => (i % 2 ? <code key={i}>{part}</code> : <Fragment key={i}>{part}</Fragment>))}
    </>
  )
}
