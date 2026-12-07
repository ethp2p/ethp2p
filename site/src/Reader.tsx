import type { Group, Leaf } from 'virtual:ethp2p/manifest'
import { Suspense, use, useLayoutEffect, useRef } from 'react'
import { Dot, STATUS_LABEL, Ticks } from './bits'
import { docPromise } from './docs'
import { href } from './router'

function DocView({ id, hash }: { id: string; hash: string }) {
  const doc = use(docPromise(id))
  const shown = useRef<string | null>(null)
  const article = useRef<HTMLElement>(null)
  // The scroller is an ancestor, whose ref is not attached yet when this effect first runs.
  useLayoutEffect(() => {
    const el = article.current?.closest<HTMLElement>('[data-reader]')
    if (!el) return
    const target = hash ? document.getElementById(decodeURIComponent(hash.slice(1))) : null
    if (target && el.contains(target)) target.scrollIntoView({ block: 'start' })
    else if (shown.current !== id) el.scrollTop = 0
    shown.current = id
    document.getElementById('root')!.dataset.doc = id
  }, [id, hash])
  return (
    <article className="typeset doc" data-doc-id={id} ref={article}>
      <h1>
        <Ticks text={doc.title} />
      </h1>
      {doc.requires.length > 0 && (
        <p className="builds-on">
          Builds on{' '}
          {doc.requires.map((r, i) => (
            <span key={r.url}>
              {i > 0 && ', '}
              <a href={href(r.url)}>
                <Ticks text={r.title} />
              </a>
            </span>
          ))}
        </p>
      )}
      <div className="doc-body" dangerouslySetInnerHTML={{ __html: doc.html }} />
    </article>
  )
}

/** One note per leaf: a breadcrumb with the leaf's status, the note, and a way back. */
export function Reader({ group, leaf, hash }: { group: Group; leaf: Leaf; hash: string }) {
  return (
    <div className="reader scroll-thin" data-reader>
      <header className="strip">
        <div className="strip-row">
          <a href={href('/')} className="back" data-close aria-label="Back to the tree">
            <span aria-hidden>←</span> Tree
          </a>
          <p className="crumb">
            <span className="crumb-group">{group.title}</span>
            <span className="crumb-sep" aria-hidden>/</span>
            <span className="crumb-status" data-status={leaf.status} data-regime={leaf.regime} title={STATUS_LABEL[leaf.status]}>
              <Dot status={leaf.status} />
              <span className="sr-only">{STATUS_LABEL[leaf.status]}:</span>
            </span>
            <span className="crumb-leaf">
              <Ticks text={leaf.title} />
            </span>
          </p>
          <a href={href('/')} className="close" data-close aria-label="Close (Esc)" title="Close (Esc)">
            <svg viewBox="0 0 12 12" aria-hidden>
              <path d="M2 2l8 8M10 2l-8 8" stroke="currentColor" strokeWidth="1.25" />
            </svg>
          </a>
        </div>
      </header>
      <Suspense fallback={<div className="doc doc-pending" aria-busy />}>
        <DocView id={leaf.id} hash={hash} />
      </Suspense>
    </div>
  )
}
