// Build-time Markdown → HTML (Node only; imported by vite.config.ts, never by the browser).
// The same pipeline a client would run — react-markdown, remark-gfm, rehype-slug, highlight.js —
// rendered once to static markup, so opening a doc costs an innerHTML, not a parse, and the
// browser bundle carries none of it.
import { createElement as h, type ReactNode } from 'react'
import { renderToStaticMarkup } from 'react-dom/server'
import Markdown, { type Components } from 'react-markdown'
import remarkGfm from 'remark-gfm'
import rehypeSlug from 'rehype-slug'
import hljs from 'highlight.js/lib/core'
import go from 'highlight.js/lib/languages/go'
import bash from 'highlight.js/lib/languages/bash'
import protobuf from 'highlight.js/lib/languages/protobuf'
import python from 'highlight.js/lib/languages/python'

// Only the languages the content uses; `text` fences (byte layouts) stay plain.
hljs.registerLanguage('go', go)
hljs.registerLanguage('bash', bash)
hljs.registerLanguage('protobuf', protobuf)
hljs.registerLanguage('python', python)

const EXTERNAL = /^[a-z][a-z0-9+.-]*:/i

function Code({ className, children }: { className?: string; children?: ReactNode }) {
  const lang = className?.match(/language-(\w+)/)?.[1]
  if (!lang || !hljs.getLanguage(lang)) return h('code', { className }, children)
  // highlight.js escapes the source; what it returns is spans only.
  const html = hljs.highlight(String(children).replace(/\n$/, ''), { language: lang }).value
  return h('code', { className: `${className} hljs`, dangerouslySetInnerHTML: { __html: html } })
}

/** `links` maps each raw relative href to its in-app URL (resolved and checked by the caller). */
export function toHtml(md: string, links: Record<string, string>): string {
  const components: Components = {
    a: ({ href = '', node: _, ...p }) => {
      // Every in-repo link was resolved (and checked) by the caller; anything else is a link the
      // regex extraction missed, and would ship broken.
      if (!(href in links) && !EXTERNAL.test(href) && !href.startsWith('#')) throw new Error(`unresolved link "${href}"`)
      const to = links[href] ?? href
      return EXTERNAL.test(to) ? h('a', { ...p, href: to, target: '_blank', rel: 'noreferrer' }) : h('a', { ...p, href: to })
    },
    code: ({ className, children }) => h(Code, { className }, children),
    // Registries and benchmark tables are wider than the measure: they keep their width and scroll.
    table: ({ node: _, ...p }) => h('div', { className: 'typeset-scroll scroll-thin' }, h('table', p)),
  }
  return renderToStaticMarkup(h(Markdown, { remarkPlugins: [remarkGfm], rehypePlugins: [rehypeSlug], components }, md))
}

/** Every id in rendered markup, for anchor checks. */
export const idsOf = (html: string) => new Set([...html.matchAll(/\sid="([^"]+)"/g)].map(m => m[1]))
