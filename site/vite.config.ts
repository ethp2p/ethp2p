import { existsSync, readFileSync, readdirSync } from 'node:fs'
import { dirname, join, posix, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { defineConfig, type Plugin } from 'vite'
import react from '@vitejs/plugin-react'
import tailwind from '@tailwindcss/vite'
import { parse } from 'yaml'
import { LONG_FORM, TREE, type LeafDef } from './src/tree.ts'
import { hrefs, lintNote } from './src/lint.ts'
import { idsOf, toHtml } from './src/render.ts'
import { normalizeBase, withBase } from './src/base.ts'

// The repo root, whose specs/ is the only content. ETHP2P_ROOT points the build at another
// checkout's specs/ (a worktree, or a fixture) without copying anything.
const ROOT = process.env.ETHP2P_ROOT ? resolve(process.env.ETHP2P_ROOT) : resolve(dirname(fileURLToPath(import.meta.url)), '..')
// The deploy base: "/" locally, "/ethp2p/" on GitHub Pages (VITE_BASE). App URLs stay
// base-free everywhere (manifest, requires, anchor checks); only rendered doc links carry it.
const BASE = normalizeBase(process.env.VITE_BASE)
const MANIFEST = 'virtual:ethp2p/manifest'
const DOC = 'virtual:ethp2p/doc/'

// The tree, resolved: one note per leaf, each with a doc id ("broadcast/reed-solomon") that is
// also its app URL, and every source file mapped to that URL for links to resolve to.
type Page = LeafDef & { id: string; url: string }
const pages: Page[] = TREE.flatMap(g => g.leaves.map(l => ({ ...l, id: `${g.slug}/${l.slug}`, url: `/${g.slug}/${l.slug}` })))
const canonical = new Map(pages.map(p => [p.file, p.url]))

const fail = (msg: string): never => {
  throw new Error(`[ethp2p-content] ${msg}`)
}

type Doc = { title: string; html: string; requires: { title: string; url: string }[] }

function split(file: string): { meta: Record<string, unknown>; text: string; offset: number } {
  const path = join(ROOT, file)
  if (!existsSync(path)) fail(`${file} is on the tree but does not exist`)
  const raw = readFileSync(path, 'utf8')
  const m = raw.match(/^---\n([\s\S]*?)\n---\n([\s\S]*)$/)
  if (!m) return { meta: {}, text: raw, offset: 1 }
  return { meta: (parse(m[1]) ?? {}) as Record<string, unknown>, text: m[2], offset: m[1].split('\n').length + 3 }
}

const titleOf = (file: string) => split(file).text.match(/^# (.+)$/m)?.[1] ?? fail(`${file}: no "# " title`)

/** Maps a link written in `from` to its in-app URL, or explains why it can't. */
function resolveHref(from: string, href: string): { url: string } | { error: string } | null {
  if (/^[a-z][a-z0-9+.-]*:/i.test(href) || href.startsWith('#')) return null
  const [path, hash = ''] = href.split('#')
  const target = posix.normalize(posix.join(posix.dirname(from), decodeURI(path)))
  const url = canonical.get(target)
  return url ? { url: url + (hash ? `#${hash}` : '') } : { error: `${from}: link "${href}" → ${target}, which is not a note on the tree` }
}

function load(page: Page, errs: string[] = []): Doc & { hashes: string[] } {
  const { meta, text } = split(page.file)
  const h1 = text.match(/^# (.+)$/m)
  const md = text.replace(/^# .+\n/m, '')
  const title = h1?.[1] ?? fail(`${page.file}: no "# " title`)
  const links: Record<string, string> = {}
  const own: string[] = []
  for (const href of hrefs(md)) {
    if (href.startsWith('#')) own.push(href)
    const r = resolveHref(page.file, href)
    if (r && 'error' in r) {
      errs.push(r.error)
      links[href] = href // already reported; lets the remaining notes render and report too
    } else if (r) links[href] = r.url
  }
  const requires = ((meta.requires as string[] | null) ?? []).flatMap(req => {
    const r = resolveHref(page.file, req)
    if (!r || 'error' in r) {
      errs.push(`${page.file}: requires "${req}" is not a note on the tree`)
      return []
    }
    return [{ title: titleOf(posix.normalize(posix.join(posix.dirname(page.file), req))), url: r.url }]
  })
  const hashes = [...own, ...Object.values(links).filter(u => u.includes('#'))]
  const html = toHtml(md.trim(), Object.fromEntries(Object.entries(links).map(([k, u]) => [k, withBase(BASE, u)])))
  return { title, html, requires, hashes }
}

/** The build gate: the tree, the files, the editorial rules, every link and every anchor. */
function validate() {
  const errs: string[] = []
  // Zero orphans: every markdown file in a numbered specs/ folder is a numbered note on the tree.
  const specs = join(ROOT, 'specs')
  for (const d of readdirSync(specs).filter(d => /^\d+-/.test(d))) {
    for (const f of readdirSync(join(specs, d)).filter(f => f.endsWith('.md'))) {
      const file = `specs/${d}/${f}`
      if (!/^\d+-.*\.md$/.test(f)) errs.push(`${file}: notes are numbered (NN-name.md)`)
      else if (!canonical.has(file)) errs.push(`${file} is not on the tree (site/src/tree.ts)`)
    }
  }
  const files = pages.map(p => p.file)
  for (const f of files.filter((f, i) => files.indexOf(f) !== i)) errs.push(`${f} is on the tree twice`)
  for (const g of TREE) {
    const shipped = g.leaves.filter(l => l.status === 'shipped').length
    if (shipped !== g.count[0] || g.leaves.length !== g.count[1]) {
      errs.push(`${g.slug}: published [${g.count.join('/')}], leaves say [${shipped}/${g.leaves.length}]`)
    }
  }
  const docs = new Map<string, { page: Page; doc: Doc & { hashes: string[] } }>()
  for (const page of pages) {
    if (!existsSync(join(ROOT, page.file))) {
      errs.push(`${page.file} is on the tree but does not exist`)
      continue
    }
    const { meta, text, offset } = split(page.file)
    errs.push(...lintNote({ file: page.file, meta, body: text, offset, status: page.status, longForm: LONG_FORM.has(page.file) }))
    docs.set(page.url, { page, doc: load(page, errs) })
  }
  // Every #anchor against the ids its target actually renders.
  for (const { page, doc } of docs.values()) {
    for (const link of doc.hashes) {
      const [url, id] = link.split('#')
      const target = url ? docs.get(url) : docs.get(page.url)
      if (!target) errs.push(`${page.file}: link "${link}" has no target`)
      else if (!idsOf(target.doc.html).has(decodeURIComponent(id))) errs.push(`${page.file}: link "${link}" → no #${id} on ${target.page.file}`)
    }
  }
  if (errs.length) fail(`${errs.length} problem${errs.length > 1 ? 's' : ''} (rules: specs/AGENTS.md)\n  ${[...new Set(errs)].join('\n  ')}`)
}

function content(): Plugin {
  return {
    name: 'ethp2p-content',
    buildStart() {
      validate()
    },
    resolveId(id) {
      if (id === MANIFEST || id.startsWith(DOC)) return '\0' + id
    },
    load(id) {
      if (id === '\0' + MANIFEST) {
        const groups = TREE.map(g => ({
          slug: g.slug,
          title: g.title,
          side: g.side,
          count: g.count,
          leaves: g.leaves.map(l => ({ slug: l.slug, title: l.title, status: l.status, regime: l.regime, url: `/${g.slug}/${l.slug}`, id: `${g.slug}/${l.slug}` })),
        }))
        // One chunk per note: the landing page ships the tree, not every note's markup.
        const loaders = pages.map(p => `  ${JSON.stringify(p.id)}: () => import(${JSON.stringify(DOC + p.id)})`).join(',\n')
        return `export const groups = ${JSON.stringify(groups)}\nexport const loaders = {\n${loaders}\n}\n`
      }
      if (id.startsWith('\0' + DOC)) {
        const page = pages.find(p => p.id === id.slice(1 + DOC.length)) ?? fail(`no doc ${id}`)
        this.addWatchFile(join(ROOT, page.file))
        const errs: string[] = []
        const { hashes: _, ...doc } = load(page, errs)
        if (errs.length) fail(errs.join('\n'))
        return `export default ${JSON.stringify(doc)}`
      }
    },
  }
}

export default defineConfig({
  base: BASE,
  plugins: [content(), react(), tailwind()],
  build: { chunkSizeWarningLimit: 600 },
  // specs/ lives outside the site root.
  server: { fs: { allow: [ROOT] } },
})
