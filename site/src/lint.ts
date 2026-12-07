// The editorial gate (Node only; imported by vite.config.ts and e2e/lint.mjs, never by the
// browser). Pure string checks over one note, returning every violation as `file:line: why`, so a
// build reports all of them at once. The rules are specs/AGENTS.md's, mechanised: no RFC 2119
// keywords or em-dashes in prose, no pasted Go type declarations, the two-status model, the
// proposal banner, the protocol-pure section anatomy, the length and paragraph caps, the 62-column
// fence width, and the quarantine that keeps Go tooling and project archaeology below
// `## Implementation notes`. Links and anchors need the whole site, so vite.config.ts checks those
// with `hrefs` below.
import type { Status } from './tree.ts'

export const PROPOSAL_BANNER = '> **Proposal: not implemented.**'
/** Hard caps on body lines (front matter excluded), per specs/AGENTS.md; waived for long form. */
export const CAP: Record<Status, number> = { shipped: 110, proposal: 80 }
/** Hard cap on characters in a single prose paragraph (joined consecutive prose lines). */
export const MAX_PARA_CHARS = 350
export const STATUSES: readonly Status[] = ['shipped', 'proposal']

/** The protocol-pure anatomy: every `## ` heading of a note, in exactly this order. */
export const IMPLEMENTATION = 'Implementation notes'
type Section = { name: string; optional?: true }
export const ANATOMY: Record<Status, Section[]> = {
  shipped: [{ name: 'Motivation' }, { name: 'Technical details' }, { name: 'Limits & caveats' }, { name: 'Upcoming work', optional: true }, { name: IMPLEMENTATION }],
  proposal: [{ name: 'Motivation' }, { name: 'Technical details' }, { name: 'Limits & caveats', optional: true }, { name: 'Upcoming work' }, { name: IMPLEMENTATION }],
}
const anatomyText = (s: Status) => ANATOMY[s].map(x => (x.optional ? `(${x.name})` : x.name)).join(' → ')

/** Above `## Implementation notes` a note speaks protocol: no Go libraries, toolchain or source
 *  files, and no project archaeology. Not applied to specs/07-benchmarks/, whose subject is the
 *  simulation harness. Link destinations are not text and are never checked. */
export const QUARANTINE: [RegExp, string][] = [
  [/\bquic-go\b/, 'Go library'],
  [/\bgo-libp2p(?:-pubsub)?\b/, 'Go library'],
  [/\btesting\/synctest\b/, 'Go toolchain'],
  [/\bcrypto\/subtle\b/, 'Go toolchain'],
  [/\bGo\s+1\.\d+/, 'Go toolchain'],
  [/\b[a-z0-9_]+\.go\b/, 'Go source file'],
  [/\bbake-off\b/i, 'project archaeology'],
  [/\bsimnet\b/i, 'project archaeology'],
]
export const QUARANTINE_FREE = (file: string) => file.startsWith('specs/07-benchmarks/')

/** The widest fenced line: 62 monospace columns at 12px sit inside the 64ch reading column. */
export const MAX_FENCE_COLS = 62
/** Rendered monospace columns: code points, tabs expanded to the next stop of 8 (`tab-size`). */
export function columns(line: string): number {
  let n = 0
  for (const ch of line) n = ch === '\t' ? n + 8 - (n % 8) : n + 1
  return n
}

const FENCE = /^ {0,3}(?:[-*+] |\d+[.)] )?\s*(`{3,}|~{3,})(.*)$/
const RFC2119 = /(?<![\w-])(MUST|SHOULD|SHALL|MAY)(?: NOT)?(?![\w-])/g
const GO_TYPE = /^\s*type\s+[A-Za-z_]\w*(?:\[[^\]\n]*\])?\s+(struct|interface)\s*\{/m
const GO_TYPE_GROUP = /^\s*type\s*\(\s*\n(?:[^\n]*\n)*?\s*[A-Za-z_]\w*(?:\[[^\]\n]*\])?\s+(struct|interface)\s*\{/m
const JARGON = /\b(?:crypto-agile|agile identity)\b/i

export type Fence = { line: number; info: string; text: string }

/** Splits markdown into prose lines (fenced code blanked, line count kept) and its fences. */
export function scan(md: string): { prose: string[]; fences: Fence[] } {
  const lines = md.split('\n')
  const prose: string[] = []
  const fences: Fence[] = []
  let open: { mark: string; fence: Fence; body: string[] } | null = null
  lines.forEach((line, i) => {
    const m = line.match(FENCE)
    if (open) {
      if (m && m[1][0] === open.mark[0] && m[1].length >= open.mark.length && !m[2].trim()) {
        open.fence.text = open.body.join('\n')
        fences.push(open.fence)
        open = null
      } else open.body.push(line)
      prose.push('')
    } else if (m) {
      open = { mark: m[1], fence: { line: i + 1, info: m[2].trim(), text: '' }, body: [] }
      prose.push('')
    } else prose.push(line)
  })
  if (open) {
    const o = open as { fence: Fence; body: string[] }
    o.fence.text = o.body.join('\n')
    fences.push(o.fence)
  }
  return { prose, fences }
}

/** Prose with inline code spans, link destinations and HTML comments removed. */
const words = (line: string) =>
  line
    .replace(/`[^`]*`/g, '')
    .replace(/\]\([^)]*\)/g, ']')
    .replace(/<!--.*?-->/g, '')

/** Every relative link target written in prose (code blocks and spans can't link). */
export function hrefs(md: string): string[] {
  const prose = scan(md).prose.map(l => l.replace(/`[^`]*`/g, '')).join('\n')
  const inline = [...prose.matchAll(/\]\(\s*<?([^)\s>]+)>?(?:\s+"[^"]*")?\s*\)/g)].map(m => m[1])
  const refs = [...prose.matchAll(/^\s*\[[^\]]+\]:\s*<?(\S+?)>?(?:\s|$)/gm)].map(m => m[1])
  return [...new Set([...inline, ...refs])]
}

export type Note = {
  file: string
  /** Parsed front matter. */
  meta: Record<string, unknown>
  /** Everything after the front matter. */
  body: string
  /** 1-based file line of the body's first line. */
  offset: number
  /** The leaf's status in the tree. */
  status: Status
  /** Exempt from the length caps only (benchmark and transition tables). */
  longForm?: boolean
}

export function lintNote(n: Note): string[] {
  const errs: string[] = []
  const at = (line: number, why: string) => errs.push(`${n.file}:${line + n.offset - 1}: ${why}`)
  const lines = n.body.replace(/\s+$/, '').split('\n')
  const { prose, fences } = scan(n.body)

  // Two statuses, and the note agrees with the tree.
  const status = n.meta.status
  if (!STATUSES.includes(status as Status)) errs.push(`${n.file}:1: status "${String(status)}" is not one of ${STATUSES.join(' | ')}`)
  else if (status !== n.status) errs.push(`${n.file}:1: status "${status}" but the tree says "${n.status}"`)
  const req = n.meta.requires
  if (req !== undefined && req !== null && !(Array.isArray(req) && req.every(r => typeof r === 'string'))) {
    errs.push(`${n.file}:1: requires must be a list of relative paths`)
  }
  for (const key of Object.keys(n.meta)) if (key !== 'status' && key !== 'requires') errs.push(`${n.file}:1: unknown front matter "${key}"`)

  // Title, then (for proposals, and only for them) the banner as the very next thing.
  const title = prose.findIndex(l => /^# /.test(l))
  if (title < 0) at(1, 'no "# " title')
  const next = prose.slice(title + 1).findIndex(l => l.trim() !== '') + title + 1
  const banner = next > title && (prose[next]?.trim().startsWith(PROPOSAL_BANNER) ?? false)
  if (n.status === 'proposal' && !banner) at(next + 1, `a proposal opens with "${PROPOSAL_BANNER}" right under its title`)
  if (n.status === 'shipped' && prose.some(l => l.trim().startsWith(PROPOSAL_BANNER))) at(next + 1, 'a shipped note carries the proposal banner')

  prose.forEach((raw, i) => {
    const line = words(raw)
    for (const m of line.matchAll(RFC2119)) at(i + 1, `RFC 2119 keyword "${m[0]}" in prose; explain, do not legislate`)
    if (JARGON.test(line)) at(i + 1, `banned jargon "${line.match(JARGON)![0]}"`)
    if (line.includes('—')) at(i + 1, 'em-dash "—" in prose; use a period, colon, or parentheses')
  })

  // Paragraph length: group consecutive non-empty prose lines (excluding headings, tables, list
  // items, blockquotes, reference definitions, horizontal rules, and fenced blocks) and enforce
  // MAX_PARA_CHARS so notes read in crisp 1-2 sentence blocks.
  const NON_PARA = /^(?:#{1,6}(?:\s|$)|\||>|[-*+]\s|\d+[.)]\s|\[[^\]]+\]:\s|(?:[-*_]\s*){3,}$)/
  let paraStart = 0
  let para: string[] = []
  let inList = false
  const flushPara = () => {
    if (para.length === 0) return
    const len = para.join(' ').length
    if (len > MAX_PARA_CHARS) {
      at(paraStart, `paragraph is ${len} chars > ${MAX_PARA_CHARS} char cap; split into shorter paragraphs`)
    }
    para = []
  }
  prose.forEach((raw, i) => {
    const t = raw.trim()
    if (t === '') {
      flushPara()
      inList = false
      return
    }
    if (NON_PARA.test(t)) {
      flushPara()
      inList = /^(?:[-*+]\s|\d+[.)]\s)/.test(t)
      return
    }
    if (inList && /^\s/.test(raw)) return
    inList = false
    if (para.length === 0) paraStart = i + 1
    para.push(t)
  })
  flushPara()

  for (const f of fences) {
    const m = f.text.match(GO_TYPE) ?? f.text.match(GO_TYPE_GROUP)
    if (m) at(f.line, `pasted Go \`type … ${m[1]}\` in a code block; describe the design, do not repeat the code`)
  }

  // Every fenced line fits the reading column at the pre's size, so no diagram scrolls sideways.
  for (const f of fences) {
    f.text.split('\n').forEach((l, j) => {
      const cols = columns(l)
      if (cols > MAX_FENCE_COLS) at(f.line + 1 + j, `fenced block line is ${cols} cols > ${MAX_FENCE_COLS} col cap (causes horizontal scroll)`)
    })
  }

  if (!n.longForm && lines.length > CAP[n.status]) at(lines.length, `${lines.length} body lines > the ${n.status} cap of ${CAP[n.status]}`)

  // Anatomy: the `## ` headings are exactly the status's sequence (optional ones may be left
  // out); anything else at that level, repeated or out of order, fails. Sub-structure is `###`.
  const heads = prose.flatMap((l, i) => (/^## /.test(l) ? [{ text: l.slice(3).trim(), line: i + 1 }] : []))
  const anatomy = ANATOMY[n.status]
  let k = 0
  for (const h of heads) {
    const j = anatomy.findIndex((s, x) => x >= k && s.name === h.text)
    if (j < 0) {
      at(h.line, `"## ${h.text}" is not next in the ${n.status} anatomy: ${anatomyText(n.status)}`)
      continue
    }
    for (const skipped of anatomy.slice(k, j)) if (!skipped.optional) at(h.line, `missing "## ${skipped.name}" before "## ${h.text}" (${anatomyText(n.status)})`)
    k = j + 1
  }
  for (const rest of anatomy.slice(k)) if (!rest.optional) at(lines.length, `missing "## ${rest.name}" (${anatomyText(n.status)})`)

  // Quarantine: everything above `## Implementation notes` (prose and code, the title included)
  // is protocol; Go tooling and project history live in that last section.
  if (!QUARANTINE_FREE(n.file)) {
    const impl = heads.find(h => h.text === IMPLEMENTATION)?.line ?? lines.length + 1
    lines.slice(0, impl - 1).forEach((raw, i) => {
      const text = raw
        .replace(/\]\([^)]*\)/g, ']')
        .replace(/^\s*\[[^\]]+\]:\s*\S+.*$/, '')
        .replace(/<[a-z][a-z0-9+.-]*:[^>\s]*>/gi, '')
        .replace(/\b[a-z][a-z0-9+.-]*:\/\/\S+/gi, '')
      for (const [re, kind] of QUARANTINE) {
        const m = text.match(re)
        if (m) at(i + 1, `${kind} "${m[0]}" above "## ${IMPLEMENTATION}"; keep it in that section`)
      }
    })
  }
  return errs
}
