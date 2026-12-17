// Build-time checks for one note. Cross-document links and anchors are checked in vite.config.ts.
import type { Status } from './tree.ts'

export const PROPOSAL_BANNER = '> **Proposal: not implemented.**'
export const STATUSES: readonly Status[] = ['shipped', 'proposal']

const IMPLEMENTATION = 'Implementation notes'

/** Benchmark reports discuss the harness directly. Link destinations are never checked. */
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

  if (!QUARANTINE_FREE(n.file)) {
    let inImplementation = false
    lines.forEach((raw, i) => {
      // Only a real section heading changes scope. A fenced example can contain Markdown.
      const heading = /^##\s+(.+)$/.exec(prose[i])
      if (heading) inImplementation = heading[1].trim() === IMPLEMENTATION
      if (inImplementation) return
      const text = raw
        .replace(/\]\([^)]*\)/g, ']')
        .replace(/^\s*\[[^\]]+\]:\s*\S+.*$/, '')
        .replace(/<[a-z][a-z0-9+.-]*:[^>\s]*>/gi, '')
        .replace(/\b[a-z][a-z0-9+.-]*:\/\/\S+/gi, '')
      for (const [re, kind] of QUARANTINE) {
        const m = text.match(re)
        if (m) at(i + 1, `${kind} "${m[0]}" outside "## ${IMPLEMENTATION}"; keep it in that section`)
      }
    })
  }
  return errs
}
