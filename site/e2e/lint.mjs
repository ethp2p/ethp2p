// Falsifiers for the editorial gate (src/lint.ts): every rule must reject its violation and
// accept its look-alikes. Runs in plain Node (type stripping), no build needed: `pnpm run check`.
import { columns, hrefs, lintNote, MAX_FENCE_COLS, PROPOSAL_BANNER } from '../src/lint.ts'
import { normalizeBase, stripBase, withBase } from '../src/base.ts'

const shipped = body => ({ file: 'specs/00-x/01-a.md', meta: { status: 'shipped' }, body, offset: 4, status: 'shipped' })
const proposal = body => ({ file: 'specs/00-x/02-b.md', meta: { status: 'proposal' }, body, offset: 4, status: 'proposal' })
const SHIPPED = (extra = '', impl = '') => `# A\n\nWhy.\n${extra}\n## Motivation\n\n- m\n\n## Technical details\n\n- t\n\n## Limits & caveats\n\n- y\n\n## Implementation notes\n\n\`pkg/\`\n${impl}`
const PROPOSAL = (extra = '', banner = PROPOSAL_BANNER) => `# B\n\n${banner}\n\n## Motivation\n\n${extra}\n\n## Technical details\n\n- x\n\n## Upcoming work\n\n- u\n\n## Implementation notes\n\n- none yet\n`

let failed = 0
const expect = (name, errs, want) => {
  const hit = want === null ? errs.length === 0 : errs.some(e => e.includes(want))
  if (!hit) {
    failed++
    console.log(`FAIL ${name}: want ${want === null ? 'no errors' : `"${want}"`}, got ${JSON.stringify(errs)}`)
  }
}

// Clean notes pass.
expect('clean shipped', lintNote(shipped(SHIPPED())), null)
expect('clean proposal', lintNote(proposal(PROPOSAL())), null)

// RFC 2119 in prose, never in code.
for (const kw of ['MUST', 'MUST NOT', 'SHOULD', 'SHOULD NOT', 'SHALL', 'MAY']) {
  expect(`${kw} in prose`, lintNote(shipped(SHIPPED(`A peer ${kw} close.`))), `"${kw}"`)
}
expect('keyword in a table cell', lintNote(shipped(SHIPPED('| a | MUST be 4 |'))), '"MUST"')
expect('keyword in a list item', lintNote(shipped(SHIPPED('- Senders SHOULD wait.'))), '"SHOULD"')
expect('keyword in inline code', lintNote(shipped(SHIPPED('The old spec said `MUST`.'))), null)
expect('keyword in a fence', lintNote(shipped(SHIPPED('```text\nMUST be ascending\n```'))), null)
expect('keyword in a link URL', lintNote(shipped(SHIPPED('[rfc](https://x.org/MUST)'))), null)
expect('lowercase must', lintNote(shipped(SHIPPED('Both peers must agree.'))), null)
expect('MAYBE, MUSTANG, SHOULD-ER', lintNote(shipped(SHIPPED('MAYBE a MUSTANG, re-SHOULD-ER.'))), null)
expect('line number', lintNote(shipped(SHIPPED('x\nA peer MUST close.'))), 'specs/00-x/01-a.md:8:')

// Pasted Go types, in any fence.
expect('go struct', lintNote(shipped(SHIPPED('```go\ntype Config struct {\n\tN int\n}\n```'))), 'type … struct')
expect('go interface in a text fence', lintNote(shipped(SHIPPED('```text\ntype Scheme interface {\n}\n```'))), 'type … interface')
expect('generic struct', lintNote(shipped(SHIPPED('```go\ntype Set[T comparable] struct {\n}\n```'))), 'type … struct')
expect('grouped types', lintNote(shipped(SHIPPED('```go\ntype (\n\tA int\n\tB struct {\n\t}\n)\n```'))), 'type … struct')
expect('indented fence in a list', lintNote(shipped(SHIPPED('- x\n\n  ```go\n  type A struct {\n  }\n  ```'))), 'type … struct')
expect('named type is fine', lintNote(shipped(SHIPPED('```go\ntype Regime uint8\n```'))), null)
expect('struct in prose words', lintNote(shipped(SHIPPED('A type whose struct is small.'))), null)

// Two statuses, agreeing with the tree.
expect('unknown status', lintNote({ ...shipped(SHIPPED()), meta: { status: 'spec' } }), 'not one of shipped | proposal')
expect('missing status', lintNote({ ...shipped(SHIPPED()), meta: {} }), 'not one of')
expect('status disagrees with tree', lintNote({ ...shipped(SHIPPED()), meta: { status: 'proposal' } }), 'the tree says "shipped"')
expect('unknown front matter', lintNote({ ...shipped(SHIPPED()), meta: { status: 'shipped', owner: 'x' } }), 'unknown front matter "owner"')
expect('requires not a list', lintNote({ ...shipped(SHIPPED()), meta: { status: 'shipped', requires: 'a.md' } }), 'requires must be')

// The proposal banner, right under the title.
expect('proposal banner uses colon without em-dash', PROPOSAL_BANNER === '> **Proposal: not implemented.**' ? [] : [`banner: ${PROPOSAL_BANNER}`], null)
expect('banner with a same-line note', lintNote(proposal(PROPOSAL('', `${PROPOSAL_BANNER} (The RS layer ships.)`))), null)
expect('old em-dash banner is rejected', lintNote(proposal(PROPOSAL('', '> **Proposal — not implemented.**'))), 'opens with')
expect('a weaker callout is not the banner', lintNote(proposal(PROPOSAL('', '> **Proposal:** not built.'))), 'opens with')
expect('proposal without banner', lintNote(proposal(PROPOSAL('', '**Planned.**'))), 'opens with')
expect('banner below prose', lintNote(proposal(PROPOSAL().replace(PROPOSAL_BANNER, `Intro.\n\n${PROPOSAL_BANNER}`))), 'opens with')
expect('banner in a fence', lintNote(proposal(PROPOSAL().replace(PROPOSAL_BANNER, `\`\`\`text\n${PROPOSAL_BANNER}\n\`\`\``))), 'opens with')
expect('shipped with banner', lintNote(shipped(SHIPPED().replace('Why.', PROPOSAL_BANNER))), 'shipped note carries')

// Notes follow the argument, including analyses without an implementation section.
const analysis = `## Aggregate capacity

Each receiver contributes its own uplink as soon as it has a piece that another participant needs.
The bound credits every peer with its full capacity from the outset, although only the origin initially holds the object.
How closely the mesh approaches that bound depends on the distribution of useful pieces and on when each relay can authenticate them.

## Results

${Array.from({ length: 128 }, (_, i) => `- Trial ${i + 1}`).join('\n')}`
expect('analytical note', lintNote(shipped(`# Capacity\n\n${analysis}`)), null)
expect('proposal with experimental design', lintNote(proposal(`# Scheduling\n\n${PROPOSAL_BANNER}\n\n${analysis}`)), null)
expect('alternatives follow implementation notes', lintNote(shipped(SHIPPED('', '## Alternatives considered\n\nOne stream per message.'))), null)
expect('implementation scope ends at next section', lintNote(shipped(SHIPPED('', '## Alternatives considered\n\nSee conn.go.'))), 'Go source file')
expect('subheadings and fences stay inside implementation notes', lintNote(shipped(SHIPPED('', '### Library\n\n```text\n## Example\n```\n\nconn.go'))), null)

// Quarantine: Go tooling and project archaeology live in ## Implementation notes, nowhere else.
for (const term of ['quic-go', 'go-libp2p', 'go-libp2p-pubsub', 'testing/synctest', 'crypto/subtle', 'Go 1.27', 'Go  1.26', 'conn.go', 'broadcast/rs/rs.go', 'stack_test.go', 'bake-off', 'Bake-off', 'Simnet', 'simnet']) {
  expect(`"${term}" outside implementation notes`, lintNote(shipped(SHIPPED(`It uses ${term} here.`))), 'outside "## Implementation notes"')
  expect(`"${term}" in implementation notes`, lintNote(shipped(SHIPPED('', `- It uses ${term} here.`))), null)
}
expect('quarantine reaches inline code', lintNote(shipped(SHIPPED('Built on `quic-go`.'))), 'Go library "quic-go"')
expect('quarantine reaches code fences', lintNote(shipped(SHIPPED('```text\nsee transport/conn.go\n```'))), 'Go source file "conn.go"')
expect('quarantine reaches the title', lintNote(shipped(SHIPPED().replace('# A', '# Simnet results'))), 'project archaeology "Simnet"')
expect('quarantine reaches tables', lintNote(shipped(SHIPPED('| stack | quic-go v0.64.1 |'))), 'Go library')
expect('quarantine line number', lintNote(shipped(SHIPPED('x\nA bake-off.'))), 'specs/00-x/01-a.md:8: project archaeology')
expect('link URLs are not text', lintNote(shipped(SHIPPED('See [QUIC](https://github.com/quic-go/quic-go/blob/master/conn.go) and <https://pkg.go.dev/crypto/subtle>.'))), null)
expect('reference definitions are not text', lintNote(shipped(SHIPPED('See [QUIC][q].\n\n[q]: https://github.com/quic-go/quic-go'))), null)
expect('look-alikes pass', lintNote(shipped(SHIPPED("libp2p peers, Go's TLS defaults, a simulation, algorithm.gov, ethp2p.Go, Go 2 drafts."))), null)
expect('benchmarks are exempt', lintNote({ ...shipped(SHIPPED('Simnet, quic-go and the bake-off.')), file: 'specs/07-benchmarks/01-x.md' }), null)
expect('no implementation notes: whole note is quarantined', lintNote(shipped('# Transport\n\nUses quic-go.')), 'Go library')

// Fence width: no fenced line wider than 62 columns (the reading column, no sideways scroll).
const fence = (line, info = 'text') => SHIPPED(`\`\`\`${info}\n${line}\n\`\`\``)
expect('fence cap is 62', MAX_FENCE_COLS === 62 ? [] : ['cap changed'], null)
expect('fence line at 62 cols', lintNote(shipped(fence('x'.repeat(62)))), null)
expect('fence line at 63 cols', lintNote(shipped(fence('x'.repeat(63)))), 'fenced block line is 63 cols > 62 col cap (causes horizontal scroll)')
expect('fence cap line number', lintNote(shipped(fence('x'.repeat(70)))), 'specs/00-x/01-a.md:8: fenced block line is 70 cols')
expect('fence cap reaches every line', lintNote(shipped(fence(`ok\n${'y'.repeat(80)}`))), 'specs/00-x/01-a.md:9: fenced block line is 80 cols')
expect('box drawing counts one column a glyph', lintNote(shipped(fence('│'.repeat(31) + '─'.repeat(31)))), null)
expect('box drawing one over', lintNote(shipped(fence('─'.repeat(63)))), '63 cols > 62')
expect('tabs expand to stops of 8', lintNote(shipped(fence('\t'.repeat(7) + 'x'.repeat(7)))), '63 cols > 62')
expect('tab stops, not +8', columns('abc\tx') === 9 && columns('\t\t') === 16 ? [] : [`columns: ${columns('abc\tx')}`], null)
expect('fence cap applies in implementation notes', lintNote(shipped(SHIPPED('', `\`\`\`go\n${'z'.repeat(63)}\n\`\`\``))), '63 cols > 62')
expect('fence cap in an indented list fence', lintNote(shipped(SHIPPED(`- x\n\n  \`\`\`text\n  ${'w'.repeat(61)}\n  \`\`\``))), '63 cols > 62')
expect('a wide prose line is not a fence', lintNote(shipped(SHIPPED('p'.repeat(200)))), null)
expect('a wide inline code span is not a fence', lintNote(shipped(SHIPPED(`\`${'c'.repeat(100)}\``))), null)
expect('### subsections in limits', lintNote(shipped(SHIPPED().replace('## Limits & caveats\n', '## Limits & caveats\n\n### Loss\n\n- l\n\n### Churn\n'))), null)
expect('#### is sub-structure too', lintNote(shipped(SHIPPED().replace('## Technical details\n', '## Technical details\n\n#### Frame\n'))), null)

// The deploy base: clean app paths in, base-prefixed URLs out, and back.
const eq = (name, got, want) => expect(name, got === want ? [] : [`${JSON.stringify(got)} ≠ ${JSON.stringify(want)}`], null)
for (const [raw, want] of [[undefined, '/'], ['', '/'], ['/', '/'], ['ethp2p', '/ethp2p/'], ['/ethp2p', '/ethp2p/'], ['ethp2p/', '/ethp2p/'], ['//a//b/', '/a/b/']]) eq(`normalizeBase(${JSON.stringify(raw)})`, normalizeBase(raw), want)
eq('withBase landing', withBase('/ethp2p/', '/'), '/ethp2p/')
eq('withBase leaf', withBase('/ethp2p/', '/broadcast/reed-solomon#k'), '/ethp2p/broadcast/reed-solomon#k')
eq('withBase at root is identity', withBase('/', '/broadcast/reed-solomon'), '/broadcast/reed-solomon')
eq('stripBase bare base', stripBase('/ethp2p/', '/ethp2p'), '/')
eq('stripBase base', stripBase('/ethp2p/', '/ethp2p/'), '/')
eq('stripBase leaf', stripBase('/ethp2p/', '/ethp2p/broadcast/reed-solomon'), '/broadcast/reed-solomon')
eq('stripBase sibling prefix', stripBase('/ethp2p/', '/ethp2pfoo/x'), null)
eq('stripBase outside', stripBase('/ethp2p/', '/other/'), null)
eq('stripBase at root is identity', stripBase('/', '/a/b'), '/a/b')
eq('round trip', stripBase('/a/b/', withBase('/a/b/', '/x/y')), '/x/y')

// Jargon.
expect('crypto-agile', lintNote(shipped(SHIPPED('A crypto-agile identity.'))), 'banned jargon')

// Em-dashes: banned in prose, headings, lists, blockquotes, and tables; allowed in code and URLs.
expect('em-dash in prose', lintNote(shipped(SHIPPED('One clause — another clause.'))), 'em-dash "—" in prose; use a period, colon, or parentheses')
expect('em-dash line number', lintNote(shipped(SHIPPED('ok\nBad — dash.'))), 'specs/00-x/01-a.md:8: em-dash "—" in prose')
expect('em-dash in table cell', lintNote(shipped(SHIPPED('| metric | — |'))), 'em-dash "—" in prose')
expect('em-dash in list item', lintNote(shipped(SHIPPED('- First — second.'))), 'em-dash "—" in prose')
expect('em-dash in blockquote', lintNote(shipped(SHIPPED('> Note — detail.'))), 'em-dash "—" in prose')
expect('em-dash in inline code allowed', lintNote(shipped(SHIPPED('Ban `—` in prose.'))), null)
expect('em-dash in fenced block allowed', lintNote(shipped(SHIPPED('```text\na — b\n```'))), null)
expect('em-dash in link URL allowed', lintNote(shipped(SHIPPED('[note](https://example.com/a—b)'))), null)
expect('en-dash range allowed', lintNote(shipped(SHIPPED('Payloads span 256 KiB–2 MiB.'))), null)
expect('hyphen allowed', lintNote(shipped(SHIPPED('Zero-negotiation streams.'))), null)

// Link extraction ignores code.
const links = hrefs('[a](../x.md#y) `[b](no.md)`\n\n```md\n[c](no2.md)\n```\n[d]: ./ref.md\n[e](#own)')
if (JSON.stringify(links) !== JSON.stringify(['../x.md#y', '#own', './ref.md'])) {
  failed++
  console.log(`FAIL hrefs: ${JSON.stringify(links)}`)
}

console.log(failed ? `FAIL (${failed})` : 'PASS lint rules')
process.exitCode = failed ? 1 : 0
