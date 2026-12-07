// E2E walk over the built site (run after `pnpm build`). Fails on any of:
//   · a console error or uncaught exception anywhere
//   · a tree that isn't 27 leaves (20 shipped / 7 proposal), or a leaf that doesn't render its note
//   · anything but the two-item legend (● shipped ○ proposal), a dot that disagrees with its
//     leaf, a group rollup that isn't ● all-shipped / ○ all-proposal / ◐ mixed
//   · a tab strip, or a proposal note that doesn't open with its banner
//   · an internal link that lands nowhere, or on a missing #anchor
//   · horizontal overflow (document, tree pane, reader) on landing, split and mobile
//   · a tree label that wraps or clips out of its pane
//   · the landing stage not centred in the viewport
//   · broken open / Esc / keyboard / back / cross-link / theme-carry behaviour
// and reports click→paint INP on a phone with 4× CPU throttling. Writes e2e-report/walk.json.
import { access, mkdir, writeFile } from 'node:fs/promises'
import { chromium } from 'playwright'
import { serve, settle } from './serve.mjs'

const fails = []
const fail = msg => fails.push(msg)
const errors = []

const { base, close } = await serve()
const browser = await chromium.launch()

function watch(page) {
  page.on('pageerror', e => errors.push(`${page.url()}: uncaught ${e.message}`))
  page.on('console', m => {
    if (m.type() === 'error' || /aria-hidden/i.test(m.text())) errors.push(`${page.url()}: console ${m.type()} ${m.text()}`)
  })
  return page
}

const report = {}
try {
  await access('dist/404.html').catch(() => fail('dist/404.html missing'))

  // ── The tree: 27 leaves, two statuses, honest rollups ──────────────────────
  const page = watch(await browser.newPage({ viewport: { width: 1440, height: 900 } }))
  await page.goto(base + '/')
  await settle(page)
  const tree = await page.evaluate(() => ({
    leaves: [...document.querySelectorAll('a[data-leaf]')].map(a => ({ url: a.dataset.leaf, status: a.parentElement.dataset.status, dot: a.querySelector('.dot').dataset.status })),
    groups: [...document.querySelectorAll('[data-node="group"]')].map(g => ({
      name: g.dataset.name,
      dot: g.querySelector('.group-row .dot').dataset.status,
      count: g.querySelector('[data-count]').textContent,
      statuses: [...g.querySelectorAll('[data-node="leaf"]')].map(l => l.dataset.status),
      regimes: [...g.querySelectorAll('[data-node="leaf"]')].map(l => l.dataset.regime),
    })),
    legend: [...document.querySelectorAll('.legend > span')].map(s => [s.querySelector('.dot')?.dataset.status, s.textContent.trim()]),
    title: document.title,
    lockup: document.querySelector('.wordmark')?.textContent.replace(/\s+/g, ' ').trim(),
  }))
  if (tree.title !== 'ethp2p research program') fail(`landing title "${tree.title}"`)
  if (tree.lockup !== 'ethp2presearch program') fail(`wordmark lockup "${tree.lockup}"`)
  const leaves = tree.leaves.map(l => l.url)
  const statusOf = new Map(tree.leaves.map(l => [l.url, l.status]))
  const tally = s => tree.leaves.filter(l => l.status === s).length
  if (leaves.length !== 27) fail(`expected 27 leaves on the tree, found ${leaves.length}`)
  if (tally('shipped') !== 20 || tally('proposal') !== 7) fail(`expected 20 shipped / 7 proposal, found ${tally('shipped')} / ${tally('proposal')}`)
  for (const l of tree.leaves) if (l.dot !== l.status || !['shipped', 'proposal'].includes(l.status)) fail(`${l.url}: status ${l.status}, dot ${l.dot}`)
  for (const g of tree.groups) {
    const shipped = g.statuses.filter(s => s === 'shipped').length
    const want = shipped === g.statuses.length ? 'shipped' : shipped === 0 ? 'proposal' : 'mixed'
    if (g.dot !== want) fail(`${g.name}: rollup dot ${g.dot}, want ${want}`)
    if (g.count !== `[${shipped}/${g.statuses.length}]`) fail(`${g.name}: count ${g.count}, leaves say [${shipped}/${g.statuses.length}]`)
  }
  if (JSON.stringify(tree.legend) !== JSON.stringify([['shipped', 'shipped'], ['proposal', 'proposal']])) fail(`legend ${JSON.stringify(tree.legend)}`)
  report.tree = { leaves: leaves.length, shipped: tally('shipped'), proposal: tally('proposal'), groups: tree.groups.length }

  // ── Regimes: only PQAI-native leaves are marked; the spotlight dims the other regime ──
  const rgb = hex => `rgb(${hex.match(/\w\w/g).map(h => parseInt(h, 16)).join(', ')})`
  const regimes = async () =>
    page.evaluate(() =>
      [...document.querySelectorAll('[data-node="leaf"]')].map(li => {
        const row = li.querySelector('.leaf-row')
        return {
          url: row.dataset.leaf,
          regime: li.dataset.regime,
          mark: li.querySelector('.regime-mark')?.textContent ?? null,
          dot: getComputedStyle(li.querySelector('.dot')).color,
          opacity: +getComputedStyle(row).opacity,
          current: row.getAttribute('aria-current') === 'page',
        }
      }),
    )
  const intent = rgb((await page.evaluate(() => getComputedStyle(document.documentElement).getPropertyValue('--ael-layer-intent'))).trim().slice(1))
  const rest = await regimes()
  const byRegime = r => rest.filter(l => l.regime === r).length
  if (byRegime('pqai') !== 5 || byRegime('classical') !== 4 || byRegime('dual') !== 18) fail(`regimes pqai/classical/dual ${byRegime('pqai')}/${byRegime('classical')}/${byRegime('dual')}, want 5/4/18`)
  for (const l of rest) {
    const pq = l.regime === 'pqai'
    if ((l.mark === 'pqai') !== pq) fail(`${l.url}: ${l.regime} leaf ${l.mark ? 'carries' : 'lacks'} the pqai mark`)
    if ((l.dot === intent) !== pq) fail(`${l.url}: ${l.regime} leaf dot is ${l.dot} (intent ${intent})`)
    if (l.opacity !== 1) fail(`${l.url}: dimmed (${l.opacity}) with no spotlight`)
  }
  const spot = async (regime, want) => {
    await page.click(`.spotlight-toggle[data-regime="${regime}"]`)
    await settle(page)
    const s = await page.evaluate(() => ({
      on: document.querySelector('.stage').dataset.spotlight ?? null,
      pressed: [...document.querySelectorAll('.spotlight-toggle')].map(b => [b.dataset.regime, b.getAttribute('aria-pressed')]),
      groups: Object.fromEntries([...document.querySelectorAll('[data-node="group"]')].map(g => [g.dataset.name, +getComputedStyle(g.querySelector('.group-row')).opacity])),
    }))
    if (s.on !== want) fail(`spotlight ${regime}: stage says ${s.on}, want ${want}`)
    for (const [r, p] of s.pressed) if (p !== String(r === want)) fail(`spotlight ${regime}: ${r} toggle aria-pressed=${p}`)
    const dim = { pqai: 'classical', classical: 'pqai' }[want]
    for (const l of await regimes()) {
      const want1 = l.regime === dim && !l.current ? 0.24 : 1
      if (Math.abs(l.opacity - want1) > 0.005) fail(`spotlight ${want}: ${l.url} (${l.regime}) opacity ${l.opacity}, want ${want1}`)
    }
    // A group dims only when every one of its leaves belongs to the dimmed regime.
    const solely = new Set(tree.groups.filter(g => g.regimes.every(r => r === dim)).map(g => g.name))
    for (const [g, o] of Object.entries(s.groups)) if (Math.abs(o - (solely.has(g) ? 0.24 : 1)) > 0.005) fail(`spotlight ${want}: group ${g} opacity ${o}, want ${solely.has(g) ? 0.24 : 1}`)
  }
  await spot('pqai', 'pqai')
  await spot('classical', 'classical')
  await spot('classical', null)
  await spot('pqai', 'pqai')
  // The open leaf stays legible under a spotlight that dims its regime.
  await page.click('a[data-leaf="/adoption/libp2p-coexistence"]')
  await settle(page, { doc: 'adoption/libp2p-coexistence' })
  // Off the row: hover alone also un-dims, so it must not stand in for aria-current.
  await page.mouse.move(0, 0)
  await settle(page)
  const open = (await regimes()).find(l => l.url === '/adoption/libp2p-coexistence')
  if (!open.current || open.opacity !== 1) fail(`spotlight pqai: the open classical leaf has opacity ${open.opacity}`)
  report.regimes = { pqai: byRegime('pqai'), classical: byRegime('classical'), dual: byRegime('dual') }

  // ── Every leaf: one note, no tabs ─────────────────────────────────────────
  const pages = new Map() // url without hash → { ids, hrefs }
  const visit = async url => {
    if (pages.has(url)) return pages.get(url)
    await page.goto(base + url)
    await settle(page)
    const seen = await page.evaluate(() => ({
      kind: document.getElementById('root').dataset.page,
      doc: document.getElementById('root').dataset.doc ?? null,
      ids: [...document.querySelectorAll('[data-reader] [id]')].map(el => el.id),
      tabs: document.querySelectorAll('[data-reader] .tabs, [data-reader] [data-tab]').length,
      crumb: document.querySelector('[data-reader] .crumb .dot')?.dataset.status ?? null,
      crumbColor: (el => (el ? getComputedStyle(el).color : null))(document.querySelector('[data-reader] .crumb .dot')),
      opens: document.querySelector('[data-reader] .doc-body > :first-child')?.outerHTML.slice(0, 200) ?? '',
      hrefs: [...new Set([...document.querySelectorAll('[data-reader] article a[href]')].map(a => a.getAttribute('href')))],
      current: document.querySelector('a[data-leaf][aria-current="page"]')?.dataset.leaf ?? null,
      title: document.title,
      title1: document.querySelector('[data-reader] article h1')?.textContent ?? '',
      wide: [...document.querySelectorAll('[data-reader] pre')].filter(p => p.scrollWidth > p.clientWidth).map(p => `${p.scrollWidth - p.clientWidth}px`),
    }))
    const v = { ...seen, ids: new Set(seen.ids) }
    pages.set(url, v)
    return v
  }

  for (const leaf of leaves) {
    const v = await visit(leaf)
    if (v.kind !== 'leaf' || v.doc !== leaf.slice(1)) fail(`${leaf}: rendered ${v.kind}, doc ${v.doc}`)
    if (v.current !== leaf) fail(`${leaf}: tree highlights ${v.current}`)
    if (v.tabs) fail(`${leaf}: reader shows a tab strip`)
    if (!v.title.endsWith(' — ethp2p research program') || v.title.includes('`')) fail(`${leaf}: document title "${v.title}"`)
    if (v.wide.length) fail(`${leaf}: code blocks scroll sideways at 1440 (${v.wide.join(', ')})`)
    if (v.crumb !== statusOf.get(leaf)) fail(`${leaf}: breadcrumb dot ${v.crumb}, leaf is ${statusOf.get(leaf)}`)
    const pqLeaf = rest.find(l => l.url === leaf)?.regime === 'pqai'
    if ((v.crumbColor === intent) !== pqLeaf) fail(`${leaf}: breadcrumb dot colour ${v.crumbColor} (pqai leaf: ${pqLeaf})`)
    const banner = /^<blockquote>\s*<p><strong>Proposal — not implemented\.<\/strong>/.test(v.opens)
    if ((statusOf.get(leaf) === 'proposal') !== banner) fail(`${leaf}: ${statusOf.get(leaf)} note ${banner ? 'opens' : 'does not open'} with the proposal banner`)
  }
  // Old tab URLs (?view=…) still land on the leaf's one note.
  const legacy = await visit('/broadcast/reed-solomon?view=spec')
  if (legacy.kind !== 'leaf' || legacy.doc !== 'broadcast/reed-solomon') fail(`?view=spec → ${legacy.kind} ${legacy.doc}`)

  // ── Every internal link and anchor ────────────────────────────────────────
  const checked = []
  for (const [from, { hrefs }] of [...pages]) {
    for (const href of hrefs) {
      if (/^[a-z][a-z0-9+.-]*:/i.test(href)) continue
      const url = new URL(href, base + from)
      url.searchParams.delete('theme')
      const key = url.pathname + url.search
      const target = await visit(key)
      const id = decodeURIComponent(url.hash.slice(1))
      let reason = ''
      if (target.kind !== 'leaf') reason = `no page at ${key}`
      else if (id && !target.ids.has(id)) reason = `no #${id} on ${key}`
      checked.push({ from, href, ok: !reason, reason })
      if (reason) fail(`link ${from} → ${href}: ${reason}`)
    }
  }
  report.links = checked.length
  report.anchorLinks = checked.filter(c => c.href.includes('#')).length
  await page.close()

  // ── Code blocks at the narrowest desktop: 62 columns never scroll sideways ──
  {
    const p = watch(await browser.newPage({ viewport: { width: 1280, height: 800 } }))
    let pres = 0
    for (const leaf of leaves) {
      await p.goto(base + leaf)
      await settle(p, { doc: leaf.slice(1) })
      const r = await p.evaluate(() => {
        const all = [...document.querySelectorAll('[data-reader] pre')]
        return { n: all.length, wide: all.filter(x => x.scrollWidth > x.clientWidth).map(x => `${x.scrollWidth - x.clientWidth}px`) }
      })
      pres += r.n
      if (r.wide.length) fail(`${leaf}: code blocks scroll sideways at 1280 (${r.wide.join(', ')})`)
    }
    report.codeBlocks = pres
    await p.close()
  }

  // ── Layout: overflow, label clipping, centring ────────────────────────────
  const layout = async (w, h, url, label) => {
    const p = watch(await browser.newPage({ viewport: { width: w, height: h } }))
    await p.goto(base + url)
    await settle(p)
    const r = await p.evaluate(() => {
      const de = document.scrollingElement
      const over = el => (el ? el.scrollWidth - el.clientWidth : 0)
      const pane = document.querySelector('.pane-tree').getBoundingClientRect()
      const open = document.querySelector('.app').hasAttribute('data-open')
      const labels = open && innerWidth < 768 ? [] : [...document.querySelectorAll('a[data-leaf], .group-row')].map(a => {
        const b = a.getBoundingClientRect()
        const t = (a.querySelector('.leaf-title, .group-title')).getBoundingClientRect()
        return { text: a.textContent, wraps: t.height > 24, clips: b.right > pane.right + 0.5 || b.left < pane.left - 0.5 }
      })
      const stage = document.querySelector('.stage').getBoundingClientRect()
      const scroller = document.querySelector('.tree-scroll')
      // The head: the lockup on one line, and nothing in it past the tree pane.
      const lockup = document.querySelector('.wordmark').getBoundingClientRect()
      const head = [...document.querySelectorAll('.wordmark, .wordmark-tag, .whisper')].map(el => el.getBoundingClientRect())
      const headBad = lockup.height > 56 || head.some(b => b.right > pane.right + 0.5 || b.left < pane.left - 0.5)
      return {
        doc: over(de) + (de.scrollHeight > de.clientHeight ? 1 : 0),
        tree: open && innerWidth < 768 ? 0 : over(scroller),
        reader: over(document.querySelector('.reader')),
        bad: labels.filter(l => l.wraps || l.clips).map(l => l.text),
        stage: { x: stage.x, y: stage.y, w: stage.width, h: stage.height },
        fits: scroller.scrollHeight <= scroller.clientHeight,
        // Room for a classic (17px) scrollbar beside the stage in a split, where the tree scrolls.
        slack: open && innerWidth >= 768 ? Math.floor(scroller.clientWidth - stage.width) : null,
        head: headBad ? `lockup ${lockup.width.toFixed(0)}×${lockup.height.toFixed(0)} in a pane ${pane.left.toFixed(0)}–${pane.right.toFixed(0)}` : null,
      }
    })
    if (r.doc) fail(`${label}: document overflows`)
    if (r.tree > 0) fail(`${label}: tree pane overflows horizontally by ${r.tree}px`)
    if (r.reader > 0) fail(`${label}: reader overflows horizontally by ${r.reader}px`)
    if (r.bad.length) fail(`${label}: labels wrap or clip: ${r.bad.join(' | ')}`)
    if (r.head) fail(`${label}: head wraps or clips (${r.head})`)
    if (r.slack !== null && r.slack < 17) fail(`${label}: only ${r.slack}px beside the stage (a 17px scrollbar would overflow)`)
    await p.close()
    return r
  }
  const centred = (r, w, h, label) => {
    const dx = Math.abs(r.stage.x + r.stage.w / 2 - w / 2)
    const dy = Math.abs(r.stage.y + r.stage.h / 2 - h / 2)
    if (dx > 1 || (r.fits && dy > 1)) fail(`${label}: stage off-centre by ${dx.toFixed(1)}, ${dy.toFixed(1)}px`)
    return { dx: +dx.toFixed(2), dy: +dy.toFixed(2), fits: r.fits }
  }
  report.centring = {}
  for (const [w, h] of [[1440, 900], [1920, 1080], [1280, 800], [1024, 768], [900, 800], [390, 844]]) {
    const r = await layout(w, h, '/', `landing ${w}×${h}`)
    // Phones scroll the tree, so only the horizontal axis is centred there.
    report.centring[`${w}x${h}`] = centred(r, w, h, `landing ${w}×${h}`)
  }
  for (const vp of ['1440x900', '1920x1080', '1280x800']) if (!report.centring[vp].fits) fail(`landing ${vp}: tree does not fit without scrolling`)
  for (const [w, h] of [[1536, 864], [1440, 900], [1366, 768], [1280, 800], [1024, 768], [900, 800], [390, 844]]) {
    for (const url of ['/benchmarks/shadow-simnet', '/pqai/roadmap', '/broadcast/framework', '/broadcast/reed-solomon']) {
      await layout(w, h, url, `split ${w}×${h} ${url}`)
    }
  }

  // ── Behaviour ─────────────────────────────────────────────────────────────
  {
    // Opening an aside leaf restacks the tree; the highlight must stay in view, and the split
    // must actually animate (a snapped grid-template-columns would pass every settle()).
    const a = watch(await browser.newPage({ viewport: { width: 1280, height: 800 } }))
    await a.goto(base + '/')
    await settle(a)
    await a.click('a[data-leaf="/benchmarks/shadow-simnet"]')
    const anim = await a.evaluate(() => document.getAnimations().map(x => x.transitionProperty).filter(Boolean))
    if (!anim.includes('grid-template-columns')) fail(`split did not animate (transitions: ${anim.join(', ') || 'none'})`)
    await settle(a, { doc: 'benchmarks/shadow-simnet' })
    const inView = await a.evaluate(() => {
      const r = document.querySelector('a[aria-current="page"]').getBoundingClientRect()
      const s = document.querySelector('.tree-scroll').getBoundingClientRect()
      return r.top >= s.top && r.bottom <= s.bottom && r.right <= s.right
    })
    if (!inView) fail('aside click: highlighted leaf is outside the tree pane')
    // A deep link takes j/k straight away, from the open leaf.
    await a.goto(base + '/broadcast/framework')
    await settle(a)
    await a.keyboard.press('j')
    const fromDeep = await a.evaluate(() => document.activeElement?.dataset?.leaf)
    if (fromDeep !== '/broadcast/reed-solomon') fail(`deep link j: focus on ${fromDeep}`)
    await a.close()
  }
  const p = watch(await browser.newPage({ viewport: { width: 1440, height: 900 } }))
  await p.goto(base + '/?theme=dark')
  await settle(p)
  await p.evaluate(() => (window.__spa = 1))
  await p.click('a[data-leaf="/broadcast/reed-solomon"]')
  await settle(p, { doc: 'broadcast/reed-solomon' })
  if (new URL(p.url()).pathname !== '/broadcast/reed-solomon') fail(`click: url ${p.url()}`)
  if (new URL(p.url()).searchParams.get('theme') !== 'dark') fail('click: theme not carried')
  const split = await p.evaluate(() => [...document.querySelectorAll('.pane')].map(e => Math.round(e.getBoundingClientRect().width)))
  if (split[0] !== 720 || split[1] !== 720) fail(`split widths ${split}`)
  // An in-note cross link moves in-app, no reload, and lands on its anchor. Taken from the RS
  // note when it has one, else from any note; #anchor links preferred.
  const cross = [...pages].flatMap(([from, v]) =>
    v.hrefs.filter(h => h.startsWith('/') && new URL(h, base).pathname !== from).map(href => ({ from, href })),
  )
  const rank = c => (c.from === '/broadcast/reed-solomon' ? 0 : 2) + (c.href.includes('#') ? 0 : 1)
  const pick = cross.sort((a, b) => rank(a) - rank(b))[0]
  if (!pick) fail('no cross-note link anywhere on the site')
  else {
    const { from, href: xref } = pick
    if (from !== '/broadcast/reed-solomon') {
      await p.click(`a[data-leaf="${from}"]`)
      await settle(p, { doc: from.slice(1) })
    }
    const target = new URL(xref, base)
    // "Builds on" links carry the pinned theme; links in the body do not.
    await p.locator(`[data-reader] article a[href="${xref}"], [data-reader] article a[href="${xref}?theme=dark"]`).first().click()
    await settle(p, { doc: target.pathname.slice(1) })
    const at = await p.evaluate(() => {
      const id = decodeURIComponent(location.hash.slice(1))
      const el = id ? document.getElementById(id) : null
      const reader = document.querySelector('[data-reader]')
      return { spa: window.__spa, top: el ? el.getBoundingClientRect().top - reader.getBoundingClientRect().top : null, scroll: reader.scrollTop, id }
    })
    if (at.spa !== 1) fail('cross link reloaded the page')
    if (at.id && (at.top === null || at.top < 0 || at.top > 200)) fail(`cross link anchor at ${at.top}px from the reader top`)
    if (!at.id && at.scroll !== 0) fail(`cross link opened mid-note (scrollTop ${at.scroll})`)
    report.crossLink = `${from} → ${xref}`
    await p.goBack()
    if (from !== '/broadcast/reed-solomon') await p.goBack()
    await settle(p, { doc: 'broadcast/reed-solomon' })
  }
  await p.keyboard.press('Escape')
  await p.waitForFunction(() => document.getElementById('root').dataset.page === 'landing')
  await settle(p)
  if (new URL(p.url()).pathname !== '/') fail(`Esc: at ${p.url()}`)
  const afterEsc = await p.evaluate(() => [document.activeElement?.dataset?.leaf, [...document.querySelectorAll('.pane')].map(e => Math.round(e.getBoundingClientRect().width))])
  if (afterEsc[0] !== '/broadcast/reed-solomon') fail(`Esc: focus on ${afterEsc[0]}`)
  if (afterEsc[1][1] !== 0) fail(`Esc: reader still ${afterEsc[1][1]}px wide`)
  await p.keyboard.press('j')
  await p.keyboard.press('ArrowDown')
  await p.keyboard.press('k')
  const focused = await p.evaluate(() => document.activeElement?.dataset?.leaf)
  if (focused !== '/broadcast/2d-reed-solomon') fail(`j/k: focus on ${focused}`)
  await p.keyboard.press('Enter')
  await settle(p, { doc: 'broadcast/2d-reed-solomon' })
  await p.click('.wordmark')
  await p.waitForFunction(() => document.getElementById('root').dataset.page === 'landing')
  // Unknown routes render a quiet not-found, never a crash.
  await p.goto(base + '/nope/nothing')
  await p.waitForSelector('#root[data-page="not-found"]')
  await p.close()

  // ── INP on a phone, 4× CPU throttle, the largest notes ────────────────────
  const m = watch(await browser.newPage({ viewport: { width: 390, height: 844 }, deviceScaleFactor: 3, hasTouch: true }))
  const cdp = await m.context().newCDPSession(m)
  await m.goto(base + '/')
  await settle(m)
  await cdp.send('Emulation.setCPUThrottlingRate', { rate: 4 })
  await m.evaluate(() => {
    window.__inp = []
    new PerformanceObserver(l => l.getEntries().forEach(e => e.interactionId && window.__inp.push(e.duration))).observe({ type: 'event', durationThreshold: 0, buffered: true })
  })
  const inp = []
  // Spotlight toggles restyle all 27 rows at once: the costliest tree-only interaction.
  for (const r of ['pqai', 'classical', 'classical']) {
    await m.tap(`.spotlight-toggle[data-regime="${r}"]`)
    await settle(m)
  }
  for (const leaf of ['/benchmarks/shadow-simnet', '/pqai/roadmap', '/broadcast/framework']) {
    await m.locator(`a[data-leaf="${leaf}"]`).scrollIntoViewIfNeeded()
    await m.tap(`a[data-leaf="${leaf}"]`)
    await settle(m, { doc: leaf.slice(1) })
    await m.tap('.back')
    await m.waitForFunction(() => document.getElementById('root').dataset.page === 'landing')
    await settle(m)
    const back = await m.evaluate(() => document.activeElement?.dataset?.leaf)
    if (back !== leaf) fail(`phone ← Tree: focus on ${back}, want ${leaf}`)
  }
  inp.push(...(await m.evaluate(() => window.__inp)))
  report.inpAll = inp.map(Math.round)
  report.inpMs = Math.max(...inp)
  report.interactions = inp.length
  if (inp.length < 9) fail(`INP: only ${inp.length} interactions observed, want ≥ 9`)
  if (!(report.inpMs <= 50)) fail(`INP ${report.inpMs} ms > 50 ms (390×844, 4× CPU)`)
  await m.close()
} catch (e) {
  fail(`aborted: ${e.message.split("\n")[0]}`)
} finally {
  await browser.close()
  close()
}

for (const e of errors) fail(e)
await mkdir('e2e-report', { recursive: true })
await writeFile('e2e-report/walk.json', JSON.stringify({ ...report, fails }, null, 2))
console.log(JSON.stringify(report))
for (const f of fails) console.log(`FAIL ${f}`)
console.log(fails.length ? `FAIL (${fails.length})` : 'PASS')
process.exitCode = fails.length ? 1 : 0
