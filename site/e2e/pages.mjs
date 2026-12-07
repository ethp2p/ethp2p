// The GitHub Pages walk: serves dist/ the way Pages serves a project site — mounted at /ethp2p/,
// the bare /ethp2p redirected to /ethp2p/, a miss answered with 404.html and status 404 — and
// checks that the SPA boots, deep-links, cross-links and closes entirely under the base.
// Run after `VITE_BASE=/ethp2p/ pnpm run build`: `node e2e/pages.mjs`.
import { createServer } from 'node:http'
import { existsSync, readFileSync, statSync } from 'node:fs'
import { extname, join, normalize } from 'node:path'
import { chromium } from 'playwright'
import { settle } from './serve.mjs'

const BASE = '/ethp2p/'
const DIST = new URL('../dist/', import.meta.url).pathname
const TYPES = { '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css', '.woff2': 'font/woff2', '.svg': 'image/svg+xml', '.json': 'application/json' }

const fails = []
const fail = msg => fails.push(msg)

const index = readFileSync(join(DIST, 'index.html'), 'utf8')
if (!index.includes(`${BASE}assets/`)) {
  console.log(`FAIL dist/ was not built for ${BASE} (run VITE_BASE=${BASE} pnpm run build)`)
  process.exit(1)
}
if (readFileSync(join(DIST, '404.html'), 'utf8') !== index) fail('dist/404.html is not dist/index.html')

const server = createServer((req, res) => {
  const path = decodeURIComponent(new URL(req.url, 'http://x').pathname)
  if (path === BASE.slice(0, -1)) {
    res.writeHead(301, { location: BASE }).end()
    return
  }
  if (!path.startsWith(BASE)) {
    res.writeHead(404, { 'content-type': 'text/plain' }).end('not this project')
    return
  }
  let file = normalize(join(DIST, path.slice(BASE.length)))
  if (!file.startsWith(DIST)) return res.writeHead(403).end()
  if (existsSync(file) && statSync(file).isDirectory()) file = join(file, 'index.html')
  if (existsSync(file) && statSync(file).isFile()) {
    res.writeHead(200, { 'content-type': TYPES[extname(file)] ?? 'application/octet-stream' }).end(readFileSync(file))
    return
  }
  res.writeHead(404, { 'content-type': 'text/html' }).end(readFileSync(join(DIST, '404.html')))
})
await new Promise(r => server.listen(0, '127.0.0.1', r))
const origin = `http://127.0.0.1:${server.address().port}`
const report = {}

const browser = await chromium.launch()
try {
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } })
  // Every request but a deep-linked document (404.html by design) must succeed.
  const bad = []
  page.on('requestfailed', r => bad.push(`${r.url()} failed`))
  page.on('response', r => {
    if (r.status() >= 400 && !(r.request().isNavigationRequest() && r.status() === 404)) bad.push(`${r.status()} ${r.url()}`)
  })
  page.on('pageerror', e => bad.push(`page error: ${e.message}`))

  // Landing, with and without the trailing slash.
  for (const entry of [BASE, BASE.slice(0, -1)]) {
    const res = await page.goto(origin + entry)
    await settle(page)
    const r = await page.evaluate(() => ({
      path: location.pathname,
      kind: document.getElementById('root').dataset.page,
      leaves: [...document.querySelectorAll('a[data-leaf]')].map(a => a.getAttribute('href')),
      home: document.querySelector('.wordmark').getAttribute('href'),
      title: document.title,
    }))
    if (res.status() !== 200 || r.path !== BASE || r.kind !== 'landing') fail(`${entry}: status ${res.status()}, at ${r.path}, ${r.kind}`)
    if (r.leaves.length !== 27 || r.leaves.some(h => !h.startsWith(BASE))) fail(`${entry}: ${r.leaves.length} leaves, outside the base: ${r.leaves.filter(h => !h.startsWith(BASE)).join(' ')}`)
    if (r.home !== BASE) fail(`${entry}: wordmark → ${r.home}`)
    if (r.title !== 'ethp2p research program') fail(`${entry}: title "${r.title}"`)
    report.leaves = r.leaves
  }

  // Every leaf as a cold deep link: 404.html boots the app, which renders the note.
  let links = 0
  for (const href of report.leaves) {
    const res = await page.goto(origin + href)
    const doc = href.slice(BASE.length)
    await settle(page, { doc })
    const r = await page.evaluate(() => ({
      kind: document.getElementById('root').dataset.page,
      current: document.querySelector('a[data-leaf][aria-current="page"]')?.getAttribute('href'),
      inDoc: [...document.querySelectorAll('[data-reader] a[href]')].map(a => a.getAttribute('href')).filter(h => !/^[a-z][a-z0-9+.-]*:/i.test(h) && !h.startsWith('#')),
    }))
    if (res.status() !== 404 || r.kind !== 'leaf' || r.current !== href) fail(`${href}: status ${res.status()}, ${r.kind}, current ${r.current}`)
    for (const h of r.inDoc) if (!h.startsWith(BASE)) fail(`${href}: in-app link ${h} is outside ${BASE}`)
    links += r.inDoc.length
  }
  report.deepLinks = report.leaves.length
  report.inAppLinks = links

  // A cross-link in a note, then the wordmark, then Back: in-app moves, never a reload.
  await page.goto(origin + `${BASE}broadcast/reed-solomon`)
  await settle(page, { doc: 'broadcast/reed-solomon' })
  await page.evaluate(() => (window.__alive = true))
  const cross = page.locator(`[data-reader] article a[href^="${BASE}"]`).first()
  const to = await cross.getAttribute('href')
  await cross.click()
  await settle(page, { doc: new URL(to, origin).pathname.slice(BASE.length) })
  if (new URL(page.url()).pathname !== new URL(to, origin).pathname) fail(`cross-link → ${page.url()}, want ${to}`)
  await page.click('.wordmark')
  await page.waitForSelector('#root[data-page="landing"]')
  if (new URL(page.url()).pathname !== BASE) fail(`wordmark → ${page.url()}`)
  await page.goBack()
  await settle(page, { doc: new URL(to, origin).pathname.slice(BASE.length) })
  if (!(await page.evaluate(() => window.__alive === true))) fail('in-app moves reloaded the page')
  report.crossLink = `${BASE}broadcast/reed-solomon → ${to}`

  // The theme rides along under the base.
  await page.goto(origin + `${BASE}?theme=dark`)
  await settle(page)
  const themed = await page.getAttribute('a[data-leaf]', 'href')
  if (!themed.startsWith(BASE) || !themed.endsWith('?theme=dark')) fail(`themed leaf href ${themed}`)

  // A miss under the base is the app's not-found, linking home under the base.
  await page.goto(origin + `${BASE}no/such`)
  await settle(page)
  const nf = await page.evaluate(() => ({ kind: document.getElementById('root').dataset.page, home: document.querySelector('.pane-reader a')?.getAttribute('href') }))
  if (nf.kind !== 'not-found' || nf.home !== BASE) fail(`${BASE}no/such: ${nf.kind}, home ${nf.home}`)

  // A same-origin link outside the base (a sibling project) is left to the browser.
  await page.goto(origin + BASE)
  await settle(page)
  await page.evaluate(() => {
    const a = Object.assign(document.createElement('a'), { href: '/sibling/', textContent: 'sibling' })
    a.id = 'sibling'
    document.querySelector('.stage').append(a)
  })
  await Promise.all([page.waitForURL(`${origin}/sibling/`), page.click('#sibling')])
  if ((await page.textContent('body')) !== 'not this project') fail('a link outside the base was intercepted')

  for (const b of bad) fail(b)
} finally {
  await browser.close()
  server.close()
}

delete report.leaves
console.log(JSON.stringify(report))
for (const f of fails) console.log(`FAIL ${f}`)
console.log(fails.length ? `FAIL (${fails.length})` : 'PASS')
process.exitCode = fails.length ? 1 : 0
