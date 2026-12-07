// Starts `vite preview` on a free port it owns (--strictPort), so a walk never talks to a server
// it didn't start. Run after `pnpm build`.
import { spawn } from 'node:child_process'
import { createServer } from 'node:net'

const freePort = () =>
  new Promise((resolve, reject) => {
    const srv = createServer()
    srv.listen(0, '127.0.0.1', () => {
      const { port } = srv.address()
      srv.close(() => resolve(port))
    })
    srv.on('error', reject)
  })

export async function serve() {
  const port = await freePort()
  const server = spawn('node_modules/.bin/vite', ['preview', '--host', '127.0.0.1', '--port', String(port), '--strictPort'], {
    stdio: ['ignore', 'pipe', 'inherit'],
  })
  await new Promise((resolve, reject) => {
    server.stdout.on('data', d => {
      if (String(d).includes(String(port))) resolve()
    })
    server.on('exit', code => reject(new Error(`vite preview exited with ${code}`)))
  })
  return { base: `http://127.0.0.1:${port}`, close: () => server.kill() }
}

/** Waits for the app to settle: fonts loaded, and on a leaf, its doc rendered. */
export async function settle(page, { doc } = {}, timeout = 8000) {
  await page.waitForSelector('#root[data-page]')
  if (doc) await page.waitForSelector(`#root[data-doc="${doc}"] article[data-doc-id="${doc}"]`, { timeout })
  else if ((await page.getAttribute('#root', 'data-page')) === 'leaf') await page.waitForSelector('#root[data-doc] article[data-doc-id]')
  await page.evaluate(() => document.fonts.ready)
  // The split's slide and the reader's fade (≤ 510 ms) must finish before a screenshot.
  await page.waitForFunction(() => document.getAnimations().every(a => a.playState !== 'running'))
}
