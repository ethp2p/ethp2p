// Screenshots for visual review → .preview-shots/. Run after `pnpm build`.
import { mkdir } from 'node:fs/promises'
import { resolve } from 'node:path'
import { chromium } from 'playwright'
import { serve, settle } from './serve.mjs'

const OUT = resolve('.preview-shots')
const SHOTS = [
  ['landing-1440-light', 1440, 900, '/?theme=light'],
  ['landing-1440-dark', 1440, 900, '/?theme=dark'],
  ['spotlight-pqai-1440-light', 1440, 900, '/?theme=light', 'pqai'],
  ['spotlight-pqai-1440-dark', 1440, 900, '/?theme=dark', 'pqai'],
  ['spotlight-classical-1440-light', 1440, 900, '/?theme=light', 'classical'],
  ['spotlight-pqai-900-light', 900, 800, '/broadcast/reed-solomon?theme=light', 'pqai'],
  ['spotlight-pqai-mobile-dark', 390, 844, '/?theme=dark', 'pqai'],
  ['spotlight-classical-600-light', 600, 800, '/?theme=light', 'classical'],
  ['rs-1440-light', 1440, 900, '/broadcast/reed-solomon?theme=light'],
  ['rs-1440-dark', 1440, 900, '/broadcast/reed-solomon?theme=dark'],
  ['bench-1440-light', 1440, 900, '/benchmarks/shadow-simnet?theme=light'],
  ['bench-1440-dark', 1440, 900, '/benchmarks/shadow-simnet?theme=dark'],
  ['proposal-1440-light', 1440, 900, '/adoption/execution-payloads?theme=light'],
  ['proposal-1440-dark', 1440, 900, '/pqai/roadmap?theme=dark'],
  ['split-1536-light', 1536, 864, '/benchmarks/faulty-mesh?theme=light'],
  ['split-1024-light', 1024, 768, '/benchmarks/shadow-simnet?theme=light'],
  ['landing-1024-light', 1024, 768, '/?theme=light'],
  ['landing-1920-light', 1920, 1080, '/?theme=light'],
  ['landing-900-dark', 900, 800, '/?theme=dark'],
  ['overview-1280-light', 1280, 800, '/foundations/overview?theme=light'],
  ['split-900-light', 900, 800, '/transport/quic?theme=light'],
  ['split-900-dark', 900, 800, '/broadcast/framework?theme=dark'],
  ['mobile-landing-light', 390, 844, '/?theme=light'],
  ['mobile-landing-dark', 390, 844, '/?theme=dark'],
  ['mobile-reader-light', 390, 844, '/broadcast/reed-solomon?theme=light'],
  ['mobile-reader-dark', 390, 844, '/benchmarks/faulty-mesh?theme=dark'],
]
const only = process.argv[2]

await mkdir(OUT, { recursive: true })
const { base, close } = await serve()
const browser = await chromium.launch()
try {
  // An optional fifth field turns on that regime spotlight before the shot.
  for (const [name, w, h, path, spotlight] of SHOTS) {
    if (only && !name.includes(only)) continue
    const page = await browser.newPage({ viewport: { width: w, height: h }, deviceScaleFactor: 2 })
    await page.goto(base + path)
    await settle(page)
    if (spotlight) {
      await page.click(`.spotlight-toggle[data-regime="${spotlight}"]`)
      await settle(page)
    }
    await page.screenshot({ path: `${OUT}/${name}.png` })
    console.log(`${OUT}/${name}.png`)
    await page.close()
  }
} finally {
  await browser.close()
  close()
}
