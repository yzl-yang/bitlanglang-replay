import { defineConfig, type Plugin } from 'vite'
import react from '@vitejs/plugin-react'
import { existsSync, readdirSync, unlinkSync } from 'node:fs'
import { resolve } from 'node:path'

const assessedTradeAssetRelativePath = 'src/data/trades-all.assessed.json'

/**
 * Vite normally leaves a missing `new URL(..., import.meta.url)` unchanged and
 * only warns.  That would turn a missing assessed publication into a broken
 * runtime URL, so the production build has an explicit fail-closed resolver
 * gate.  It is build-only: TypeScript and Vitest remain runnable before the
 * final assessment is published.
 */
export function requireAssessedTradeAsset(): Plugin {
  let root = ''
  return {
    name: 'require-assessed-trade-asset',
    apply: 'build',
    configResolved(config) {
      root = config.root.replace(/\\/g, '/')
    },
    async buildStart() {
      const id = `${root}/${assessedTradeAssetRelativePath}`
      const resolved = await this.resolve(id, undefined, { skipSelf: true })
      if (!resolved || resolved.external) {
        this.error(
          `Missing assessed frontend trade asset: ${assessedTradeAssetRelativePath}. `
          + 'Run validation/publish_assessed_trade_dataset.py after the full assessment passes.',
        )
      }
    },
  }
}

/**
 * frame.json is an audit/validation manifest. The browser only consumes the
 * published index, chunk arrays and overview arrays, so omit these 774
 * manifests from the deploy artifact while keeping them in public-runtime.
 */
export function excludeDeploymentOnlyHistoryManifests(): Plugin {
  let outDir = ''
  return {
    name: 'exclude-deployment-only-history-manifests',
    apply: 'build',
    configResolved(config) {
      outDir = resolve(config.root, config.build.outDir)
    },
    writeBundle() {
      const historyRoot = resolve(outDir, 'data', 'history-v2')
      if (!existsSync(historyRoot)) return
      for (const symbol of readdirSync(historyRoot, { withFileTypes: true })) {
        if (!symbol.isDirectory()) continue
        const symbolRoot = resolve(historyRoot, symbol.name)
        for (const timeframe of readdirSync(symbolRoot, { withFileTypes: true })) {
          if (!timeframe.isDirectory()) continue
          const manifest = resolve(symbolRoot, timeframe.name, 'frame.json')
          if (existsSync(manifest)) unlinkSync(manifest)
        }
      }
    },
  }
}

export default defineConfig({
  plugins: [react(), requireAssessedTradeAsset(), excludeDeploymentOnlyHistoryManifests()],
  // Only the validated progressive runtime surface is copied into dist.
  // Multi-gigabyte legacy source files remain under public/data/history for
  // repair and audit scripts, but are never duplicated into a delivery build.
  publicDir: 'public-runtime',
  server: {
    host: '127.0.0.1', port: 4173,
    // Immutable history and prior artifacts are large. Watching them can saturate
    // Windows filesystem I/O before Vite serves its first transformed module.
    watch: { ignored: ['**/public-runtime/**', '**/public/**', '**/archive/**', '**/dist/**', '**/dist-pages/**', '**/.codex-tmp/**', '**/validation/**'] },
  },
  preview: { host: '127.0.0.1', port: 4173 },
})
