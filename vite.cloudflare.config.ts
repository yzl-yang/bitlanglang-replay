import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import { excludeDeploymentOnlyHistoryManifests, requireAssessedTradeAsset } from './vite.config'

/**
 * Cloudflare Pages receives only the small application shell. The history-v2
 * tree is published separately to R2 as gzip files and is served through the
 * Pages Function under /data/.
 */
export default defineConfig({
  plugins: [react(), requireAssessedTradeAsset(), excludeDeploymentOnlyHistoryManifests()],
  publicDir: 'public-pages',
  build: {
    outDir: 'dist-pages',
    emptyOutDir: true,
  },
})
