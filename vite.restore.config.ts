import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import { requireAssessedTradeAsset } from './vite.config'

// Read existing historical candles without copying the multi-GB cache.
// This local-only configuration never uploads to Pages or R2.
const proxy = {
  '/data/': {
    target: 'https://replay123.pages.dev',
    changeOrigin: true,
  },
}

export default defineConfig({
  plugins: [react(), requireAssessedTradeAsset()],
  publicDir: 'public-pages',
  server: { host: '127.0.0.1', port: 4173, proxy },
  preview: { host: '127.0.0.1', port: 4173, proxy },
  build: { outDir: 'dist-restore' },
})
