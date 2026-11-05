import config from '../vite.config'

// Local verification only: do not copy the large assessed history or replace release artifacts.
export default {
  ...config,
  build: { outDir: '.codex-tmp/kline-replay-build', copyPublicDir: false },
}
