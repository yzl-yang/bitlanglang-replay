import http from 'node:http'
import { createReadStream, statSync } from 'node:fs'
import { resolve, extname, sep } from 'node:path'
import { fileURLToPath } from 'node:url'

const root = fileURLToPath(new URL('../', import.meta.url))
const app = resolve(root, '.codex-tmp/kline-replay-build')
const assets = resolve(root, 'public-runtime')
const mime = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.json': 'application/json', '.png': 'image/png', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.webp': 'image/webp', '.svg': 'image/svg+xml', '.woff2': 'font/woff2', '.ico': 'image/x-icon' }
const port = Number(process.env.KLINE_PREVIEW_PORT || 4186)

function lookup(base, relative) {
  const file = resolve(base, relative)
  if (!file.startsWith(base + sep)) return null
  try { const stat = statSync(file); return stat.isFile() ? { file, stat } : null } catch { return null }
}
http.createServer((req, res) => {
  if (req.method !== 'GET' && req.method !== 'HEAD') { res.writeHead(405); res.end(); return }
  let pathname
  try { pathname = decodeURIComponent(new URL(req.url, 'http://localhost').pathname) } catch { res.writeHead(400); res.end(); return }
  const relative = pathname.replace(/^\/+/, '') || 'index.html'
  // Only the dedicated build and runtime public assets are served. No workspace files.
  const found = lookup(app, relative) || lookup(assets, relative) || (!extname(relative) && !relative.startsWith('api/') ? lookup(app, 'index.html') : null)
  if (!found) { res.writeHead(404, { 'Content-Type': 'text/plain' }); res.end('Not Found'); return }
  res.writeHead(200, { 'Content-Type': mime[extname(found.file)] || 'application/octet-stream', 'Content-Length': found.stat.size, 'Cache-Control': 'no-cache', 'X-Content-Type-Options': 'nosniff' })
  if (req.method === 'HEAD') { res.end(); return }
  const stream = createReadStream(found.file)
  stream.on('error', () => res.destroy())
  res.on('close', () => stream.destroy())
  stream.pipe(res)
}).listen(port, '127.0.0.1', () => console.log(`K-line local preview: http://127.0.0.1:${port}/`))
