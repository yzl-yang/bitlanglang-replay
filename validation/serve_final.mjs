import { createServer } from 'node:http'
import { createReadStream, statSync } from 'node:fs'
import { extname, join, normalize } from 'node:path'
import { fileURLToPath } from 'node:url'

const root = join(fileURLToPath(new URL('.', import.meta.url)), '..')
const mime = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
}

createServer((request, response) => {
  const url = new URL(request.url, 'http://127.0.0.1')
  const relative = decodeURIComponent(url.pathname).replace(/^\/+/, '') || 'index.html'
  const base = relative.startsWith('data/history-v2/') ? join(root, 'public-runtime') : join(root, 'dist')
  let path = normalize(join(base, relative))
  try {
    if (statSync(path).isDirectory()) path = join(path, 'index.html')
    const stat = statSync(path)
    response.writeHead(200, {
      'Content-Type': mime[extname(path)] ?? 'application/octet-stream',
      'Content-Length': stat.size,
      'Cache-Control': 'no-store',
    })
    createReadStream(path).pipe(response)
  } catch {
    response.writeHead(404)
    response.end('not found')
  }
}).listen(4175, '127.0.0.1', () => console.log('http://127.0.0.1:4175'))
