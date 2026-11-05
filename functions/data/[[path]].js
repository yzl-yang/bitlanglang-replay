const DATA_PREFIX = '/data/'
const HISTORY_PREFIX = 'history-v2/'

function getRequestedKey(request) {
  const pathname = new URL(request.url).pathname
  if (!pathname.startsWith(DATA_PREFIX)) return null

  const requestedPath = decodeURIComponent(pathname.slice(DATA_PREFIX.length))
  if (
    !requestedPath
    || requestedPath.startsWith('/')
    || requestedPath.includes('..')
    || requestedPath.includes('\\')
    || !requestedPath.startsWith(HISTORY_PREFIX)
  ) {
    return null
  }

  return requestedPath.endsWith('.gz') ? requestedPath : `${requestedPath}.gz`
}

export async function onRequest(context) {
  if (context.request.method !== 'GET' && context.request.method !== 'HEAD') {
    return new Response('Method Not Allowed', {
      status: 405,
      headers: { Allow: 'GET, HEAD' },
    })
  }

  const key = getRequestedKey(context.request)
  if (!key) return new Response('Not Found', { status: 404 })

  const object = await context.env.HISTORY_BUCKET.get(key)
  if (!object) return new Response('Not Found', { status: 404 })

  const headers = new Headers()
  headers.set('Content-Type', 'application/json')
  headers.set('Cache-Control', 'public, max-age=31536000, immutable')
  if (object.httpEtag) headers.set('ETag', object.httpEtag)

  if (object.httpEtag && context.request.headers.get('If-None-Match') === object.httpEtag) {
    return new Response(null, { status: 304, headers })
  }

  if (context.request.method === 'HEAD') return new Response(null, { headers })

  // Keep the compact .json.gz representation in R2, but return plain JSON at
  // the edge. This preserves the normal browser `fetch(...).json()` contract
  // even when an intermediate proxy does not honor Content-Encoding.
  const body = typeof DecompressionStream === 'function'
    ? object.body.pipeThrough(new DecompressionStream('gzip'))
    : object.body
  return new Response(body, { headers })
}
