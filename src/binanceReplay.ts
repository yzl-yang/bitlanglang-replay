import { MINUTE, type MinuteBar } from './replayEngine'
import { isReplayContract } from './replaySymbolCatalog'

export interface FuturesSymbol { symbol: string; baseAsset: string; quoteAsset: string; contractType: string; status: string; onboardDate: number; filters?: Array<{ filterType: string; tickSize?: string }> }
// Public market data only. No credentials or live order endpoints.
const BASE = 'https://fapi.binance.com/fapi/v1'
let nextRequest = 0
const delay = (ms: number) => new Promise(resolve => setTimeout(resolve, ms))
let activeRequests = 0, queueTimer: ReturnType<typeof setTimeout> | undefined
const requestQueue: { priority: number; resolve: (release: () => void) => void }[] = []
function pumpRequests() {
  if (queueTimer || activeRequests >= 3 || !requestQueue.length) return
  const wait = nextRequest - Date.now()
  if (wait > 0) { queueTimer = setTimeout(() => { queueTimer = undefined; pumpRequests() }, wait); return }
  requestQueue.sort((a, b) => a.priority - b.priority)
  const job = requestQueue.shift()!
  activeRequests++; nextRequest = Date.now() + 350
  job.resolve(() => { activeRequests--; pumpRequests() })
  pumpRequests()
}
function requestSlot(priority: number) { return new Promise<() => void>(resolve => { requestQueue.push({ priority, resolve }); pumpRequests() }) }
async function request<T>(path: string, priority = 0): Promise<T> {
  const run = async () => {
    for (let attempt = 0; attempt < 4; attempt++) {
      const release = await requestSlot(priority)
      const controller = new AbortController()
      const timeout = setTimeout(() => controller.abort(), 20_000)
      try {
      let response: Response
      try { response = await fetch(`${BASE}/${path}`, { signal: controller.signal }) }
      catch { if (attempt < 3) { await delay(1000 * 2 ** attempt); continue }; throw new Error('币安行情连接失败，请检查网络后重试') }
      if (response.status === 418 || response.status === 429) {
        const retryAfter = response.headers.get('Retry-After') || '60'
        const wait = Number.isFinite(Number(retryAfter)) ? Number(retryAfter) * 1000 : Date.parse(retryAfter) - Date.now()
        nextRequest = Date.now() + Math.max(60_000, Number.isFinite(wait) ? wait : 60_000)
        throw new Error('币安请求限流，已停止请求；请稍后重试')
      }
      if (response.status >= 500 && attempt < 3) { await delay(1000 * 2 ** attempt); continue }
      if (!response.ok) throw new Error(`币安行情请求失败 (${response.status})`)
      return await response.json() as T
      } finally { clearTimeout(timeout); release() }
    }
    throw new Error('币安行情暂时不可用')
  }
  return run()
}
let catalog: { at: number; rows: FuturesSymbol[] } | undefined
const firstMinutes = new Map<string, number>()
export async function loadReplayBounds(symbol: string) {
  const encoded = encodeURIComponent(symbol)
  let first = firstMinutes.get(symbol)
  if (first === undefined) {
    const rows = parseMinutes(await request<unknown>(`klines?symbol=${encoded}&interval=1m&startTime=0&limit=1`))
    if (!rows.length) throw new Error(`${symbol} 暂无可用行情`)
    first = rows[0].time
    firstMinutes.set(symbol, first)
  }
  const rows = parseMinutes(await request<unknown>(`klines?symbol=${encoded}&interval=1m&limit=2`))
  const closed = rows.filter(row => row.time + MINUTE <= Date.now())
  if (!closed.length) throw new Error(`${symbol} 暂无已完成的分钟行情`)
  return { first: first / 1000, latest: (closed[closed.length - 1].time + MINUTE) / 1000 }
}
let catalogPending: Promise<FuturesSymbol[]> | undefined
export function loadSymbols(): Promise<FuturesSymbol[]> {
  if (catalog && Date.now() - catalog.at < 300_000) return Promise.resolve(catalog.rows)
  if (catalogPending) return catalogPending
  catalogPending = request<{ symbols: FuturesSymbol[] }>('exchangeInfo').then(data => {
    if (!Array.isArray(data.symbols)) throw new Error('币安合约列表格式错误')
    const rows = data.symbols.filter(isReplayContract).sort((a, b) => a.symbol.localeCompare(b.symbol))
    catalog = { at: Date.now(), rows }
    return rows
  }).finally(() => { catalogPending = undefined })
  return catalogPending
}
// Fixed 499-minute pages: request weight 2, deterministic cache keys, shared across panes.
const PAGE = 499 * MINUTE
const memory = new Map<string, MinuteBar[]>()
const inflight = new Map<string, Promise<MinuteBar[]>>()
function remember(key: string, rows: MinuteBar[]) {
  memory.set(key, rows)
  if (memory.size > 160) memory.delete(memory.keys().next().value!)
}
let dbPromise: Promise<IDBDatabase | null> | undefined
function db() {
  return dbPromise ??= new Promise(resolve => {
    if (typeof indexedDB === 'undefined') return resolve(null)
    const req = indexedDB.open('binance-replay-v1', 1)
    req.onupgradeneeded = () => req.result.createObjectStore('pages')
    req.onsuccess = () => resolve(req.result)
    req.onerror = () => resolve(null)
  })
}
async function cachedPage(key: string): Promise<MinuteBar[] | undefined> {
  try {
    const database = await db()
    if (!database) return
    return await new Promise(resolve => {
      const req = database.transaction('pages').objectStore('pages').get(key)
      req.onsuccess = () => resolve(req.result)
      req.onerror = () => resolve(undefined)
    })
  } catch { return undefined }
}
async function savePage(key: string, rows: MinuteBar[]) {
  try {
    const database = await db()
    if (!database) return
    const tx = database.transaction('pages', 'readwrite')
    const store = tx.objectStore('pages')
    store.put(rows, key)
    // Bound disk cache to about 500k minutes. It can always be fetched again.
    const count = store.count()
    count.onsuccess = () => {
      let remaining = count.result - 1000
      if (remaining <= 0) return
      const cursor = store.openCursor()
      cursor.onsuccess = () => { if (cursor.result && remaining-- > 0) { cursor.result.delete(); cursor.result.continue() } }
    }
    tx.onerror = () => { /* quota failure falls back to memory */ }
  } catch { /* cache is optional */ }
}
export function parseMinutes(raw: unknown): MinuteBar[] {
  if (!Array.isArray(raw)) throw new Error('币安 K 线返回格式错误')
  let previous = -1
  return raw.map((r: unknown) => {
    if (!Array.isArray(r)) throw new Error('币安 K 线格式错误')
    const [time, open, high, low, close, volume] = r.slice(0, 6).map(Number)
    if (![time, open, high, low, close, volume].every(Number.isFinite) || time % MINUTE !== 0 || time <= previous || low <= 0 || low > Math.min(open, close) || high < Math.max(open, close) || volume < 0 || Number(r[6]) !== time + MINUTE - 1) throw new Error('币安 K 线校验失败')
    previous = time
    return { time, open, high, low, close, volume }
  })
}
async function page(symbol: string, start: number, neededEnd: number, priority = 0): Promise<MinuteBar[]> {
  const key = `${symbol}:${start}`
  const covered = (rows?: MinuteBar[]) => !!rows?.length && rows[0].time === start && rows[rows.length - 1].time + MINUTE >= neededEnd
  if (covered(memory.get(key))) return memory.get(key)!
  if (inflight.has(key)) {
    const rows = await inflight.get(key)!
    if (covered(rows)) return rows
    // An earlier caller may only have needed the already-closed prefix.
    return page(symbol, start, neededEnd, priority)
  }
  const task = (async () => {
    const saved = await cachedPage(key)
    if (saved) { remember(key, saved); if (covered(saved)) return saved }
    const end = start + PAGE
    const prefix = memory.get(key) ?? []
    const fetchFrom = prefix.length ? prefix[prefix.length - 1].time + MINUTE : start
    const rows = [...prefix, ...parseMinutes(await request<unknown>(`klines?symbol=${encodeURIComponent(symbol)}&interval=1m&startTime=${fetchFrom}&endTime=${end - 1}&limit=499`, priority))]
      .filter(r => r.time >= start && r.time < end && r.time + MINUTE <= Date.now())
    // A closed, contiguous prefix is immutable even in the currently forming page.
    // Reuse only when it covers the caller's requested boundary; gaps stay retryable.
    if (rows.length && rows.every((row, i) => row.time === start + i * MINUTE)) {
      remember(key, rows)
      if (rows.length === 499 && end < Date.now() - MINUTE) void savePage(key, rows)
    }
    return rows
  })().finally(() => inflight.delete(key))
  inflight.set(key, task)
  return task
}
export async function loadMinutes(symbol: string, start: number, end: number, signal?: AbortSignal, priority = 0): Promise<MinuteBar[]> {
  const rows: MinuteBar[] = []
  for (let at = Math.floor(start / PAGE) * PAGE; at < end; at += PAGE) {
    if (signal?.aborted) throw new DOMException('已取消', 'AbortError')
    rows.push(...await page(symbol, at, Math.min(end, at + PAGE), priority))
  }
  return rows.filter(r => r.time >= start && r.time + MINUTE <= end)
}

/** Fetch ahead into the shared cache only. Projection/execution still enforce the replay cutoff. */
export function prefetchReplayMinutes(symbol: string, from: number, signal?: AbortSignal) {
  const end = Math.min(Math.floor(Date.now() / MINUTE) * MINUTE, from + PAGE)
  if (end > from) void loadMinutes(symbol, from, end, signal, 1).catch(() => undefined)
}

const closedFrames = new Map<string, Promise<MinuteBar[]>>()
/** Only closed native candles are eligible; the forming candle always comes from minutes. */
export function loadClosedFrame(symbol: string, timeframe: string, interval: number, start: number, end: number, priority = 0): Promise<MinuteBar[]> {
  const key = `${symbol}:${timeframe}:${start}:${end}`
  const cached = closedFrames.get(key)
  if (cached) return cached
  // Reuse the native page already loaded by a chart (or a prior playback step).
  const prefix = `${symbol}:${timeframe}:`
  for (const [existingKey, existing] of closedFrames) {
    if (!existingKey.startsWith(prefix)) continue
    const [from, to] = existingKey.slice(prefix.length).split(':').map(Number)
    if (from <= start && to >= end) return existing.then(rows => rows.filter(r => r.time >= start && r.time + interval <= end))
  }
  const pending = request<unknown>(`klines?symbol=${encodeURIComponent(symbol)}&interval=${timeframe}&startTime=${start}&endTime=${end - 1}&limit=499`, priority).then(raw => {
    if (!Array.isArray(raw)) throw new Error('币安历史 K 线格式错误')
    const rows = raw.map(r => {
      if (!Array.isArray(r)) throw new Error('币安历史 K 线格式错误')
      const [time, open, high, low, close, volume] = r.slice(0, 6).map(Number)
      if (![time, open, high, low, close, volume].every(Number.isFinite) || time % interval || Number(r[6]) !== time + interval - 1 || low <= 0 || low > Math.min(open, close) || high < Math.max(open, close) || volume < 0) throw new Error('币安历史 K 线校验失败')
      return { time, open, high, low, close, volume }
    }).filter(r => r.time >= start && r.time + interval <= end && r.time + interval <= Date.now())
    if (rows.length !== (end - start) / interval || rows.some((r, i) => r.time !== start + i * interval)) throw new Error('历史 K 线存在缺口，请重试或调整日期')
    return rows
  }).catch(error => { closedFrames.delete(key); throw error })
  closedFrames.set(key, pending)
  if (closedFrames.size > 160) closedFrames.delete(closedFrames.keys().next().value!)
  return pending
}

/** Buffered native history for playback. Only the requested closed window is returned. */
export async function loadReplayWindow(symbol: string, timeframe: string, interval: number, start: number, end: number) {
  const prefix = `${symbol}:${timeframe}:`
  for (const [key, pending] of closedFrames) {
    if (!key.startsWith(prefix)) continue
    const [from, to] = key.slice(prefix.length).split(':').map(Number)
    if (from <= start && to >= end) return (await pending).filter(r => r.time >= start && r.time + interval <= end)
  }
  const bufferedEnd = Math.min(Math.floor(Date.now() / interval) * interval, start + 499 * interval)
  const rows = await loadClosedFrame(symbol, timeframe, interval, start, bufferedEnd)
  return rows.filter(r => r.time >= start && r.time + interval <= end)
}
