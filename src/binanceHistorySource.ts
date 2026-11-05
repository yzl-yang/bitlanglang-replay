import { loadClosedFrame, type FuturesSymbol } from './binanceReplay'
import { aggregateReplay, MINUTE, requireCoverage } from './replayEngine'
import type { Candle, HistoryChunk, HistoryIndex, Timeframe } from './types'

export const REPLAY_TIMEFRAMES: Timeframe[] = ['1m', '5m', '15m', '1h', '4h', '12h', '1d']
export const REPLAY_FRAME_MINUTES: Record<Timeframe, number> = { '1m': 1, '5m': 5, '15m': 15, '1h': 60, '4h': 240, '12h': 720, '1d': 1440 }
const PREFIX = 'binance-usdm:'
const manifestCache = new Map<string, HistoryIndex['symbols'][string]>()

/** Public market metadata adapted to the existing progressive history loader's manifest. */
export function createBinanceHistoryIndex(markets: FuturesSymbol[], requested: string[], now: number): HistoryIndex {
  const end = Math.floor(now / MINUTE) * MINUTE
  const entries: HistoryIndex['symbols'] = {}
  for (const symbol of new Set(requested)) {
    const market = markets.find(m => m.symbol === symbol)
    if (!market) continue
    const cacheKey = `${symbol}:${market.onboardDate}:${end}`
    const cached = manifestCache.get(cacheKey)
    if (cached) { entries[symbol] = cached; continue }
    const start = Math.ceil(Math.max(Date.UTC(2019, 8, 1), market.onboardDate || 0) / MINUTE) * MINUTE
    entries[symbol] = {
      source: 'binance-usdm', marketSymbol: symbol, requestedStart: new Date(start).toISOString(), requestedEnd: new Date(end).toISOString(), listingTime: new Date(start).toISOString(), errors: [],
      timeframes: Object.fromEntries(REPLAY_TIMEFRAMES.map(tf => {
        const interval = REPLAY_FRAME_MINUTES[tf] * MINUTE
        const chunkWidth = 499 * interval
        const first = Math.ceil(start / interval) * interval, last = Math.floor(end / interval) * interval
        const chunks: HistoryChunk[] = []
        for (let at = Math.floor(first / chunkWidth) * chunkWidth; at < last; at += chunkWidth) {
          const from = Math.max(first, at), to = Math.min(last, at + chunkWidth)
          chunks.push({ index: chunks.length, file: `${PREFIX}${encodeURIComponent(symbol)}:${tf}:${from}:${to}`, count: (to - from) / interval, start: new Date(from).toISOString(), end: new Date(to - interval).toISOString(), byteLength: 0, sha256: '' })
        }
        return [tf, {
        provider: { kind: 'binance-usdm', symbol }, status: 'available', file: null, storageVersion: 2,
        intervalSeconds: REPLAY_FRAME_MINUTES[tf] * 60, count: Math.ceil((end - start) / (REPLAY_FRAME_MINUTES[tf] * MINUTE)),
        start: new Date(start).toISOString(), end: new Date(end - MINUTE).toISOString(), chunks,
        }]
      })),
    }
    manifestCache.set(cacheKey, entries[symbol])
    if (manifestCache.size > 100) manifestCache.delete(manifestCache.keys().next().value!)
  }
  return { version: 'binance-usdm-live-catalog', timeframes: REPLAY_TIMEFRAMES, symbols: entries }
}

export function isBinanceHistoryChunk(chunk: HistoryChunk) { return chunk.file.startsWith(PREFIX) }
export async function loadBinanceHistoryChunk(chunk: HistoryChunk, signal: AbortSignal, priority = 0): Promise<Candle[]> {
  const match = /^binance-usdm:([^:]+):([^:]+):(\d+):(\d+)$/.exec(chunk.file)
  if (!match) throw new Error('币安历史分块描述无效')
  if (signal.aborted) throw new DOMException('已取消', 'AbortError')
  const interval = REPLAY_FRAME_MINUTES[match[2] as Timeframe] * MINUTE
  const rows = await loadClosedFrame(decodeURIComponent(match[1]), match[2], interval, Number(match[3]), Number(match[4]), priority)
  if (signal.aborted) throw new DOMException('已取消', 'AbortError')
  return rows.map(row => ({ ...row, time: row.time / 1000, replaySourceEnd: (row.time + interval) / 1000, replayComplete: true }))
}

/** The shared chart, drawings, volume and indicators receive this projection, never raw future minutes. */
export function projectReplayHistory(candles: Candle[], timeframe: Timeframe, cutoff: number, listingStart?: number): Candle[] {
  const interval = REPLAY_FRAME_MINUTES[timeframe] * 60
  if (!candles.length) return []
  // Fixed network pages need not align to a chart period. Drop the incomplete leading bucket.
  const closed = candles.filter(c => c.replayComplete && c.replaySourceEnd !== undefined && c.replaySourceEnd <= cutoff)
  const minutes = candles.filter(c => c.replaySourceEnd === undefined).sort((a, b) => a.time - b.time)
  const firstCompleteBucket = minutes.length ? (minutes[0].time === listingStart ? Math.floor(minutes[0].time / interval) : Math.ceil(minutes[0].time / interval)) * interval : cutoff
  const source = minutes.filter(c => c.time >= firstCompleteBucket && c.time + 60 <= cutoff)
  if (source.length) requireCoverage(source.map(c => ({ ...c, time: c.time * 1000 })), source[0].time * 1000, (source[source.length - 1].time + 60) * 1000)
  const partial = aggregateReplay(source.map(c => ({ ...c, time: c.time * 1000 })), REPLAY_FRAME_MINUTES[timeframe], cutoff * 1000)
    .map(c => ({ time: c.time / 1000, open: c.open, high: c.high, low: c.low, close: c.close, volume: c.volume, replaySourceEnd: c.sourceEnd / 1000, replayComplete: c.complete }))
  return [...new Map([...closed, ...partial].map(c => [c.time, c])).values()].sort((a, b) => a.time - b.time)
}
