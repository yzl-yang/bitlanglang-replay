import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
const M = 60_000, PAGE = 499 * M, start = PAGE * 1000
const raw = (time: number) => [time, '100', '102', '99', '101', '10', time + M - 1]
const fetcher = vi.fn()
beforeEach(() => { vi.resetModules(); vi.useFakeTimers(); fetcher.mockReset(); vi.stubGlobal('fetch', fetcher) })
afterEach(() => { vi.useRealTimers(); vi.unstubAllGlobals() })
async function settle<T>(promise: Promise<T>) { await vi.runAllTimersAsync(); return promise }
describe('Binance replay transport', () => {
  it('buffers playback native bars once and never returns future candles to execution', async () => {
    const { loadReplayWindow } = await import('./binanceReplay')
    const day = 1440 * M, at = 1000 * day
    vi.setSystemTime(at + 1000 * day)
    fetcher.mockImplementation(async (url: string) => {
      const query = new URL(url).searchParams, begin = Number(query.get('startTime')), end = Number(query.get('endTime')) + 1
      return new Response(JSON.stringify(Array.from({ length: (end - begin) / day }, (_, i) => [begin + i * day, '100', '102', '99', '101', '600', begin + (i + 1) * day - 1])))
    })
    for (let i = 0; i < 20; i++) {
      const rows = await settle(loadReplayWindow('BTCUSDT', '1d', day, at + i * day, at + (i + 1) * day))
      expect(rows).toHaveLength(1)
      expect(rows[0].time).toBe(at + i * day)
    }
    expect(fetcher).toHaveBeenCalledTimes(1)
  })
  it('reuses the closed prefix of the latest page and fetches only newly closed minutes', async () => {
    const { loadMinutes } = await import('./binanceReplay')
    vi.setSystemTime(start + 20 * M + 1000)
    fetcher.mockImplementation(async (url: string) => {
      const from = Number(new URL(url).searchParams.get('startTime'))
      const count = Math.max(0, Math.floor((Date.now() - from) / M))
      return new Response(JSON.stringify(Array.from({ length: count }, (_, i) => raw(from + i * M))))
    })
    expect(await settle(loadMinutes('BTCUSDT', start, start + 15 * M))).toHaveLength(15)
    expect(await settle(loadMinutes('BTCUSDT', start + 15 * M, start + 20 * M))).toHaveLength(5)
    expect(fetcher).toHaveBeenCalledTimes(1)
    vi.setSystemTime(start + 21 * M + 1000)
    expect(await settle(loadMinutes('BTCUSDT', start + 20 * M, start + 21 * M))).toHaveLength(1)
    expect(new URL(fetcher.mock.calls[1][0]).searchParams.get('startTime')).toBe(String(start + 20 * M))
  })
  it('starts an interactive request ahead of queued prefetch while a slow request remains in flight', async () => {
    const { loadClosedFrame } = await import('./binanceReplay')
    const hour = 60 * M, at = 1000 * hour
    const response = () => new Response(JSON.stringify([[at, '100', '102', '99', '101', '600', at + hour - 1]]))
    let release!: (response: Response) => void
    fetcher.mockImplementationOnce(() => new Promise<Response>(resolve => { release = resolve })).mockImplementation(async () => response())
    const slow = loadClosedFrame('SLOWUSDT', '1h', hour, at, at + hour)
    const background = loadClosedFrame('BACKGROUNDUSDT', '1h', hour, at, at + hour, 1)
    const interactive = loadClosedFrame('BTCUSDT', '1h', hour, at, at + hour)
    await vi.advanceTimersByTimeAsync(400)
    expect(fetcher).toHaveBeenCalledTimes(2)
    expect(new URL(fetcher.mock.calls[1][0]).searchParams.get('symbol')).toBe('BTCUSDT')
    expect(await interactive).toHaveLength(1)
    release(response()); await settle(Promise.all([slow, background]))
  })
  it('loads and deduplicates native closed hours without requesting all their minutes', async () => {
    const { loadClosedFrame } = await import('./binanceReplay')
    const hour = 60 * M, at = 1000 * hour
    fetcher.mockImplementation(async () => new Response(JSON.stringify(Array.from({ length: 2 }, (_, i) => [at + i * hour, '100', '102', '99', '101', '600', at + (i + 1) * hour - 1]))))
    const [a, b] = await settle(Promise.all([loadClosedFrame('BTCUSDT', '1h', hour, at, at + 2 * hour), loadClosedFrame('BTCUSDT', '1h', hour, at, at + 2 * hour)]))
    expect(a).toEqual(b); expect(a).toHaveLength(2); expect(fetcher).toHaveBeenCalledTimes(1)
    expect(new URL(fetcher.mock.calls[0][0]).searchParams.get('interval')).toBe('1h')
  })
  it('rejects sparse native history and allows a fresh retry', async () => {
    const { loadClosedFrame } = await import('./binanceReplay')
    const hour = 60 * M, at = 1000 * hour
    fetcher.mockImplementation(async () => new Response('[]'))
    expect(await settle(loadClosedFrame('BTCUSDT', '1h', hour, at, at + hour).catch(e => e.message))).toContain('缺口')
    fetcher.mockImplementation(async () => new Response(JSON.stringify([[at, '100', '102', '99', '101', '600', at + hour - 1]])))
    expect(await settle(loadClosedFrame('BTCUSDT', '1h', hour, at, at + hour))).toHaveLength(1)
    expect(fetcher).toHaveBeenCalledTimes(2)
  })
  it('paginates fixed 499 minute pages and keeps the returned range strictly bounded', async () => {
    const { loadMinutes } = await import('./binanceReplay')
    fetcher.mockImplementation(async (url: string) => {
      const at = Number(new URL(url).searchParams.get('startTime'))
      return new Response(JSON.stringify(Array.from({ length: 499 }, (_, i) => raw(at + i * M))))
    })
    const rows = await settle(loadMinutes('BTCUSDT', start + 7 * M, start + 1010 * M))
    expect(rows).toHaveLength(1003)
    expect(rows[0].time).toBe(start + 7 * M)
    expect(rows[1002].time + M).toBe(start + 1010 * M)
    expect(fetcher).toHaveBeenCalledTimes(3)
    const urls = fetcher.mock.calls.map(call => new URL(call[0]))
    expect(urls.map(u => Number(u.searchParams.get('startTime')))).toEqual([start, start + PAGE, start + 2 * PAGE])
    for (const url of urls) { expect(url.searchParams.get('interval')).toBe('1m'); expect(url.searchParams.get('limit')).toBe('499') }
  })
  it('deduplicates parallel pane requests and reuses prefetched minutes without leaking them', async () => {
    const { loadMinutes } = await import('./binanceReplay')
    fetcher.mockResolvedValue(new Response(JSON.stringify(Array.from({ length: 499 }, (_, i) => raw(start + i * M)))))
    const [a, b] = await settle(Promise.all([loadMinutes('ETHUSDT', start, start + 5 * M), loadMinutes('ETHUSDT', start, start + 10 * M)]))
    expect(fetcher).toHaveBeenCalledTimes(1)
    expect(a).toHaveLength(5); expect(b).toHaveLength(10)
    const next = await settle(loadMinutes('ETHUSDT', start + 10 * M, start + 15 * M))
    expect(next).toHaveLength(5); expect(fetcher).toHaveBeenCalledTimes(1)
  })
  it('does not cache a sparse page as complete', async () => {
    const { loadMinutes } = await import('./binanceReplay')
    fetcher.mockImplementation(async () => new Response(JSON.stringify([raw(start)])))
    await settle(loadMinutes('SOLUSDT', start, start + 5 * M))
    await settle(loadMinutes('SOLUSDT', start, start + 5 * M))
    expect(fetcher).toHaveBeenCalledTimes(2)
  })
  it('stops on a 429 instead of retrying in a hot loop', async () => {
    const { loadMinutes } = await import('./binanceReplay')
    fetcher.mockResolvedValue(new Response('{}', { status: 429, headers: { 'Retry-After': '60' } }))
    const pending = loadMinutes('BTCUSDT', start, start + M).catch(error => error)
    const error = await settle(pending)
    expect(error.message).toContain('限流')
    expect(fetcher).toHaveBeenCalledTimes(1)
  })
  it('retries transient server failure, but never invents a replacement candle', async () => {
    const { loadMinutes } = await import('./binanceReplay')
    fetcher.mockResolvedValueOnce(new Response('{}', { status: 503 })).mockResolvedValueOnce(new Response(JSON.stringify([raw(start)])))
    const rows = await settle(loadMinutes('BTCUSDT', start, start + M))
    expect(fetcher).toHaveBeenCalledTimes(2)
    expect(rows).toHaveLength(1)
  })
  it('loads only trading USDT perpetuals from the live catalog', async () => {
    const { loadSymbols } = await import('./binanceReplay')
    fetcher.mockResolvedValue(new Response(JSON.stringify({ symbols: [
      { symbol: 'NEWUSDC', quoteAsset: 'USDC', contractType: 'PERPETUAL', status: 'TRADING' },
      { symbol: 'BTCUSDT', quoteAsset: 'USDT', contractType: 'PERPETUAL', status: 'TRADING' },
      { symbol: 'OLDUSDT', quoteAsset: 'USDT', contractType: 'PERPETUAL', status: 'SETTLING' },
      { symbol: 'BTCUSDT_260925', quoteAsset: 'USDT', contractType: 'CURRENT_QUARTER', status: 'TRADING' },
    ] })))
    expect((await settle(loadSymbols())).map(s => s.symbol)).toEqual(['BTCUSDT'])
    expect((await settle(loadSymbols())).map(s => s.symbol)).toEqual(['BTCUSDT'])
    expect(fetcher).toHaveBeenCalledTimes(1)
  })
})
