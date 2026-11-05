import { describe, expect, it, vi } from 'vitest'
import {
  CURATED_TRADE_COUNT,
  FULL_TRADES_ASSET_URL,
  FULL_TRADE_COUNT,
  createFullTradeDataStore,
  curatedTradeData,
  loadFullTradeData,
  parseFullTradeData,
} from './tradeDataLoader'
import { tradeKeyFromUrl } from './tradeDatasets'
import type { FullTradeData } from './types'

const relationship = {
  trade_id: 1,
  relationship: 'ordinary_neighbor' as const,
  chain_number: null,
  entry_label: '多',
  exit_label: '平',
  paired_trade_id: 1,
  click_target_id: 1,
  market_status: 'available' as const,
  candle_relationship: 'available' as const,
}

function payload(count = 1): FullTradeData {
  return {
    version: 'trades-all-v1',
    tradeCount: count,
    curated5PctCount: 1,
    trades: Array.from({ length: count }, (_, index) => ({
      canonicalKey: `full:${index + 1}` as const,
      id: index + 1,
      sourceRowId: index + 1,
      chronologicalIndex: index,
      curated5PctId: index === 0 ? 1 : null,
      symbol: 'BTC-USDT-SWAP',
      baseSymbol: 'BTC',
      side: '多' as const,
      leverage: 1,
      entryPrice: 1,
      exitPrice: 2,
      leveragedReturn: 1,
      pnlUsdt: 1,
      feeUsd: 0,
      turnoverUsd: 1,
      maxPositionQuantity: 1,
      maxPositionValueUsd: 1,
      maxMarginUsd: 1,
      entryTime: '2024-01-01 00:00:00',
      exitTime: '2024-01-01 00:01:00',
      durationMinutes: 1,
      actualMove: 1,
      qualityFlags: [],
      marketStatus: 'available' as const,
      marketSource: 'fixture',
      marketSymbol: 'BTCUSDT',
      relationship: { ...relationship, trade_id: index + 1 },
      curatedRelationship: index === 0 ? relationship : null,
    })),
  }
}

function deferred<T>() {
  let resolve!: (value: T) => void
  let reject!: (reason: unknown) => void
  const promise = new Promise<T>((yes, no) => { resolve = yes; reject = no })
  return { promise, resolve, reject }
}

describe('lazy full trade data', () => {
  it('has no raw-dataset fallback in the production lazy asset dependency', () => {
    expect(FULL_TRADES_ASSET_URL).toContain('trades-all.assessed.json')
    expect(FULL_TRADES_ASSET_URL).not.toMatch(/trades-all\.json(?:$|[?#])/)
  })

  it('boots the default curated view without starting any network request', () => {
    expect(curatedTradeData.trades).toHaveLength(CURATED_TRADE_COUNT)
    expect(curatedTradeData.tradeCount).toBe(FULL_TRADE_COUNT)
    expect(curatedTradeData.trades[0].canonicalKey).toBe('full:34')
    expect(tradeKeyFromUrl('1', curatedTradeData.trades)).toBe('full:34')
  })

  it('fetches and validates full data only when load is called', async () => {
    const json = payload()
    const fetchImpl = vi.fn(async () => ({ ok: true, status: 200, json: async () => json }))
    expect(fetchImpl).not.toHaveBeenCalled()
    const loaded = await loadFullTradeData({
      fetchImpl,
      url: '/runtime/trades-all.json',
      expected: { tradeCount: 1, curated5PctCount: 1 },
    })
    expect(loaded.trades[0].canonicalKey).toBe('full:1')
    expect(fetchImpl).toHaveBeenCalledOnce()
    expect(fetchImpl).toHaveBeenCalledWith('/runtime/trades-all.json', expect.objectContaining({ cache: 'force-cache' }))
  })

  it('rejects stale or malformed runtime data instead of publishing it', () => {
    const wrongKey = payload()
    wrongKey.trades[0].canonicalKey = 'full:99'
    expect(() => parseFullTradeData(wrongKey, { tradeCount: 1, curated5PctCount: 1 })).toThrow('canonicalKey')
    expect(() => parseFullTradeData(payload(), { tradeCount: 2, curated5PctCount: 1 })).toThrow('数量')
  })

  it('aborts on return to curated, ignores stale resolution, retries, then caches success', async () => {
    const first = deferred<ReturnType<typeof parseFullTradeData>>()
    const second = deferred<ReturnType<typeof parseFullTradeData>>()
    const loads = [first, second]
    const signals: AbortSignal[] = []
    const loader = vi.fn((signal: AbortSignal) => {
      signals.push(signal)
      return loads.shift()!.promise
    })
    const store = createFullTradeDataStore(loader)
    const states: string[] = []
    store.subscribe((state) => states.push(state.status))

    const staleAttempt = store.load()
    expect(signals[0].aborted).toBe(false)
    store.cancel()
    expect(signals[0].aborted).toBe(true)
    first.resolve(parseFullTradeData(payload(), { tradeCount: 1, curated5PctCount: 1 }))
    await staleAttempt
    expect(store.getState().status).toBe('idle')

    const retry = store.load()
    second.resolve(parseFullTradeData(payload(), { tradeCount: 1, curated5PctCount: 1 }))
    await retry
    expect(store.getState().status).toBe('ready')
    const cached = await store.load()
    expect(cached.trades[0].canonicalKey).toBe('full:1')
    expect(loader).toHaveBeenCalledTimes(2)
    expect(states).toEqual(['loading', 'idle', 'loading', 'ready'])
  })

  it('exposes a network error and permits a clean retry', async () => {
    const data = parseFullTradeData(payload(), { tradeCount: 1, curated5PctCount: 1 })
    const loader = vi.fn()
      .mockRejectedValueOnce(new Error('HTTP 503'))
      .mockResolvedValueOnce(data)
    const store = createFullTradeDataStore(loader)
    await expect(store.load()).rejects.toThrow('HTTP 503')
    expect(store.getState()).toMatchObject({ status: 'error', error: 'HTTP 503' })
    await expect(store.load()).resolves.toBe(data)
    expect(store.getState().status).toBe('ready')
  })
})
