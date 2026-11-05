import { beforeEach, describe, expect, it, vi } from 'vitest'
import { loadMinutes, loadReplayWindow } from './binanceReplay'
import { preparePaperReplay } from './paperReplayPreparation'
import type { SimOrder, SimPosition } from './replayEngine'
vi.mock('./binanceReplay', () => ({ loadMinutes: vi.fn(), loadReplayWindow: vi.fn() }))
const start = Date.UTC(2025, 3, 1), from = start / 1000
const position = (side: 1 | -1 = 1): SimPosition => ({ id: side === 1 ? 1 : 2, symbol: 'BTCUSDT', asset: 'USDT', side, entry: 100, margin: 100, quantity: 5, openedAt: start })
const native = { time: start, open: 100, high: 102, low: 98, close: 101, volume: 100 }
const minuteRows = (count: number) => Array.from({ length: count }, (_, i) => ({ ...native, time: start + i * 60000 }))
beforeEach(() => { vi.clearAllMocks(); vi.mocked(loadReplayWindow).mockResolvedValue([native]) })
describe('paper playback preparation', () => {
  it.each([5, 15, 30, 60, 240, 720, 1440])('advances safe %s minute candles with hedged holdings without minute requests', async step => {
    const result = await preparePaperReplay({ positions: [position(1), position(-1)], orders: [] }, {}, from, from + step * 60)
    expect(loadReplayWindow).toHaveBeenCalledTimes(1)
    expect(loadMinutes).not.toHaveBeenCalled()
    expect(result.BTCUSDT).toEqual([{ ...native, valuationEnd: start + step * 60000 }])
  })
  it.each(['stopLoss', 'takeProfit', 'liquidation', 'limit'] as const)('loads the exact minute path for a possible %s fill', async kind => {
    const p = position(), orders: SimOrder[] = []
    if (kind === 'stopLoss') p.stopLoss = 99
    if (kind === 'takeProfit') p.takeProfit = 101
    if (kind === 'liquidation') p.margin = 5
    if (kind === 'limit') orders.push({ id: 3, symbol: 'BTCUSDT', asset: 'USDT', side: -1, price: 101, margin: 100, leverage: 5, placedAt: start })
    vi.mocked(loadMinutes).mockResolvedValue(minuteRows(1440))
    const result = await preparePaperReplay({ positions: [p], orders }, {}, from, from + 86400)
    expect(loadMinutes).toHaveBeenCalledWith('BTCUSDT', start, start + 86400000)
    expect(result.BTCUSDT).toHaveLength(1440)
    expect(result.BTCUSDT.every(b => b.valuationEnd === undefined)).toBe(true)
  })
  it('requires minutes for partial periods and refuses missing execution data', async () => {
    vi.mocked(loadMinutes).mockResolvedValue([])
    await expect(preparePaperReplay({ positions: [position()], orders: [] }, {}, from + 60, from + 86400)).rejects.toThrow('缺少')
    expect(loadReplayWindow).not.toHaveBeenCalled()
  })
  it('keeps hidden holdings and multiple symbols isolated and leaves inputs unchanged', async () => {
    const quotes = { ETHUSDT: [{ ...native }] }
    const account = { positions: [position()], orders: [] }
    const result = await preparePaperReplay(account, quotes, from, from + 86400)
    expect(result.ETHUSDT).toBe(quotes.ETHUSDT)
    expect(result.BTCUSDT[0].valuationEnd).toBe(start + 86400000)
    expect(quotes).not.toHaveProperty('BTCUSDT')
    expect(account.positions[0]).toEqual(position())
  })
})
