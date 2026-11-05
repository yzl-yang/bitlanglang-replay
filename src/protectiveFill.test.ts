import { describe, it, expect } from 'vitest'
import { protectiveFill, type SimPosition, type MinuteBar } from './replayEngine'
const p: SimPosition = { id: 1, symbol: 'BTCUSDT', asset: 'USDT', side: 1, quantity: 2, entry: 100, margin: 20, openedAt: 60000, stopLoss: 95, takeProfit: 110 }
const bar = (extra: Partial<MinuteBar> = {}): MinuteBar => ({ time: 60000, open: 100, high: 105, low: 98, close: 101, volume: 1, ...extra })
describe('paper protective fills', () => {
  it('never examines candles before the position opened', () => expect(protectiveFill(p, [bar({ time: 0, low: 1 })])).toBeNull())
  it('closes a long at stop loss and uses the minute close timestamp', () => expect(protectiveFill(p, [bar({ low: 94 })])).toEqual({ price: 95, time: 120000, reason: '止损' }))
  it('uses the adverse open after a gap and stop before target if both touched', () => {
    expect(protectiveFill(p, [bar({ open: 93, low: 92, high: 112 })])?.price).toBe(93)
    expect(protectiveFill(p, [bar({ low: 94, high: 112 })])?.reason).toBe('止损')
  })
  it('fills take profit and handles short protection in reverse', () => {
    expect(protectiveFill(p, [bar({ high: 111 })])?.price).toBe(110)
    expect(protectiveFill({ ...p, side: -1, stopLoss: 105, takeProfit: 90 }, [bar({ high: 106 })])?.price).toBe(105)
    expect(protectiveFill({ ...p, side: -1, stopLoss: 105, takeProfit: 90 }, [bar({ high: 102, low: 89 })])?.price).toBe(90)
  })
  it('uses liquidation if a configured stop lies beyond the margin boundary', () => expect(protectiveFill({ ...p, stopLoss: 80 }, [bar({ low: 89 })])?.reason).toBe('保证金耗尽'))
})
