import { describe, it, expect } from 'vitest'
import { MINUTE, FRAMES, allowedSteps, aggregateReplay, requireCoverage, sma, limitFill, type MinuteBar } from './replayEngine'
import { parseMinutes } from './binanceReplay'

const origin = Date.UTC(2026, 8, 1)
const minute = (i: number): MinuteBar => ({ time: origin + i * MINUTE, open: 100 + i, high: 102 + i, low: 99 + i, close: 101 + i, volume: 2 })
const rows = Array.from({ length: 1440 * 2 }, (_, i) => minute(i))
describe('strict UTC minute replay', () => {
  it.each([1, -1] as const)('fills at either touched endpoint without price improvement for side %s', side => {
    const o = { id: 1, symbol: 'BTCUSDT', asset: 'USDT', side, price: 100, margin: 100, leverage: 5, placedAt: origin }
    for (const b of [{ ...minute(0), open: 99, low: 98, high: 100 }, { ...minute(0), open: 102, low: 100, high: 103 }]) {
      expect(limitFill(o, [b], origin + MINUTE)).toEqual({ price: 100, time: origin + MINUTE })
    }
  })
  it('forms one hour gradually at five minute steps and only rolls over after the hour', () => {
    const half = aggregateReplay(rows, 60, origin + 30 * MINUTE)
    const next = aggregateReplay(rows, 60, origin + 35 * MINUTE)
    expect(half).toEqual([{ time: origin, open: 100, high: 131, low: 99, close: 130, volume: 60, sourceEnd: origin + 30 * MINUTE, complete: false }])
    expect(next).toHaveLength(1)
    expect(next[0].close).toBe(135)
    expect(next[0].volume).toBe(70)
    expect(aggregateReplay(rows, 60, origin + 60 * MINUTE)[0].complete).toBe(true)
    expect(aggregateReplay(rows, 60, origin + 61 * MINUTE)).toHaveLength(2)
  })
  it.each(FRAMES)('never reads future OHLCV or indicators at frame %s', frame => {
    const cutoff = origin + 93 * MINUTE
    const hostile = rows.map(m => m.time >= cutoff ? { ...m, high: 999999, low: .001, close: 888888, volume: 999999 } : m)
    const past = rows.slice(0, 93)
    expect(aggregateReplay(hostile, frame, cutoff)).toEqual(aggregateReplay(past, frame, cutoff))
    expect(sma(aggregateReplay(hostile, frame, cutoff))).toEqual(sma(aggregateReplay(past, frame, cutoff)))
    for (const b of aggregateReplay(hostile, frame, cutoff)) expect(b.sourceEnd).toBeLessThanOrEqual(cutoff)
  })
  it('switches from half an hour to four hours without exposing later extrema', () => {
    const bars = aggregateReplay(rows, 240, origin + 30 * MINUTE)
    expect(bars[0].high).toBe(131)
    expect(bars[0].close).toBe(130)
    expect(bars[0].complete).toBe(false)
  })
  it('does not expose a minute until its close boundary', () => {
    expect(aggregateReplay(rows, 1, origin + MINUTE - 1)).toEqual([])
    expect(aggregateReplay(rows, 1, origin + MINUTE)).toHaveLength(1)
  })
  it('rejects internal and trailing gaps, duplicates and missing first minute', () => {
    expect(() => requireCoverage(rows, origin, origin + 10 * MINUTE)).not.toThrow()
    for (const broken of [rows.filter((_, i) => i !== 5), rows.slice(0, 9), rows.slice(1), [rows[0], rows[0], ...rows.slice(1)]]) expect(() => requireCoverage(broken, origin, origin + 10 * MINUTE)).toThrow('缺少')
  })
  it('all pane intervals expose identical source cutoff for all allowed advances', () => {
    for (const step of [1, 5, 15, 30, 60, 240]) {
      const cutoff = origin + (60 + step) * MINUTE
      for (const frame of FRAMES) {
        const result = aggregateReplay(rows, frame, cutoff)
        expect(result[result.length - 1].sourceEnd).toBe(cutoff)
      }
    }
    expect(allowedSteps(1)).toEqual([1])
    expect(allowedSteps(60)).toEqual([1, 5, 15, 30, 60])
    expect(allowedSteps(720)).toEqual([1, 5, 15, 30, 60, 240, 720])
    expect(allowedSteps(1440)).toEqual([1, 5, 15, 30, 60, 240, 720, 1440])
  })
  it('limit orders ignore historical extrema and future minutes', () => {
    const o = { id: 1, symbol: 'BTCUSDT', asset: 'USDT', side: 1 as const, price: 99, margin: 100, leverage: 5, placedAt: origin + 10 * MINUTE }
    expect(limitFill(o, rows, origin + 20 * MINUTE)).toBeNull()
    const future = [...rows.slice(0, 20), { ...minute(20), low: 90 }]
    expect(limitFill(o, future, origin + 20 * MINUTE)).toBeNull()
    expect(limitFill(o, future, origin + 21 * MINUTE)).toEqual({ price: 99, time: origin + 21 * MINUTE })
  })
  it('validates raw Binance minutes', () => {
    const raw = [origin, '100', '102', '99', '101', '2', origin + MINUTE - 1]
    expect(parseMinutes([raw])).toEqual([minute(0)])
    expect(() => parseMinutes([[...raw.slice(0, 6), origin + MINUTE]])).toThrow()
    expect(() => parseMinutes([raw, raw])).toThrow()
    expect(() => parseMinutes([[origin, 100, 90, 99, 101, 2, origin + MINUTE - 1]])).toThrow()
  })
})
