import { describe, expect, it } from 'vitest'
import { projectReplayHistory } from './binanceHistorySource'
import type { Candle } from './types'
const start = Date.UTC(2025, 0, 1) / 1000
const minutes: Candle[] = Array.from({ length: 240 }, (_, i) => ({ time: start + i * 60, open: i + 1, high: i + 3, low: i, close: i + 2, volume: 10 }))
describe('shared chart replay projection', () => {
  it('shows closed native history immediately but excludes the future native candle', () => {
    const prior: Candle = { ...minutes[0], time: start - 3600, replayComplete: true, replaySourceEnd: start }
    const future: Candle = { ...minutes[0], high: 999999, replayComplete: true, replaySourceEnd: start + 3600 }
    expect(projectReplayHistory([prior, future], '1h', start + 1800)).toEqual([prior])
    const projected = projectReplayHistory([prior, future, ...minutes], '1h', start + 1800)
    expect(projected).toHaveLength(2)
    expect(projected[1]).toMatchObject({ time: start, high: 32, close: 31, volume: 300, replayComplete: false, replaySourceEnd: start + 1800 })
    const perturbed = minutes.map(c => c.time >= start + 1800 ? { ...c, high: 999999, close: 999998 } : c)
    expect(projectReplayHistory([prior, { ...future, high: 888888 }, ...perturbed], '1h', start + 1800)).toEqual(projected)
  })
  it('deduplicates native and aggregated closed bars at a period boundary', () => {
    const native: Candle = { ...minutes[0], replayComplete: true, replaySourceEnd: start + 3600 }
    const projected = projectReplayHistory([native, ...minutes], '1h', start + 3600)
    expect(projected).toHaveLength(1)
    expect(projected[0]).toMatchObject({ close: 61, volume: 600, replayComplete: true, replaySourceEnd: start + 3600 })
  })
  it('never reveals the remaining hour when switching to four hours', () => {
    const hour = projectReplayHistory(minutes, '1h', start + 30 * 60)
    const four = projectReplayHistory(minutes, '4h', start + 30 * 60)
    expect(hour).toEqual(four)
    expect(four[0]).toMatchObject({ high: 32, close: 31, volume: 300, replayComplete: false, replaySourceEnd: start + 1800 })
  })
  it('updates the current bar instead of advancing a whole hour', () => {
    const a = projectReplayHistory(minutes, '1h', start + 30 * 60)
    const b = projectReplayHistory(minutes, '1h', start + 35 * 60)
    expect(a[0].time).toBe(b[0].time)
    expect(b[0].close).toBe(36)
    expect(b[0].volume).toBe(350)
  })
  it('fails closed when a minute is missing inside a displayed candle', () => {
    expect(() => projectReplayHistory(minutes.filter((_, i) => i !== 10), '4h', start + 30 * 60)).toThrow('缺少')
  })
  it('drops incomplete leading buckets from paginated sources', () => {
    const bars = projectReplayHistory(minutes.slice(10), '1h', start + 90 * 60)
    expect(bars).toHaveLength(1)
    expect(bars[0].time).toBe(start + 3600)
    expect(bars[0].volume).toBe(300)
  })
})
