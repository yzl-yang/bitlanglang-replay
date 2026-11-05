import { describe, it, expect } from 'vitest'
import type { IChartApi } from 'lightweight-charts'
import { drawingPointerTime, drawingTimeCoordinate } from './App'
import type { Candle } from './types'
const rows = [100, 160, 220].map(time => ({ time, open: 1, high: 2, low: 1, close: 2, volume: 1 })) as Candle[]
function chart(offset = 0, spacing = 10) {
  return { timeScale: () => ({
    timeToIndex: (time: number) => { const i = rows.findIndex(c => c.time === time); return i < 0 ? null : i + 7 },
    timeToCoordinate: (time: number) => { const i = rows.findIndex(c => c.time === time); return i < 0 ? null : (i + 7) * spacing + offset },
    logicalToCoordinate: (i: number) => i * spacing + offset,
    coordinateToLogical: (x: number) => (x - offset) / spacing,
    coordinateToTime: (x: number) => rows[Math.max(0, Math.min(2, Math.round((x - offset) / spacing - 7)))].time,
  }) } as unknown as IChartApi
}
describe('drawing coordinates beyond loaded candles', () => {
  it.each([0, 25, 40, 100])('round trips %s pixels beyond the final candle despite a clamped coordinateToTime', extra => {
    const x = 90 + extra, time = drawingPointerTime(chart(), rows, x)!
    expect(time).toBe(220 + extra * 6)
    expect(drawingTimeCoordinate(chart(), rows, time)).toBeCloseTo(x)
  })
  it('keeps timestamp anchors stable after zoom and pan', () => {
    const time = drawingPointerTime(chart(), rows, 130)!
    expect(drawingTimeCoordinate(chart(50, 20), rows, time)).toBe(310)
    expect(drawingPointerTime(chart(50, 20), rows, 310)).toBe(time)
  })
  it('retains interpolation between candles and supports left whitespace', () => {
    expect(drawingTimeCoordinate(chart(), rows, 190)).toBe(85)
    expect(drawingPointerTime(chart(), rows, 50)).toBe(-20)
    expect(drawingTimeCoordinate(chart(), rows, -20)).toBe(50)
    expect(drawingPointerTime(chart(), [], 50)).toBeNull()
  })
})
