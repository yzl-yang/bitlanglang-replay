import { describe, expect, it } from 'vitest'
import { replayLogicalAtTime, replayTimeAtLogical } from './replayViewport'

describe('replay viewport synchronization including empty space', () => {
  const rows = [{ time: 3600 }, { time: 7200 }, { time: 10800 }]
  it.each([-24, 0, 0.25, 1.75, 26])('round-trips logical coordinate %s', logical => {
    expect(replayLogicalAtTime(rows, replayTimeAtLogical(rows, logical, 3600), 3600)).toBeCloseTo(logical)
  })
  it('maps an hour range to minute coordinates with the same visible dates and future space', () => {
    const minutes = Array.from({ length: 121 }, (_, i) => ({ time: 3600 + i * 60 }))
    const from = replayTimeAtLogical(rows, 0.5, 3600), to = replayTimeAtLogical(rows, 3, 3600)
    expect(replayLogicalAtTime(minutes, from, 60)).toBe(30)
    expect(replayLogicalAtTime(minutes, to, 60)).toBe(180)
    expect(minutes).toHaveLength(121)
  })
})
