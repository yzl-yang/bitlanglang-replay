import { describe, expect, it } from 'vitest'
import data from './data/trades-all.json'
import manifest from './data/trades-all.manifest.json'
import { CURATED_TRADE_COUNT, FULL_TRADE_COUNT, curatedTradeData } from './tradeDataLoader'

describe('full trade dataset frontend contract', () => {
  it('exposes all 4,808 rows under stable canonical identities', () => {
    expect(data.tradeCount).toBe(4_808)
    expect(data.trades).toHaveLength(4_808)
    expect(new Set(data.trades.map((trade) => trade.sourceRowId)).size).toBe(4_808)
    expect(new Set(data.trades.map((trade) => trade.canonicalKey)).size).toBe(4_808)
    expect(data.trades.every((trade) => trade.canonicalKey === `full:${trade.sourceRowId}`)).toBe(true)
    expect(data.trades.every((trade, index) => trade.chronologicalIndex === index)).toBe(true)
  })

  it('keeps the hand-curated 150 as explicit members instead of recomputing 5%', () => {
    const curated = data.trades.filter((trade) => trade.curated5PctId !== null)
    expect(curated).toHaveLength(150)
    expect(curated.map((trade) => trade.curated5PctId).sort((a, b) => Number(a) - Number(b))).toEqual(
      Array.from({ length: 150 }, (_, index) => index + 1),
    )
    expect(curated.find((trade) => trade.curated5PctId === 1)?.canonicalKey).toBe('full:34')
    expect(curated.filter((trade) => trade.marketStatus === 'available')).toHaveLength(144)
    expect(curated.every((trade) => trade.curatedRelationship !== null)).toBe(true)
    expect(curatedTradeData.trades.map((trade) => trade.canonicalKey)).toEqual(
      [...curated]
        .sort((left, right) => Number(left.curated5PctId) - Number(right.curated5PctId))
        .map((trade) => trade.canonicalKey),
    )
  })

  it('binds the lightweight runtime constants to the audited source manifest', () => {
    expect(FULL_TRADE_COUNT).toBe(manifest.tradeCount)
    expect(CURATED_TRADE_COUNT).toBe(manifest.curated5PctCount)
  })

  it('preserves invalid source values without inventing a repaired time', () => {
    const invalid = data.trades.find((trade) => trade.canonicalKey === 'full:3513')
    expect(invalid?.rawExitTime).toBe('2023-10-00 27:00')
    expect(invalid?.exitTime).toBeNull()
    expect(invalid?.qualityFlags).toContain('invalid_exit_time')
    expect(invalid?.marketStatus).toBe('unavailable')
  })

  it('is strictly ordered by parsed entry time and then source id', () => {
    for (let index = 1; index < data.trades.length; index += 1) {
      const previous = data.trades[index - 1]
      const current = data.trades[index]
      const order = previous.entryTime.localeCompare(current.entryTime)
      expect(order < 0 || (order === 0 && previous.sourceRowId < current.sourceRowId)).toBe(true)
    }
  })
})
