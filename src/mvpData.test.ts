import { describe, expect, it } from 'vitest'
import data from './data/trades-150.json'

describe('150-trade target-three data contract', () => {
  it('keeps the representative set and unique source ids', () => {
    expect(data.trades).toHaveLength(150)
    expect(new Set(data.trades.map((trade) => trade.id)).size).toBe(150)
    expect(data.trades[0].id).toBe(1)
    expect(data.trades[data.trades.length - 1]?.id).toBe(150)
    expect(data.filters).toEqual(['全部', '波动大于5%'])
    expect(new Set(data.trades.map((trade) => trade.screenTag))).toEqual(new Set(['波动大于5%']))
  })

  it('keeps source workbook financial fields for every sidebar card', () => {
    expect(data.trades.every((trade) => 'feeUsd' in trade && 'maxPositionValueUsd' in trade)).toBe(true)
    expect(data.trades[0].feeUsd).toBe(-0.3008)
    expect(data.trades[0].maxPositionValueUsd).toBe(292)
  })

  it('retains unavailable records without embedding synthetic candles', () => {
    const unavailable = data.trades.filter((trade) => trade.marketStatus === 'unavailable')
    expect(unavailable.map((trade) => trade.id)).toEqual([22, 86, 87, 89, 99, 147])
    expect(data.trades.every((trade) => !('candles' in trade))).toBe(true)
  })

  it('keeps drawable metadata while history stays in separately loaded resources', () => {
    const available = data.trades.filter((trade) => trade.marketStatus === 'available')
    expect(available).toHaveLength(144)
    expect(available.every((trade) => trade.marketSource && trade.marketSymbol)).toBe(true)
  })
})
