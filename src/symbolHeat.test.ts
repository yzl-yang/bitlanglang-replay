import { describe, expect, it } from 'vitest'
import assessedData from './data/trades-all.assessed.json'
import heatManifest from './data/symbol-heat-ranking.json'
import { countTradeSymbols, sortSymbolsByTradeHeat } from './symbolHeat'

describe('symbol heat ordering', () => {
  it('prioritizes BTC and ETH, then trade frequency, then symbol order', () => {
    const counts = countTradeSymbols([
      { baseSymbol: 'ZETA' },
      { baseSymbol: 'APT' },
      { baseSymbol: 'APT' },
      { baseSymbol: 'ETH' },
      { baseSymbol: 'BTC' },
      { baseSymbol: 'TRB' },
      { baseSymbol: 'TRB' },
    ])

    expect(sortSymbolsByTradeHeat(['TRB', 'BTC', 'ZETA', 'ETH', 'APT'], counts)).toEqual([
      'BTC', 'ETH', 'APT', 'TRB', 'ZETA',
    ])
  })

  it('keeps the checked full-history ranking in sync with the assessed source', () => {
    const counts = countTradeSymbols(assessedData.trades)
    const expected = sortSymbolsByTradeHeat([...counts.keys()], counts)
    const manifestSymbols = heatManifest.symbols.map(({ symbol }) => symbol)

    expect(heatManifest.tradeCount).toBe(assessedData.trades.length)
    expect(manifestSymbols).toEqual(expected)
    expect(heatManifest.symbols.map(({ symbol, tradeCount }) => [symbol, tradeCount])).toEqual(
      expected.map((symbol) => [symbol, counts.get(symbol)]),
    )
  })
})
