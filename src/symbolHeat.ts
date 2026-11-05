import type { MvpTrade } from './types'

export interface SymbolHeatEntry {
  symbol: string
  tradeCount: number
}

const fixedCoreSymbols = ['BTC', 'ETH'] as const
const symbolCollator = new Intl.Collator('en', { numeric: true, sensitivity: 'base' })

export function countTradeSymbols(trades: ReadonlyArray<Pick<MvpTrade, 'baseSymbol'>>) {
  const counts = new Map<string, number>()
  for (const trade of trades) {
    if (!trade.baseSymbol) continue
    counts.set(trade.baseSymbol, (counts.get(trade.baseSymbol) ?? 0) + 1)
  }
  return counts
}

export function sortSymbolsByTradeHeat(
  symbols: readonly string[],
  tradeCounts: ReadonlyMap<string, number>,
) {
  const coreRank = new Map<string, number>(fixedCoreSymbols.map((symbol, index) => [symbol, index]))
  return [...new Set(symbols)].sort((left, right) => {
    const leftCoreRank = coreRank.get(left) ?? fixedCoreSymbols.length
    const rightCoreRank = coreRank.get(right) ?? fixedCoreSymbols.length
    if (leftCoreRank !== rightCoreRank) return leftCoreRank - rightCoreRank

    const countDifference = (tradeCounts.get(right) ?? 0) - (tradeCounts.get(left) ?? 0)
    if (countDifference !== 0) return countDifference

    const collated = symbolCollator.compare(left, right)
    if (collated !== 0) return collated
    return left < right ? -1 : left > right ? 1 : 0
  })
}
