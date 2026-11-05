import type { FuturesSymbol } from './binanceReplay'

export const COMMON_REPLAY_SYMBOLS = ['BTCUSDT', 'ETHUSDT', 'BNBUSDT', 'SOLUSDT', 'XRPUSDT', 'DOGEUSDT']
export const REPLAY_FAVORITES_KEY = 'bar-replay-favorite-symbols-v1'
export const isReplayContract = (m: FuturesSymbol) => m.quoteAsset === 'USDT' && m.contractType === 'PERPETUAL' && m.status === 'TRADING'
/** Resolve historical base symbols and existing contracts against the live catalog. */
export function resolveReplayContract(markets: FuturesSymbol[], requested: string): string {
  const eligible = markets.filter(isReplayContract)
  const contract = eligible.find(m => m.symbol === requested)
    ?? eligible.find(m => m.symbol === `${requested}USDT`)
    ?? eligible.find(m => m.baseAsset === requested)
    ?? eligible.find(m => m.symbol === 'BTCUSDT')
    ?? eligible[0]
  if (!contract) throw new Error('当前没有可用的 USDT 永续合约，请重试合约列表')
  return contract.symbol
}
export function readReplayFavorites(): string[] {
  try {
    const stored: unknown = JSON.parse(window.localStorage.getItem(REPLAY_FAVORITES_KEY) || '[]')
    return Array.isArray(stored) ? [...new Set(stored.filter((s): s is string => typeof s === 'string' && /^[A-Z0-9]+USDT$/.test(s)))] : []
  } catch { return [] }
}
export function replaySymbolList(markets: FuturesSymbol[], favorites: string[], query = '', favoritesOnly = false) {
  const eligible = markets.filter(isReplayContract)
  const preferred = favorites.filter(symbol => eligible.some(m => m.symbol === symbol))
  const priority = preferred.length ? preferred : COMMON_REPLAY_SYMBOLS
  const rank = (symbol: string) => priority.includes(symbol) ? [0, priority.indexOf(symbol)] : COMMON_REPLAY_SYMBOLS.includes(symbol) ? [1, COMMON_REPLAY_SYMBOLS.indexOf(symbol)] : [2, 0]
  return eligible.filter(m => `${m.symbol} ${m.baseAsset}`.includes(query.trim().toUpperCase()) && (!favoritesOnly || favorites.includes(m.symbol)))
    .sort((a, b) => { const x = rank(a.symbol), y = rank(b.symbol); return x[0] - y[0] || x[1] - y[1] || a.symbol.localeCompare(b.symbol) })
}
