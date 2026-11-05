import { describe, expect, it } from 'vitest'
import { resolveReplayContract } from './replaySymbolCatalog'
const market = (symbol: string, baseAsset: string, status = 'TRADING') => ({ symbol, baseAsset, status, quoteAsset: 'USDT', contractType: 'PERPETUAL', onboardDate: 0 })
const markets = [market('BTCUSDT', 'BTC'), market('ETHUSDT', 'ETH'), market('LUNAUSDT', 'LUNA', 'SETTLING')]
describe('replay entry contract resolution', () => {
  it('preserves a valid contract without adding a duplicate suffix', () => {
    expect(resolveReplayContract(markets, 'ETHUSDT')).toBe('ETHUSDT')
    expect(resolveReplayContract(markets, 'ETH')).toBe('ETHUSDT')
  })
  it('uses a tradable default for absent, delisted and empty selections', () => {
    for (const symbol of ['LUNA', 'LUNAUSDT', '', 'UNKNOWNUSDT', 'BTCUSDTUSDT']) expect(resolveReplayContract(markets, symbol)).toBe('BTCUSDT')
  })
  it('never returns an absent fallback when the catalog changes or becomes empty', () => {
    expect(resolveReplayContract([markets[1]], 'LUNA')).toBe('ETHUSDT')
    expect(() => resolveReplayContract([], 'BTC')).toThrow('当前没有可用')
  })
})
