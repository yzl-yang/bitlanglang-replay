import { loadMinutes, loadReplayWindow } from './binanceReplay'
import { limitFill, protectiveFill, requireCoverage, type MinuteBar, type SimOrder, type SimPosition } from './replayEngine'
import type { PreparedMinutes } from './useBarReplay'

export function touchesPaperOrder(symbol: string, bar: MinuteBar, end: number, positions: readonly SimPosition[], orders: readonly SimOrder[]) {
  return positions.some(p => p.symbol === symbol && protectiveFill(p, [bar]) !== null)
    || orders.some(o => o.symbol === symbol && limitFill(o, [bar], end) !== null)
}

/** Native OHLC can rule out all fills. Ambiguous/touched intervals retain exact minute execution. */
export async function preparePaperReplay(account: { positions: SimPosition[]; orders: SimOrder[] }, quotes: PreparedMinutes, from: number, to: number): Promise<PreparedMinutes> {
  const result = { ...quotes }
  const frames: Record<number, string> = { 5: '5m', 15: '15m', 30: '30m', 60: '1h', 240: '4h', 720: '12h', 1440: '1d' }
  const minutes = (to - from) / 60, timeframe = frames[minutes], start = from * 1000, end = to * 1000
  await Promise.all([...new Set([...account.positions, ...account.orders].map(p => p.symbol))].map(async symbol => {
    if (timeframe && from % (minutes * 60) === 0) {
      const bars = await loadReplayWindow(symbol, timeframe, minutes * 60000, start, end)
      const bar = bars[0]
      if (bars.length !== 1 || bar.time !== start) throw new Error('回放边界行情缺失，请重试')
      if (!touchesPaperOrder(symbol, bar, end, account.positions, account.orders)) {
        result[symbol] = [{ ...bar, valuationEnd: end }]
        return
      }
    }
    const rows = await loadMinutes(symbol, start, end)
    requireCoverage(rows, start, end)
    result[symbol] = rows
  }))
  return result
}
