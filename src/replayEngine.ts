export const MINUTE = 60_000
export const FRAMES = [1, 5, 15, 60, 240, 720, 1440] as const
export const STEPS = [1, 5, 15, 30, 60, 240, 720, 1440] as const
export const SPEEDS = [20, 10, 7, 5, 3, 1] as const
export const frameLabel = (n: number) => n < 60 ? `${n}分钟` : n < 1440 ? `${n / 60}小时` : '日线'
export const allowedSteps = (frame: number) => STEPS.filter(n => n <= frame && frame % n === 0)
/** Advance to the next UTC step boundary, completing a partial bar first. */
export const nextReplayCutoff = (cutoff: number, stepMinutes: number) => (Math.floor(cutoff / (stepMinutes * 60)) + 1) * stepMinutes * 60
export interface MinuteBar { time: number; open: number; high: number; low: number; close: number; volume: number }
export interface ReplayBar extends MinuteBar { sourceEnd: number; complete: boolean }

/** cutoff is an exclusive UTC boundary. A minute is available only at openTime + 60s. */
export function aggregateReplay(source: readonly MinuteBar[], frame: number, cutoff: number): ReplayBar[] {
  const width = frame * MINUTE
  const result: ReplayBar[] = []
  for (const m of source) {
    if (m.time + MINUTE > cutoff) break
    const time = Math.floor(m.time / width) * width
    const last = result[result.length - 1]
    if (last?.time === time) {
      last.high = Math.max(last.high, m.high)
      last.low = Math.min(last.low, m.low)
      last.close = m.close
      last.volume += m.volume
      last.sourceEnd = m.time + MINUTE
      last.complete = last.sourceEnd >= time + width
    } else result.push({ ...m, time, sourceEnd: m.time + MINUTE, complete: m.time + MINUTE >= time + width })
  }
  return result
}

/** Missing minutes are not fabricated: reject the entire requested advance, atomically for all panes. */
export function requireCoverage(rows: readonly MinuteBar[], start: number, end: number) {
  let expected = start
  for (const row of rows) {
    if (row.time < start) continue
    if (row.time >= end) break
    if (row.time !== expected) throw new Error(`缺少 ${new Date(expected).toISOString()} 的分钟行情，回放已暂停`)
    expected += MINUTE
  }
  if (expected !== end) throw new Error(`缺少 ${new Date(expected).toISOString()} 的分钟行情，回放已暂停`)
}
export function sma(bars: readonly ReplayBar[], period = 20) {
  let sum = 0
  return bars.flatMap((bar, i) => {
    sum += bar.close
    if (i >= period) sum -= bars[i - period].close
    return i < period - 1 ? [] : [{ time: bar.time, value: sum / period }]
  })
}
export interface SimPosition { id: number; symbol: string; asset: string; side: 1 | -1; quantity: number; entry: number; margin: number; openedAt: number; stopLoss?: number; takeProfit?: number; stopLossQuantity?: number; takeProfitQuantity?: number }
export interface SimOrder { id: number; symbol: string; asset: string; side: 1 | -1; price: number; margin: number; leverage: number; placedAt: number; stopLoss?: number; takeProfit?: number }
export const pnl = (p: SimPosition, price: number) => (price - p.entry) * p.quantity * p.side

/** Stop wins if a minute touches both levels; gaps execute at the minute open. */
export function protectiveFill(p: SimPosition, rows: readonly MinuteBar[]) {
  const liquidation = p.entry - p.side * p.margin / p.quantity
  for (const b of rows) {
    if (b.time < p.openedAt) continue
    const stop = p.stopLoss
    const effectiveStop = stop === undefined ? liquidation : p.side === 1 ? Math.max(stop, liquidation) : Math.min(stop, liquidation)
    if (p.side === 1 ? b.low <= effectiveStop : b.high >= effectiveStop) {
      const price = p.side === 1 ? Math.min(b.open, effectiveStop) : Math.max(b.open, effectiveStop)
      return { price, time: b.time + 60000, reason: effectiveStop === liquidation ? '保证金耗尽' : '止损' }
    }
    if (p.takeProfit !== undefined && (p.side === 1 ? b.high >= p.takeProfit : b.low <= p.takeProfit)) {
      return { price: p.side === 1 ? Math.max(b.open, p.takeProfit) : Math.min(b.open, p.takeProfit), time: b.time + 60000, reason: '止盈' }
    }
  }
  return null
}
/** Limits are checked minute by minute, strictly after placement, never against an older chart candle. */
export function limitFill(order: SimOrder, rows: readonly MinuteBar[], cutoff: number) {
  for (const row of rows) {
    if (row.time < order.placedAt || row.time + MINUTE > cutoff) continue
    if (row.low <= order.price && row.high >= order.price) {
      return { price: order.price, time: row.time + MINUTE }
    }
  }
  return null
}
