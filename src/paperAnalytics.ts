import { paperInitialBalance, type PaperAccount, type PaperFill, type PaperMark } from './usePaperTrading'

export type AnalysisFilter = { symbol: string; side: 'all' | 'long' | 'short' }
export interface AnalysisTrade {
  id: number; symbol: string; side: 1 | -1; entryTime: number; exitTime: number | null;
  entryPrice: number; exitPrice: number | null; size: number; closedSize: number; remaining: number;
  pnl: number; unrealized: number | null; roi: number | null; margin: number; status: string; fills: PaperFill[];
}
export interface AnalysisPoint { time: number; realized: number; equity: number; drawdown: number; drawdownPercent: number; margin: number; benchmark: number | null }
const sum = <T,>(rows: T[], value: (row: T) => number) => rows.reduce((n, row) => n + value(row), 0)
export const accepts = (row: { symbol: string; side: 1 | -1 }, filter: AnalysisFilter) =>
  (!filter.symbol || row.symbol === filter.symbol) && (filter.side === 'all' || row.side === (filter.side === 'long' ? 1 : -1))

/** Read the execution ledger; never infer completed trades from individual partial exits. */
export function analyzePaper(account: PaperAccount, quote: (symbol: string) => number | undefined, cutoff: number, filter: AnalysisFilter, benchmarkSymbol: string) {
  const initial = paperInitialBalance(account, 'USDT')
  const fills = account.fills.filter(f => accepts(f, filter)).sort((a, b) => a.time - b.time)
  const groups = new Map<number, PaperFill[]>()
  for (const fill of fills) groups.set(fill.positionId, [...(groups.get(fill.positionId) ?? []), fill])
  const trades: AnalysisTrade[] = [...groups].map(([id, executions]) => {
    const entries = executions.filter(f => f.kind === 'entry'), exits = executions.filter(f => f.kind === 'exit')
    const size = sum(entries, f => f.quantity), closedSize = sum(exits, f => f.quantity)
    const position = account.positions.find(p => p.id === id), price = position ? quote(position.symbol) : undefined
    const pnl = sum(exits, f => f.realizedPnl ?? 0), margin = sum(exits, f => f.margin)
    return { id, symbol: executions[0].symbol, side: executions[0].side,
      entryTime: entries[0]?.time ?? executions[0].time, exitTime: !position && exits.length ? exits[exits.length - 1].time : null,
      entryPrice: size ? sum(entries, f => f.price * f.quantity) / size : 0,
      exitPrice: closedSize ? sum(exits, f => f.price * f.quantity) / closedSize : null,
      size, closedSize, remaining: position?.quantity ?? 0, pnl, margin,
      unrealized: position ? price ? Math.max(-position.margin, (price - position.entry) * position.quantity * position.side) : null : 0,
      roi: margin ? pnl / margin * 100 : null, status: position ? exits.length ? '部分平仓' : '持仓中' : '已平仓', fills: executions }
  }).sort((a, b) => a.entryTime - b.entryTime || a.id - b.id)
  const completed = trades.filter(t => t.exitTime !== null).sort((a, b) => a.exitTime! - b.exitTime! || a.id - b.id)
  const winners = completed.filter(t => t.pnl > 1e-8), losers = completed.filter(t => t.pnl < -1e-8)
  const exits = fills.filter(f => f.kind === 'exit')
  const grossProfit = sum(exits, f => Math.max(0, f.realizedPnl ?? 0)), grossLoss = -sum(exits, f => Math.min(0, f.realizedPnl ?? 0))
  const realized = grossProfit - grossLoss
  const unrealized = trades.some(t => t.unrealized === null) ? null : sum(trades, t => t.unrealized ?? 0)
  const marks = account.marks.filter(m => (!filter.symbol || m.symbol === filter.symbol) && m.time <= cutoff * 1000)
  const symbols = [...new Set(fills.map(f => f.symbol))]
  for (const symbol of symbols) {
    const price = quote(symbol)
    if (!price) continue
    const value = (side: 1 | -1) => account.positions.filter(p => p.symbol === symbol && p.side === side).reduce((v, p) => ({ unrealized: v.unrealized + Math.max(-p.margin, (price - p.entry) * p.quantity * side), margin: v.margin + p.margin }), { unrealized: 0, margin: 0 })
    marks.push({ symbol, time: cutoff * 1000, price, long: value(1), short: value(-1) })
  }
  // Group simultaneous observations before summing multiple instruments. Snapshots are
  // minute closes during execution, plus replay-boundary closes on intervals proven
  // not to touch orders; these are sampled equity, not intrabar equity lows.
  const events = new Map<number, { fills: PaperFill[]; marks: PaperMark[] }>()
  const at = (time: number) => { if (!events.has(time)) events.set(time, { fills: [], marks: [] }); return events.get(time)! }
  fills.forEach(f => at(f.time).fills.push(f)); marks.forEach(m => at(m.time).marks.push(m))
  const firstEntry = fills.find(f => f.symbol === benchmarkSymbol && f.kind === 'entry')
  const latest = new Map<string, PaperMark>(), points: AnalysisPoint[] = []
  let running = 0, peak = initial, maxDrawdown = 0, maxDrawdownPercent = 0
  if (fills.length) points.push({ time: fills[0].time, realized: 0, equity: initial, drawdown: 0, drawdownPercent: 0, margin: 0, benchmark: firstEntry && firstEntry.time === fills[0].time ? initial : null })
  for (const [time, event] of [...events].sort((a, b) => a[0] - b[0])) {
    if (!fills.length || time < fills[0].time) continue
    running += sum(event.fills, f => f.realizedPnl ?? 0)
    event.marks.forEach(m => latest.set(m.symbol, m))
    let floating = 0, margin = 0
    for (const m of latest.values()) {
      const sides = filter.side === 'all' ? [m.long, m.short] : [m[filter.side]]
      floating += sum(sides, s => s.unrealized); margin += sum(sides, s => s.margin)
    }
    const equity = initial + running + floating
    peak = Math.max(peak, equity)
    const drawdown = peak - equity, drawdownPercent = peak > 0 ? drawdown / peak * 100 : 0
    maxDrawdown = Math.max(maxDrawdown, drawdown); maxDrawdownPercent = Math.max(maxDrawdownPercent, drawdownPercent)
    const benchmarkPrice = latest.get(benchmarkSymbol)?.price
    points.push({ time, realized: running, equity, drawdown, drawdownPercent, margin,
      benchmark: firstEntry && time >= firstEntry.time && benchmarkPrice ? initial * benchmarkPrice / firstEntry.price : null })
  }
  let winStreak = 0, lossStreak = 0, maxWinStreak = 0, maxLossStreak = 0
  completed.forEach(t => { winStreak = t.pnl > 1e-8 ? winStreak + 1 : 0; lossStreak = t.pnl < -1e-8 ? lossStreak + 1 : 0; maxWinStreak = Math.max(maxWinStreak, winStreak); maxLossStreak = Math.max(maxLossStreak, lossStreak) })
  const averageWin = winners.length ? sum(winners, t => t.pnl) / winners.length : null
  const averageLoss = losers.length ? sum(losers, t => t.pnl) / losers.length : null
  return { initial, fills, trades, completed, winners, losers, grossProfit, grossLoss, realized, unrealized,
    total: unrealized === null ? null : realized + unrealized,
    winRate: completed.length ? winners.length / completed.length * 100 : null,
    profitFactor: grossLoss ? grossProfit / grossLoss : grossProfit ? Infinity : null,
    averageWin, averageLoss, payoff: averageWin !== null && averageLoss !== null ? averageWin / -averageLoss : null,
    expectancy: completed.length ? sum(completed, t => t.pnl) / completed.length : null,
    maxWin: winners.length ? Math.max(...winners.map(t => t.pnl)) : null,
    maxLoss: losers.length ? Math.min(...losers.map(t => t.pnl)) : null,
    averageDuration: completed.length ? sum(completed, t => t.exitTime! - t.entryTime) / completed.length : null,
    maxWinStreak, maxLossStreak, maxDrawdown, maxDrawdownPercent, points,
    margin: sum(account.positions.filter(p => accepts(p, filter)), p => p.margin),
    orderMargin: sum(account.orders.filter(p => accepts(p, filter)), p => p.margin),
  }
}
export type PaperAnalysis = ReturnType<typeof analyzePaper>
export const analysisMetrics = (a: PaperAnalysis): [string, number | null, string][] => [
  ['总损益（含浮盈亏，未计费）', a.total, 'USDT'], ['已实现损益（未计费）', a.realized, 'USDT'], ['未实现损益', a.unrealized, 'USDT'],
  ['毛利润（平仓成交）', a.grossProfit, 'USDT'], ['毛亏损（平仓成交）', -a.grossLoss, 'USDT'], ['最大权益回撤（采样）', a.maxDrawdown, 'USDT'], ['最大权益回撤率（采样）', a.maxDrawdownPercent, '%'],
  ['完整交易数', a.completed.length, '笔'], ['未完成交易数', a.trades.length - a.completed.length, '笔'], ['盈利交易数', a.winners.length, '笔'], ['亏损交易数', a.losers.length, '笔'], ['保本交易数', a.completed.length - a.winners.length - a.losers.length, '笔'],
  ['胜率', a.winRate, '%'], ['盈利因子（平仓成交）', a.profitFactor, '倍'], ['手续费（未模拟）', null, 'USDT'], ['平均盈利', a.averageWin, 'USDT'], ['平均亏损', a.averageLoss, 'USDT'],
  ['平均盈亏比', a.payoff, '倍'], ['最大盈利', a.maxWin, 'USDT'], ['最大亏损', a.maxLoss, 'USDT'], ['每笔预期收益', a.expectancy, 'USDT'],
  ['最长连胜', a.maxWinStreak, '笔'], ['最长连亏', a.maxLossStreak, '笔'], ['平均持仓时长', a.averageDuration === null ? null : a.averageDuration / 60000, '分钟'], ['持仓保证金', a.margin, 'USDT'], ['委托占用保证金', a.orderMargin, 'USDT'],
]
export function analysisCsv(rows: (string | number | null)[][]) {
  return '\ufeff' + rows.map(row => row.map(value => {
    const text = value === null ? '' : String(value)
    // Escape spreadsheet formulas in text fields while retaining negative numeric values.
    const safe = typeof value === 'string' && /^[=+\-@\t\r]/.test(text) ? "'" + text : text
    return /[",\r\n]/.test(safe) ? '"' + safe.replace(/"/g, '""') + '"' : safe
  }).join(',')).join('\r\n')
}
const iso = (time: number | null) => time === null ? null : new Date(time).toISOString()
export const tradeCsvRows = (a: PaperAnalysis): (string | number | null)[][] => [
  ['trade_id', 'symbol', 'direction', 'status', 'entry_time', 'entry_price', 'exit_time', 'exit_price', 'size', 'closed_size', 'remaining_size', 'pnl', 'pnl_percent', 'fee', 'unrealized_pnl', 'pnl_basis'],
  ...a.trades.map(t => [t.id, t.symbol, t.side === 1 ? 'long' : 'short', t.status, iso(t.entryTime), t.entryPrice, iso(t.exitTime), t.exitPrice, t.size, t.closedSize, t.remaining, t.pnl, t.roi, null, t.unrealized, 'realized_excluding_unsimulated_fees; ROI=realized/closed_margin*100']),
]
export const fillCsvRows = (a: PaperAnalysis): (string | number | null)[][] => [
  ['trade_id', 'execution_id', 'symbol', 'direction', 'type', 'time', 'price', 'size', 'margin', 'pnl', 'fee', 'reason'],
  ...a.fills.map(f => [f.positionId, f.id, f.symbol, f.side === 1 ? 'long' : 'short', f.kind, iso(f.time), f.price, f.quantity, f.margin, f.realizedPnl ?? null, f.fee, f.reason]),
]
