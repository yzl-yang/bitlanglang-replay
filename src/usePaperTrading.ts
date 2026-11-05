import { useEffect, useRef, useState } from 'react'
import { loadClosedFrame, loadMinutes, type FuturesSymbol } from './binanceReplay'
import { limitFill, pnl, protectiveFill, requireCoverage, type SimOrder, type SimPosition } from './replayEngine'
import type { PreparedMinutes } from './useBarReplay'
import { touchesPaperOrder } from './paperReplayPreparation'

export interface PaperFill { id: number; positionId: number; symbol: string; side: 1 | -1; kind: 'entry' | 'exit'; time: number; price: number; quantity: number; margin: number; reason: string; fee: null; realizedPnl?: number }
export interface PaperClosedTrade extends SimPosition { positionId: number; closedAt: number; exit: number; realizedPnl: number; reason: string; fee: null }
export interface PaperMark { symbol: string; time: number; price: number; long: { unrealized: number; margin: number }; short: { unrealized: number; margin: number } }
export type PaperAccount = { leverages: Record<string, number>; initialBalances: Record<string, number>; closed: PaperClosedTrade[]; fills: PaperFill[]; marks: PaperMark[]; balances: Record<string, number>; positions: SimPosition[]; orders: SimOrder[]; log: string[] }
type Account = PaperAccount
export interface PaperOrderPreview { symbol: string; side: 1 | -1; margin: number; leverage: number; entry: number; priceLimit?: number; stopLoss?: number; takeProfit?: number; cutoff: number; asset: string }
const SETTINGS_KEY = 'bar-replay-initial-balances-v1'
function readInitialBalances(): Record<string, number> {
  try { return Object.fromEntries(Object.entries(JSON.parse(window.localStorage.getItem(SETTINGS_KEY) || '{}')).filter(([, n]) => typeof n === 'number' && Number.isFinite(n) && n > 0)) as Record<string, number> } catch { return {} }
}
const fresh = (initialBalances: Record<string, number> = {}): Account => ({ leverages: {}, initialBalances, closed: [], fills: [], marks: [], balances: {}, positions: [], orders: [], log: [] })
export const paperInitialBalance = (account: Account, asset: string) => account.initialBalances[asset] ?? (asset === 'BTC' ? 1 : 1000)
export const paperBalance = (account: Account, asset: string) => account.balances[asset] ?? paperInitialBalance(account, asset)
export const paperNumber = (n: number) => n.toLocaleString('en-US', { maximumSignificantDigits: 9, maximumFractionDigits: 12 })
export const paperMoney = (n: number, asset = 'USDT') => asset === 'USDT' ? (Math.abs(n) < 0.005 ? 0 : n).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 }) : paperNumber(n)
const dateLabel = (time: number) => new Date(time).toLocaleString('zh-CN', { timeZone: 'Asia/Shanghai', hour12: false })

/** Execute a quantity once, releasing exactly its share of isolated margin. */
function executeClose(account: Account, p: SimPosition, quantity: number, price: number, time: number, reason: string) {
  const fraction = Math.min(1, quantity / p.quantity)
  const portion = { ...p, quantity: p.quantity * fraction, margin: p.margin * fraction }
  const realizedPnl = Math.max(-portion.margin, pnl(portion, price))
  const id = 1000000 + account.closed.length
  account.closed.unshift({ ...portion, id, positionId: p.id, closedAt: time, exit: price, realizedPnl, reason, fee: null })
  account.fills.push({ id, positionId: p.id, symbol: p.symbol, side: p.side, kind: 'exit', time, price, quantity: portion.quantity, margin: portion.margin, reason, fee: null, realizedPnl })
  account.balances[p.asset] = paperBalance(account, p.asset) + realizedPnl
  account.log.unshift(`${dateLabel(time)} ${p.symbol} ${reason} ${paperNumber(price)} · ${Math.round(fraction * 100)}% · 盈亏 ${paperMoney(realizedPnl, p.asset)} ${p.asset}`)
  return fraction >= 1 ? null : { ...p, quantity: p.quantity - portion.quantity, margin: p.margin - portion.margin }
}
const copyAccount = (old: Account): Account => ({ ...old, closed: [...old.closed], fills: [...old.fills], marks: [...old.marks], balances: { ...old.balances }, positions: [...old.positions], orders: [...old.orders], log: [...old.log] })
function recordMark(account: Account, symbol: string, price: number, time: number) {
  const value = (side: 1 | -1) => account.positions.filter(p => p.symbol === symbol && p.side === side).reduce((v, p) => ({ unrealized: v.unrealized + Math.max(-p.margin, pnl(p, price)), margin: v.margin + p.margin }), { unrealized: 0, margin: 0 })
  account.marks.push({ symbol, price, time, long: value(1), short: value(-1) })
}
function mergePosition(positions: SimPosition[], added: SimPosition) {
  const existing = positions.find(p => p.symbol === added.symbol && p.side === added.side)
  if (!existing) return [...positions, added]
  const quantity = existing.quantity + added.quantity
  return positions.map(p => p.id === existing.id ? { ...p,
    quantity, entry: (p.entry * p.quantity + added.entry * added.quantity) / quantity,
    margin: p.margin + added.margin,
    // A full-position protection remains full after adding; explicit partial quantities stay fixed.
    takeProfitQuantity: p.takeProfitQuantity !== undefined && p.takeProfitQuantity >= p.quantity * (1 - 1e-10) ? quantity : p.takeProfitQuantity,
    stopLossQuantity: p.stopLossQuantity !== undefined && p.stopLossQuantity >= p.quantity * (1 - 1e-10) ? quantity : p.stopLossQuantity,
    ...(added.takeProfit !== undefined ? { takeProfit: added.takeProfit, takeProfitQuantity: undefined } : {}),
    ...(added.stopLoss !== undefined ? { stopLoss: added.stopLoss, stopLossQuantity: undefined } : {}),
  } : p)
}

function advanceAccount(old: Account, rows: PreparedMinutes, to: number): Account {
      const next = copyAccount(old)
      const events = Object.entries(rows).flatMap(([symbol, bars]) => bars.map(bar => ({ symbol, bar }))).sort((a, b) => a.bar.time - b.bar.time)
      for (const { symbol, bar } of events) {
        if (bar.valuationEnd !== undefined) {
          if (bar.valuationEnd > to * 1000) throw new Error('估值行情越过回放边界')
          // Revalidate against the live account: a leverage/protection edit during loading
          // must never turn a safe native bar into an approximate execution.
          if (touchesPaperOrder(symbol, bar, bar.valuationEnd, next.positions, next.orders)) throw new Error('持仓设置已变化，请重新播放以校验成交行情')
          recordMark(next, symbol, bar.close, bar.valuationEnd)
          continue
        }
        if (bar.time + 60000 > to * 1000) continue
        next.positions = next.positions.flatMap(p => {
          if (p.symbol !== symbol) return [p]
          let remaining: SimPosition | null = p
          for (let i = 0; remaining && i < 3; i++) {
            const hit = protectiveFill(remaining, [bar])
            if (!hit) break
            const kind = hit.reason === '止盈' ? 'takeProfit' : hit.reason === '止损' ? 'stopLoss' : null
            const quantity = kind ? remaining[`${kind}Quantity`] ?? remaining.quantity : remaining.quantity
            remaining = executeClose(next, remaining, quantity, hit.price, hit.time, hit.reason)
            if (remaining && kind) remaining = { ...remaining, [kind]: undefined, [`${kind}Quantity`]: undefined }
          }
          return remaining ? [remaining] : []
        })
        // Process newly filled quantities at this minute's end, never against older bars.
        next.orders = next.orders.filter(order => {
          if (order.symbol !== symbol) return true
          const fill = limitFill(order, [bar], to * 1000)
          if (!fill) return true
          const quantity = order.margin * order.leverage / order.price
          next.fills.push({ id: order.id, positionId: next.positions.find(p => p.symbol === symbol && p.side === order.side)?.id ?? order.id, symbol, side: order.side, kind: 'entry', time: fill.time, price: fill.price, quantity, margin: order.margin, reason: '限价开仓', fee: null })
          next.positions = mergePosition(next.positions, { id: order.id, symbol, asset: order.asset, side: order.side, entry: fill.price, quantity, margin: order.margin, openedAt: fill.time, stopLoss: order.stopLoss, takeProfit: order.takeProfit })
          next.log.unshift(`${dateLabel(fill.time)} ${symbol} 限价成交 ${paperNumber(fill.price)}`)
          return false
        })
        if (next.fills.some(f => f.symbol === symbol)) recordMark(next, symbol, bar.close, bar.time + 60000)
      }
      next.log = next.log.slice(0, 100)
      return next
}

/** Paper execution only. Charts, instruments and intervals remain owned by the shared workspace. */
export function usePaperTrading(markets: FuturesSymbol[], cutoff: number, prices: Record<string, number>, tradingReady = true) {
  const [account, setAccountState] = useState<Account>(() => fresh(readInitialBalances()))
  const accountRef = useRef(account)
  function setAccount(update: Account | ((old: Account) => Account)) {
    const next = typeof update === 'function' ? update(accountRef.current) : update
    accountRef.current = next; setAccountState(next)
  }
  const [message, setMessage] = useState('')
  const [limitDraft, setLimitDraft] = useState<{ symbol: string; price: number } | null>(null)
  const [orderPreview, setOrderPreview] = useState<PaperOrderPreview | null>(null)
  const previewRef = useRef<PaperOrderPreview | null>(null)
  const executionRef = useRef({ cutoff, tradingReady }); executionRef.current = { cutoff, tradingReady }
  const cancelPreview = () => { previewRef.current = null; setOrderPreview(null) }
  useEffect(() => { cancelPreview() }, [cutoff, tradingReady])
  const lastPrices = useRef<Record<string, number>>({})
  useEffect(() => { Object.assign(lastPrices.current, prices) }, [prices])
  useEffect(() => { try { window.localStorage.setItem(SETTINGS_KEY, JSON.stringify(account.initialBalances)) } catch { /* settings remain available for this session */ } }, [account.initialBalances])
  const sequence = useRef(0)
  const quote = (symbol: string) => prices[symbol] ?? lastPrices.current[symbol]
  const available = (asset: string) => paperBalance(accountRef.current, asset)
    - accountRef.current.positions.filter(p => p.asset === asset).reduce((n, p) => n + p.margin, 0)
    - accountRef.current.orders.filter(p => p.asset === asset).reduce((n, p) => n + p.margin, 0)
  const leverageFor = (symbol: string) => accountRef.current.leverages[symbol] ?? 5
  function previewOrder(symbol: string, side: 1 | -1, margin: number, leverage: number, priceLimit?: number) {
    if (!executionRef.current.tradingReady) return
    cancelPreview()
    const error = orderError(symbol, side, margin, leverage, priceLimit)
    if (error) { setMessage(error); return }
    const entry = priceLimit ?? quote(symbol)
    const next = { symbol, side, margin, leverage, priceLimit, entry, cutoff, asset: markets.find(m => m.symbol === symbol)?.quoteAsset ?? 'USDT' }
    previewRef.current = next; setOrderPreview(next); setLimitDraft(null); setMessage('')
  }
  function updatePreview(kind: 'stopLoss' | 'takeProfit', price?: number) {
    if (!previewRef.current) return
    const next = { ...previewRef.current, [kind]: price }
    previewRef.current = next; setOrderPreview(next)
  }
  function confirmPreview() {
    const draft = previewRef.current
    if (!draft || !executionRef.current.tradingReady) return false
    if (draft.cutoff !== executionRef.current.cutoff || (draft.priceLimit === undefined && draft.entry !== quote(draft.symbol))) {
      cancelPreview(); setMessage('回放价格已变化，请重新预览订单'); return false
    }
    const error = orderError(draft.symbol, draft.side, draft.margin, draft.leverage, draft.priceLimit, { stopLoss: draft.stopLoss, takeProfit: draft.takeProfit })
    if (error) { setMessage(error); return false }
    // Consume synchronously so repeated clicks cannot submit the same draft twice.
    cancelPreview()
    return place(draft.symbol, draft.side, draft.margin, draft.leverage, draft.priceLimit, { stopLoss: draft.stopLoss, takeProfit: draft.takeProfit })
  }
  function setLeverage(symbol: string, leverage: number) {
    if (!Number.isFinite(leverage) || leverage < 1 || leverage > 100) return false
    const old = accountRef.current, asset = markets.find(m => m.symbol === symbol)?.quoteAsset ?? 'USDT'
    const positions = old.positions.map(p => p.symbol === symbol ? { ...p, margin: p.quantity * p.entry / leverage } : p)
    const orders = old.orders.map(o => o.symbol === symbol ? { ...o, margin: o.margin * o.leverage / leverage, leverage } : o)
    const extra = positions.reduce((n, p, i) => n + p.margin - old.positions[i].margin, 0) + orders.reduce((n, o, i) => n + o.margin - old.orders[i].margin, 0)
    if (extra > available(asset) + 1e-8) { setMessage('可用余额不足以调整杠杆'); return false }
    const next = { ...old, marks: [...old.marks], positions, orders, leverages: { ...old.leverages, [symbol]: leverage } }
    if (quote(symbol)) recordMark(next, symbol, quote(symbol), cutoff * 1000)
    setAccount(next); return true
  }
  function orderError(symbol: string, side: 1 | -1, margin: number, leverage: number, priceLimit?: number, protection: { stopLoss?: number; takeProfit?: number } = {}) {
    const price = quote(symbol), asset = markets.find(m => m.symbol === symbol)?.quoteAsset ?? 'USDT'
    if (!price || !Number.isFinite(price)) return '当前回放时间没有可成交价格'
    if (!Number.isFinite(margin) || margin <= 0 || margin > available(asset)) return '请输入有效保证金，且不超过可用余额'
    if (!Number.isFinite(leverage) || leverage < 1 || leverage > 100) return '杠杆须在 1x 至 100x 之间'
    if (priceLimit !== undefined && (!Number.isFinite(priceLimit) || priceLimit <= 0)) return '请输入有效限价'
    const tick = Number(markets.find(m => m.symbol === symbol)?.filters?.find(f => f.filterType === 'PRICE_FILTER')?.tickSize)
    if (priceLimit !== undefined && tick > 0 && Math.abs(priceLimit / tick - Math.round(priceLimit / tick)) > 1e-6) return `限价须按 ${paperNumber(tick)} 的价格步长输入`
    const entry = priceLimit ?? price
    if ([...accountRef.current.positions, ...accountRef.current.orders].some(p => p.symbol === symbol) && leverageFor(symbol) !== leverage) return '请先调整该合约的杠杆'
    if (Object.entries(protection).some(([kind, value]) => value !== undefined && (!Number.isFinite(value) || value <= 0 || (kind === 'takeProfit' ? (value - entry) * side <= 0 : (value - entry) * side >= 0)))) return '止盈／止损价格与开仓方向不符'
    return null
  }
  function place(symbol: string, side: 1 | -1, margin: number, leverage: number, priceLimit?: number, protection: { stopLoss?: number; takeProfit?: number } = {}) {
    if (!executionRef.current.tradingReady) return false
    const error = orderError(symbol, side, margin, leverage, priceLimit, protection)
    if (error) { setMessage(error); return false }
    const price = quote(symbol), asset = markets.find(m => m.symbol === symbol)?.quoteAsset ?? 'USDT'
    const id = ++sequence.current
    if (priceLimit !== undefined) {
      setAccount(old => ({ ...old, leverages: { ...old.leverages, [symbol]: leverage }, orders: [...old.orders, { id, symbol, asset, side, price: priceLimit, margin, leverage, placedAt: cutoff * 1000, ...protection }] }))
      setMessage('限价委托已提交，等待后续分钟行情')
    } else {
      setAccount(old => {
        const next = copyAccount(old), quantity = margin * leverage / (priceLimit ?? price), allocatedMargin = margin * (price / (priceLimit ?? price))
        next.leverages = { ...old.leverages, [symbol]: leverage }
        next.fills.push({ id, positionId: old.positions.find(p => p.symbol === symbol && p.side === side)?.id ?? id, symbol, side, kind: 'entry', time: cutoff * 1000, price, quantity, margin: allocatedMargin, reason: '市价开仓', fee: null })
        next.positions = mergePosition(old.positions, { id, symbol, asset, side, quantity, entry: price, margin: allocatedMargin, openedAt: cutoff * 1000, ...protection })
        recordMark(next, symbol, price, cutoff * 1000)
        next.log = [`${dateLabel(cutoff * 1000)} ${symbol} ${side === 1 ? '买入做多' : '卖出做空'} ${paperNumber(price)}`, ...old.log].slice(0, 100)
        return next
      })
      setMessage(`模拟成交 · ${paperNumber(price)}`)
    }
    return true
  }
  function close(position: SimPosition, percent = 100) {
    if (!Number.isFinite(percent) || percent < 1 || percent > 100) return
    const price = quote(position.symbol)
    if (!price) return
    setAccount(old => {
      const current = old.positions.find(p => p.id === position.id)
      if (!current) return old
      const next = copyAccount(old)
      const remainder = executeClose(next, current, current.quantity * percent / 100, price, cutoff * 1000, '手动平仓')
      next.positions = next.positions.flatMap(p => p.id === current.id ? remainder ? [remainder] : [] : [p])
      recordMark(next, current.symbol, price, cutoff * 1000)
      next.log = next.log.slice(0, 100)
      return next
    })
  }
  function setInitialBalance(asset: string, value: number) {
    if (!Number.isFinite(value) || value <= 0) { setMessage('请输入大于 0 的账户资金'); return false }
    const delta = value - paperInitialBalance(account, asset)
    if (available(asset) + delta < 0) { setMessage('调整后资金不足以覆盖当前持仓及委托保证金'); return false }
    setAccount(old => ({ ...old, initialBalances: { ...old.initialBalances, [asset]: value }, balances: { ...old.balances, [asset]: value + (paperBalance(old, asset) - paperInitialBalance(old, asset)) } }))
    setMessage('账户初始资金已更新，已有盈亏保留'); return true
  }
  function protect(id: number, kind: 'stopLoss' | 'takeProfit', value?: number, percent = 100) {
    if (!Number.isFinite(percent) || percent < 1 || percent > 100) return false
    const position = accountRef.current.positions.find(p => p.id === id)
    if (!position) return false
    const price = quote(position.symbol)
    if (value !== undefined && (!price || !Number.isFinite(value) || value <= 0 ||
      (kind === 'takeProfit' ? (value - price) * position.side <= 0 : (value - price) * position.side >= 0))) {
      setMessage('止盈须在当前价格盈利方向，止损须在相反方向'); return false
    }
    setAccount(old => ({ ...old, positions: old.positions.map(p => p.id === id ? { ...p, [kind]: value, [`${kind}Quantity`]: value === undefined ? undefined : p.quantity * percent / 100 } : p) }))
    setMessage(value === undefined ? '已取消保护委托' : `${kind === 'stopLoss' ? '止损' : '止盈'}已设为 ${paperNumber(value)}`)
    return true
  }
  function applyAdvance(rows: PreparedMinutes, to: number) {
    cancelPreview()
    const next = advanceAccount(accountRef.current, rows, to)
    for (const [symbol, candles] of Object.entries(rows)) if (candles.length) lastPrices.current[symbol] = candles[candles.length - 1].close
    setAccount(next)
  }
  async function settleTo(from: number, to: number, stillCurrent: () => boolean) {
    if (to <= from || (!account.positions.length && !account.orders.length)) return
    let working = copyAccount(account)
    const isCurrent = () => stillCurrent() && accountRef.current === account
    const updatedPrices: Record<string, number> = {}
    const symbols = [...new Set([...working.positions, ...working.orders].map(p => p.symbol))]
    const applyMinutes = async (symbol: string, start: number, end: number) => {
      if (start >= end) return
      const minutes = await loadMinutes(symbol, start * 1000, end * 1000)
      if (!isCurrent()) throw new DOMException('账户或回放状态已变化，请重试', 'AbortError')
      requireCoverage(minutes, start * 1000, end * 1000)
      working = advanceAccount(working, { [symbol]: minutes }, end)
      if (minutes.length) updatedPrices[symbol] = minutes[minutes.length - 1].close
    }
    // Closed daily OHLC can prove that no order level was touched. Only
    // candidate days need minute execution; no coarse-bar fills are committed.
    for (const symbol of symbols) {
      const day = 86400, firstDay = Math.min(to, Math.ceil(from / day) * day)
      await applyMinutes(symbol, from, firstDay)
      const finalDay = Math.floor(to / day) * day
      for (let start = firstDay; start < finalDay; start += 499 * day) {
        if (!isCurrent()) throw new DOMException('账户或回放状态已变化，请重试', 'AbortError')
        if (!working.positions.some(p => p.symbol === symbol) && !working.orders.some(p => p.symbol === symbol)) break
        const end = Math.min(finalDay, start + 499 * day)
        const days = await loadClosedFrame(symbol, '1d', day * 1000, start * 1000, end * 1000)
        for (const bar of days) {
          const candidate = working.positions.some(p => p.symbol === symbol && protectiveFill(p, [bar])) || working.orders.some(o => o.symbol === symbol && limitFill(o, [bar], bar.time + day * 1000))
          if (candidate) await applyMinutes(symbol, bar.time / 1000, bar.time / 1000 + day)
          else recordMark(working, symbol, bar.close, bar.time + day * 1000)
          updatedPrices[symbol] = bar.close
        }
      }
      if (finalDay >= firstDay) await applyMinutes(symbol, finalDay, to)
      // A boundary-aligned jump still needs an up-to-date quote for hidden holdings.
      if (working.positions.some(p => p.symbol === symbol)) {
        const last = await loadMinutes(symbol, (to - 60) * 1000, to * 1000)
        requireCoverage(last, (to - 60) * 1000, to * 1000)
        updatedPrices[symbol] = last[0].close
      }
    }
    if (!isCurrent()) throw new DOMException('账户或回放状态已变化，请重试', 'AbortError')
    working.closed.sort((a, b) => b.closedAt - a.closedAt)
    Object.assign(lastPrices.current, updatedPrices)
    setAccount(working)
  }
  return { account, message, orderPreview, previewOrder, updatePreview, cancelPreview, confirmPreview, available, quote, place, close, protect, setInitialBalance, applyAdvance, limitDraft, setLimitDraft, settleTo, leverageFor, setLeverage,
    cancel: (id: number) => setAccount(old => ({ ...old, orders: old.orders.filter(o => o.id !== id) })),
    reset: () => { cancelPreview(); sequence.current = 0; setAccount(old => fresh(old.initialBalances)); setMessage(''); setLimitDraft(null); lastPrices.current = {} },
    symbols: [...new Set([...account.positions.map(p => p.symbol), ...account.orders.map(o => o.symbol)])],
  }
}
export type PaperTrading = ReturnType<typeof usePaperTrading>
