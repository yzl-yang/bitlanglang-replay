// @vitest-environment jsdom
import React, { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { beforeEach, afterEach, describe, it, expect } from 'vitest'
import { usePaperTrading, paperInitialBalance, paperBalance, type PaperTrading } from './usePaperTrading'
import { paperTradeAdapter } from './paperTradeAdapter'
let root: Root, host: HTMLDivElement, paper: PaperTrading
function Harness({ price = 100 }: { price?: number }) { paper = usePaperTrading([], 60, { BTCUSDT: price }); return null }
beforeEach(async () => {
  const stored = new Map<string, string>()
  Object.defineProperty(window, 'localStorage', { configurable: true, value: { getItem: (key: string) => stored.get(key) ?? null, setItem: (key: string, value: string) => stored.set(key, value), clear: () => stored.clear() } })
  Object.assign(globalThis, { IS_REACT_ACT_ENVIRONMENT: true }); host = document.createElement('div'); root = createRoot(host); await act(async () => root.render(<Harness />))
})
afterEach(async () => { await act(async () => root.unmount()); host.remove() })
describe('paper protection account', () => {
  it('values safe native candles without executing them, and atomically rejects a changed protection', async () => {
    await act(async () => paper.place('BTCUSDT', 1, 100, 5))
    const candle = { time: 60000, open: 100, high: 102, low: 98, close: 101, volume: 100, valuationEnd: 86400000 }
    await act(async () => paper.applyAdvance({ BTCUSDT: [candle] }, 86400))
    expect(paper.account.fills).toHaveLength(1)
    expect(paper.account.marks.at(-1)).toMatchObject({ time: 86400000, price: 101, long: { unrealized: 5, margin: 100 } })
    await act(async () => paper.protect(1, 'takeProfit', 101))
    const before = paper.account
    await act(async () => { expect(() => paper.applyAdvance({ BTCUSDT: [candle] }, 86400)).toThrow('持仓设置已变化') })
    expect(paper.account).toBe(before)
    await act(async () => { expect(() => paper.applyAdvance({ BTCUSDT: [candle] }, 86399)).toThrow('回放边界') })
    expect(paper.account).toBe(before)
  })
  it('keeps long/short ids, protection and quantity separate through alternating same-side additions', async () => {
    await act(async () => paper.place('BTCUSDT', 1, 100, 5))
    await act(async () => paper.place('BTCUSDT', -1, 100, 5))
    await act(async () => { paper.protect(1, 'takeProfit', 110); paper.protect(2, 'stopLoss', 110) })
    await act(async () => paper.place('BTCUSDT', 1, 100, 5))
    await act(async () => paper.place('BTCUSDT', -1, 100, 5))
    expect(paper.account.positions).toHaveLength(2)
    expect(paper.account.positions[0]).toMatchObject({ id: 1, side: 1, quantity: 10, margin: 200, takeProfit: 110, takeProfitQuantity: 10 })
    expect(paper.account.positions[1]).toMatchObject({ id: 2, side: -1, quantity: 10, margin: 200, stopLoss: 110, stopLossQuantity: 10 })
    await act(async () => paper.protect(1, 'takeProfit', 115))
    expect(paper.account.positions[1].stopLoss).toBe(110)
    await act(async () => paper.close(paper.account.positions[0], 50))
    expect(paper.account.positions[0].quantity).toBe(5)
    expect(paper.account.positions[1].quantity).toBe(10)
    expect(paper.account.fills.filter(f => f.kind === 'entry').map(f => f.positionId)).toEqual([1, 2, 1, 2])
  })
  it('preserves explicitly partial protection when adding to the same side', async () => {
    await act(async () => paper.place('BTCUSDT', 1, 100, 5))
    await act(async () => paper.protect(1, 'stopLoss', 95, 50))
    await act(async () => paper.place('BTCUSDT', 1, 100, 5))
    expect(paper.account.positions[0]).toMatchObject({ quantity: 10, stopLossQuantity: 2.5 })
  })
  it.each([1, -1] as const)('requires a future exact touch for side %s at prices above, below and equal to the quote', async side => {
    for (const target of [89998, 89999, 90000]) {
      await act(async () => { paper.reset(); root.render(<Harness price={89999} />) })
      await act(async () => paper.place('BTCUSDT', side, 1000, 5, target))
      expect(paper.account.positions).toHaveLength(0)
      expect(paper.account.fills).toHaveLength(0)
      expect(paper.account.orders).toHaveLength(1)
      expect(paper.available('USDT')).toBe(0)
      // Neither historical touch nor a gap entirely across the target is a fill.
      await act(async () => paper.applyAdvance({ BTCUSDT: [
        { time: 0, open: target, high: target, low: target, close: target, volume: 1 },
        { time: 60000, open: target - 2, high: target - 1, low: target - 3, close: target - 1, volume: 1 },
        { time: 120000, open: target + 2, high: target + 3, low: target + 1, close: target + 1, volume: 1 },
      ] }, 180))
      expect(paper.account.orders).toHaveLength(1)
      const touch = { time: 180000, open: target - 2, high: target, low: target - 3, close: target, volume: 1 }
      await act(async () => paper.applyAdvance({ BTCUSDT: [touch] }, 239))
      expect(paper.account.fills).toHaveLength(0)
      await act(async () => paper.applyAdvance({ BTCUSDT: [touch] }, 240))
      expect(paper.account.orders).toHaveLength(0)
      expect(paper.account.fills).toHaveLength(1)
      expect(paper.account.fills[0]).toMatchObject({ price: target, margin: 1000, reason: '限价开仓', time: 240000 })
      expect(paper.account.positions[0]).toMatchObject({ entry: target, margin: 1000 })
      expect(paper.available('USDT')).toBe(0)
      await act(async () => paper.applyAdvance({ BTCUSDT: [touch] }, 240))
      expect(paper.account.fills).toHaveLength(1)
    }
  })
  it('cancellation releases the full fractional reservation and prevents subsequent fills', async () => {
    await act(async () => { paper.setInitialBalance('USDT', 53.3462583); paper.place('BTCUSDT', 1, 53.3462583, 5, 101) })
    expect(paper.available('USDT')).toBe(0)
    await act(async () => paper.cancel(paper.account.orders[0].id))
    expect(paper.available('USDT')).toBe(53.3462583)
    await act(async () => paper.applyAdvance({ BTCUSDT: [{ time: 60000, open: 100, high: 102, low: 99, close: 101, volume: 1 }] }, 120))
    expect(paper.account.fills).toHaveLength(0)
  })
  it('starts execution and trade numbering at one after resetting the replay', async () => {
    await act(async () => paper.place('BTCUSDT', 1, 100, 5))
    await act(async () => paper.place('BTCUSDT', -1, 100, 5))
    expect(paper.account.positions[1].id).toBe(2)
    await act(async () => paper.reset())
    await act(async () => paper.place('BTCUSDT', 1, 100, 5))
    expect(paper.account.fills).toHaveLength(1)
    expect(paper.account.fills[0]).toMatchObject({ id: 1, positionId: 1 })
  })
  it('checks available funds between rapid submissions before React renders', async () => {
    await act(async () => { paper.setInitialBalance('USDT', 150) })
    await act(async () => { paper.place('BTCUSDT', 1, 100, 5); paper.place('BTCUSDT', 1, 100, 5) })
    expect(paper.account.positions).toHaveLength(1)
    expect(paper.account.positions[0].margin).toBe(100)
    expect(paper.available('USDT')).toBe(50)
  })
  it('keeps confirmed protective quantity fixed when adding to a position', async () => {
    await act(async () => paper.place('BTCUSDT', 1, 100, 5))
    await act(async () => paper.protect(paper.account.positions[0].id, 'takeProfit', 110, 50))
    await act(async () => paper.place('BTCUSDT', 1, 100, 5))
    expect(paper.account.positions[0]).toMatchObject({ quantity: 10, takeProfitQuantity: 2.5 })
    await act(async () => paper.applyAdvance({ BTCUSDT: [{ time: 60000, open: 100, high: 110, low: 100, close: 110, volume: 1 }] }, 120))
    expect(paper.account.closed[0]).toMatchObject({ quantity: 2.5, margin: 50, realizedPnl: 25 })
    expect(paper.account.positions[0]).toMatchObject({ quantity: 7.5, margin: 150, entry: 100, takeProfit: undefined })
  })
  it('adjusts leverage without changing quantity and rejects an unaffordable decrease atomically', async () => {
    await act(async () => { paper.setInitialBalance('USDT', 300) })
    await act(async () => paper.place('BTCUSDT', 1, 100, 5))
    await act(async () => { expect(paper.setLeverage('BTCUSDT', 10)).toBe(true) })
    expect(paper.account.positions[0]).toMatchObject({ quantity: 5, entry: 100, margin: 50 })
    await act(async () => { expect(paper.setLeverage('BTCUSDT', 1)).toBe(false) })
    expect(paper.account.positions[0].margin).toBe(50)
    expect(paper.leverageFor('BTCUSDT')).toBe(10)
  })
  it('merges repeated same-direction market fills by quantity-weighted average and preserves the opposite side', async () => {
    await act(async () => paper.place('BTCUSDT', 1, 100, 5))
    const id = paper.account.positions[0].id
    await act(async () => root.render(<Harness price={125} />))
    await act(async () => paper.place('BTCUSDT', 1, 100, 5))
    await act(async () => paper.place('BTCUSDT', -1, 100, 5))
    expect(paper.account.positions).toHaveLength(2)
    expect(paper.account.positions[0]).toMatchObject({ id, margin: 200, quantity: 9 })
    expect(paper.account.positions[0].entry).toBeCloseTo(1000 / 9)
    await act(async () => paper.close(paper.account.positions[0], 50))
    expect(paper.account.closed[0].realizedPnl).toBeCloseTo(62.5)
    expect(paper.account.positions[0]).toMatchObject({ quantity: 4.5, margin: 100 })
    expect(paper.account.positions[0].entry).toBeCloseTo(1000 / 9)
  })
  it('keeps a limit pending at its price, merges on touch, and retains requested price and margin on touch', async () => {
    await act(async () => paper.place('BTCUSDT', 1, 100, 5))
    await act(async () => paper.place('BTCUSDT', 1, 100, 5, 95))
    expect(paper.account.positions).toHaveLength(1)
    expect(paper.account.orders[0].price).toBe(95)
    await act(async () => paper.applyAdvance({ BTCUSDT: [{ time: 60000, open: 94, high: 95, low: 93, close: 94, volume: 1 }] }, 120))
    expect(paper.account.orders).toHaveLength(0)
    expect(paper.account.positions).toHaveLength(1)
    const p = paper.account.positions[0]
    expect(p.quantity).toBeCloseTo(5 + 500 / 95)
    expect(p.entry).toBeCloseTo(1000 / p.quantity)
    expect(p.margin).toBeCloseTo(200)
  })
  it('does not apply a later limit addition against earlier protective candles', async () => {
    await act(async () => paper.place('BTCUSDT', 1, 100, 5, undefined, { stopLoss: 95 }))
    await act(async () => paper.place('BTCUSDT', 1, 100, 5, 90))
    await act(async () => paper.applyAdvance({ BTCUSDT: [
      { time: 60000, open: 100, high: 100, low: 94, close: 96, volume: 1 },
      { time: 120000, open: 96, high: 96, low: 89, close: 90, volume: 1 },
    ] }, 180))
    expect(paper.account.closed[0]).toMatchObject({ exit: 95, margin: 100, realizedPnl: -25 })
    expect(paper.account.positions).toHaveLength(1)
    expect(paper.account.positions[0]).toMatchObject({ entry: 90, margin: 100, openedAt: 180000 })
  })
  it.each([1, -1] as const)('executes a partial stop once for side %s', async side => {
    await act(async () => paper.place('BTCUSDT', side, 100, 50))
    await act(async () => paper.protect(paper.account.positions[0].id, 'stopLoss', 100 - side, 25))
    await act(async () => paper.applyAdvance({ BTCUSDT: [
      { time: 60000, open: 100, high: 101, low: 99, close: 100, volume: 1 },
      { time: 120000, open: 100, high: 101, low: 99, close: 100, volume: 1 },
    ] }, 180))
    expect(paper.account.closed).toHaveLength(1)
    expect(paper.account.closed[0]).toMatchObject({ margin: 25, realizedPnl: -12.5 })
    expect(paper.account.positions[0]).toMatchObject({ margin: 75, quantity: 37.5, stopLoss: undefined })
    expect(paper.available('USDT')).toBe(912.5)
  })
  it.each([25, 50, 75, 100])('manually closes %s percent and releases proportional margin', async percent => {
    await act(async () => paper.place('BTCUSDT', 1, 100, 100))
    await act(async () => paper.close(paper.account.positions[0], percent))
    expect(paper.account.closed[0].margin).toBe(percent)
    expect(paper.account.closed[0].quantity).toBe(percent)
    expect(paper.available('USDT')).toBe(900 + percent)
    expect(paper.account.positions[0]?.margin ?? 0).toBe(100 - percent)
    if (percent < 100) {
      await act(async () => paper.close(paper.account.positions[0]))
      expect(paper.account.positions).toHaveLength(0)
      expect(new Set(paper.account.closed.map(p => p.id)).size).toBe(2)
      expect(paper.account.closed.reduce((n, p) => n + p.margin, 0)).toBe(100)
    }
  })
  it('executes a partial target once and later protects the remainder', async () => {
    await act(async () => paper.place('BTCUSDT', 1, 100, 50))
    const id = paper.account.positions[0].id
    await act(async () => { paper.protect(id, 'takeProfit', 101, 25); paper.protect(id, 'stopLoss', 99, 100) })
    await act(async () => paper.applyAdvance({ BTCUSDT: [
      { time: 60000, open: 100, high: 101.2, low: 99.9, close: 101, volume: 1 },
      { time: 120000, open: 101, high: 102, low: 100, close: 101, volume: 1 },
    ] }, 180))
    expect(paper.account.closed).toHaveLength(1)
    expect(paper.account.closed[0]).toMatchObject({ margin: 25, realizedPnl: 12.5 })
    expect(paper.account.positions[0]).toMatchObject({ margin: 75, quantity: 37.5, takeProfit: undefined })
    await act(async () => paper.applyAdvance({ BTCUSDT: [{ time: 180000, open: 100, high: 100, low: 99, close: 99, volume: 1 }] }, 240))
    expect(paper.account.positions).toHaveLength(0)
    expect(paper.account.closed[0].realizedPnl).toBe(-37.5)
    expect(paperBalance(paper.account, 'USDT')).toBe(975)
  })
  it('caps a previously confirmed protection at the remaining position after manual reduction', async () => {
    await act(async () => paper.place('BTCUSDT', -1, 100, 50))
    await act(async () => paper.protect(paper.account.positions[0].id, 'takeProfit', 99, 75))
    await act(async () => paper.close(paper.account.positions[0], 50))
    await act(async () => paper.applyAdvance({ BTCUSDT: [{ time: 60000, open: 100, high: 100, low: 99, close: 99, volume: 1 }] }, 120))
    expect(paper.account.positions).toHaveLength(0)
    expect(paper.account.closed[0]).toMatchObject({ margin: 50, quantity: 25, realizedPnl: 25 })
  })
  it.each([50, 100])('accounts for %sx notional, released margin, realized PnL and return', async leverage => {
    await act(async () => { paper.setInitialBalance('USDT', 5000) })
    await act(async () => paper.place('BTCUSDT', 1, 100, leverage, undefined, { takeProfit: 101 }))
    expect(paper.account.positions[0].quantity * 100).toBe(100 * leverage)
    expect(paper.available('USDT')).toBe(4900)
    await act(async () => paper.applyAdvance({ BTCUSDT: [{ time: 60000, open: 100, high: 101.2, low: 99.9, close: 101, volume: 1 }] }, 120))
    expect(paper.account.closed[0].realizedPnl).toBe(leverage)
    expect(paper.available('USDT')).toBe(5000 + leverage)
    const card = paperTradeAdapter(paper.account.closed[0])
    expect(card).toMatchObject({ leverage, pnlUsdt: leverage, leveragedReturn: leverage / 100, feeUsd: null, maxMarginUsd: 100, maxPositionValueUsd: 100 * leverage })
  })
  it('keeps realized PnL when changing initial funds and retains the setting on replay reset', async () => {
    await act(async () => paper.place('BTCUSDT', 1, 100, 100, undefined, { takeProfit: 101 }))
    await act(async () => paper.applyAdvance({ BTCUSDT: [{ time: 60000, open: 100, high: 101.2, low: 99.9, close: 101, volume: 1 }] }, 120))
    await act(async () => { paper.setInitialBalance('USDT', 1000) })
    expect(paperBalance(paper.account, 'USDT')).toBe(1100)
    await act(async () => paper.reset())
    expect(paperInitialBalance(paper.account, 'USDT')).toBe(1000)
    expect(paperBalance(paper.account, 'USDT')).toBe(1000)
    expect(paper.account.closed).toHaveLength(0)
    expect(JSON.parse(window.localStorage.getItem('bar-replay-initial-balances-v1')!).USDT).toBe(1000)
  })
  it('rejects insufficient account funds and caps 100x liquidation losses at posted margin', async () => {
    await act(async () => paper.place('BTCUSDT', -1, 100, 100))
    await act(async () => { expect(paper.setInitialBalance('USDT', 50)).toBe(false) })
    expect(paperInitialBalance(paper.account, 'USDT')).toBe(1000)
    await act(async () => paper.applyAdvance({ BTCUSDT: [{ time: 60000, open: 103, high: 104, low: 102, close: 103, volume: 1 }] }, 120))
    expect(paper.account.closed[0]).toMatchObject({ realizedPnl: -100, exit: 103 })
    expect(paperTradeAdapter(paper.account.closed[0]).leveragedReturn).toBe(-1)
    expect(paper.available('USDT')).toBe(900)
  })
  it('retains protection on a pending limit and closes only after its fill minute', async () => {
    await act(async () => paper.place('BTCUSDT', 1, 100, 5, 95, { stopLoss: 90, takeProfit: 110 }))
    expect(paper.account.orders[0].stopLoss).toBe(90)
    await act(async () => paper.applyAdvance({ BTCUSDT: [{ time: 60000, open: 100, high: 101, low: 89, close: 94, volume: 1 }] }, 120))
    expect(paper.account.positions[0]).toMatchObject({ entry: 95, stopLoss: 90, takeProfit: 110, openedAt: 120000 })
    await act(async () => paper.applyAdvance({ BTCUSDT: [{ time: 120000, open: 94, high: 95, low: 89, close: 90, volume: 1 }] }, 180))
    expect(paper.account.positions).toHaveLength(0)
    expect(paper.account.fills[paper.account.fills.length - 1]).toMatchObject({ kind: 'exit', price: 90, time: 180000 })
    expect(paper.available('USDT')).toBeCloseTo(1000 - 5 * 500 / 95)
  })
  it('updates and cancels protection without losing the position', async () => {
    await act(async () => paper.place('BTCUSDT', -1, 100, 5))
    const id = paper.account.positions[0].id
    await act(async () => paper.protect(id, 'takeProfit', 95))
    await act(async () => paper.protect(id, 'stopLoss', 104))
    expect(paper.account.positions[0]).toMatchObject({ takeProfit: 95, stopLoss: 104 })
    await act(async () => paper.protect(id, 'stopLoss', 99))
    expect(paper.account.positions[0].stopLoss).toBe(104)
    await act(async () => paper.protect(id, 'stopLoss', undefined))
    expect(paper.account.positions[0].stopLoss).toBeUndefined()
  })
})
