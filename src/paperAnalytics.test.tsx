// @vitest-environment jsdom
import React, { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { beforeEach, afterEach, describe, it, expect } from 'vitest'
import { usePaperTrading, type PaperTrading } from './usePaperTrading'
import { analyzePaper, analysisCsv, fillCsvRows, tradeCsvRows } from './paperAnalytics'
let root: Root, paper: PaperTrading, clock = 60
function Harness({ btc = 100, eth = 200 }: { btc?: number; eth?: number }) { paper = usePaperTrading([], clock, { BTCUSDT: btc, ETHUSDT: eth }); return null }
const analysis = (symbol = '', side: 'all' | 'long' | 'short' = 'all') => analyzePaper(paper.account, paper.quote, clock, { symbol, side }, symbol || 'BTCUSDT')
const price = async (btc: number, eth = 200) => { clock += 60; await act(async () => root.render(<Harness btc={btc} eth={eth} />)) }
beforeEach(async () => { clock = 60; Object.defineProperty(window, 'localStorage', { configurable: true, value: { getItem: () => null, setItem: () => {} } }); Object.assign(globalThis, { IS_REACT_ACT_ENVIRONMENT: true }); root = createRoot(document.createElement('div')); await act(async () => root.render(<Harness />)) })
afterEach(async () => { await act(async () => root.unmount()) })
describe('paper analysis sourced from actual account operations', () => {
  it('groups add / partial close / add / close under one id and keeps execution economics', async () => {
    await act(async () => paper.place('BTCUSDT', 1, 100, 5)) // qty 5
    await price(125)
    await act(async () => paper.place('BTCUSDT', 1, 100, 5)) // qty 4, entry 111.111
    const id = paper.account.positions[0].id
    await price(120)
    await act(async () => paper.close(paper.account.positions[0], 50)) // qty 4.5, pnl40
    let a = analysis()
    expect(a.trades).toHaveLength(1); expect(a.completed).toHaveLength(0); expect(a.realized).toBeCloseTo(40); expect(a.winRate).toBeNull()
    await act(async () => paper.place('BTCUSDT', 1, 60, 5)) // qty2.5
    await price(130)
    await act(async () => paper.close(paper.account.positions[0])) // pnl110
    a = analysis()
    expect(a.trades[0]).toMatchObject({ id, status: '已平仓', size: 11.5, closedSize: 11.5, remaining: 0 })
    expect(a.fills.every(f => f.positionId === id)).toBe(true)
    expect(a.realized).toBeCloseTo(150); expect(a.trades[0].roi).toBeCloseTo(150 / 260 * 100)
    expect(a.completed).toHaveLength(1); expect(a.winRate).toBe(100); expect(a.profitFactor).toBe(Infinity)
    expect(tradeCsvRows(a)[1][0]).toBe(id); expect(tradeCsvRows(a)[1][13]).toBeNull(); expect(fillCsvRows(a)).toHaveLength(6)
  })
  it('settles partial TP then stop into one losing roundtrip and uses each exit for gross PnL', async () => {
    await act(async () => paper.place('BTCUSDT', 1, 100, 5))
    await act(async () => { paper.protect(paper.account.positions[0].id, 'takeProfit', 110, 50); paper.protect(paper.account.positions[0].id, 'stopLoss', 85, 100) })
    await act(async () => paper.applyAdvance({ BTCUSDT: [{ time: 60000, open: 100, high: 111, low: 99, close: 110, volume: 1 }, { time: 120000, open: 110, high: 111, low: 84, close: 85, volume: 1 }] }, 180))
    clock = 180
    const a = analysis()
    expect(a.completed).toHaveLength(1); expect(a.realized).toBeCloseTo(-12.5); expect(a.grossProfit).toBe(25); expect(a.grossLoss).toBe(37.5)
    expect(a.profitFactor).toBeCloseTo(2 / 3); expect(a.winRate).toBe(0)
    expect(a.fills.map(f => f.reason)).toEqual(['市价开仓', '止盈', '止损'])
    expect(a.points.slice(-1)[0]?.equity).toBe(987.5); expect(a.maxDrawdown).toBe(62.5)
  })
  it('includes pending limit fills in the same position id and preserves requested price / quantity', async () => {
    await act(async () => { paper.place('BTCUSDT', 1, 100, 5); paper.place('BTCUSDT', 1, 90, 5, 90) })
    expect(analysis().fills).toHaveLength(1)
    await act(async () => paper.applyAdvance({ BTCUSDT: [{ time: 60000, open: 89, high: 91, low: 88, close: 90, volume: 1 }] }, 120))
    expect(paper.account.fills[1]).toMatchObject({ positionId: 1, quantity: 5, price: 90, margin: 90, reason: '限价开仓' })
    expect(analysis().trades).toHaveLength(1)
  })
  it('filters simultaneous long / short / symbols without mixing floating PnL or margin', async () => {
    await act(async () => { paper.place('BTCUSDT', 1, 100, 5); paper.place('BTCUSDT', -1, 100, 5); paper.place('ETHUSDT', 1, 100, 5) })
    await price(110, 220)
    expect(analysis().unrealized).toBe(50)
    expect(analysis('BTCUSDT', 'long').unrealized).toBe(50)
    expect(analysis('BTCUSDT', 'short').unrealized).toBe(-50)
    expect(analysis('ETHUSDT').points.slice(-1)[0]?.equity).toBe(1050)
    expect(analysis('ETHUSDT').margin).toBe(100)
    expect(analysis('ETHUSDT').points.slice(-1)[0]?.benchmark).toBe(1100)
  })
  it('uses true intermediate floating peaks for sampled equity drawdown', async () => {
    await act(async () => paper.place('BTCUSDT', 1, 100, 5))
    await act(async () => paper.applyAdvance({ BTCUSDT: [{ time: 60000, open: 100, high: 120, low: 100, close: 120, volume: 1 }, { time: 120000, open: 120, high: 120, low: 105, close: 105, volume: 1 }] }, 180))
    await price(105); clock = 180
    const a = analysis()
    expect(a.realized).toBe(0); expect(a.unrealized).toBe(25); expect(a.maxDrawdown).toBe(75); expect(a.maxDrawdownPercent).toBeCloseTo(75 / 1100 * 100)
  })
  it('tracks leverage margin adjustment and resets all analysis with the same account', async () => {
    await act(async () => paper.place('BTCUSDT', 1, 100, 5))
    await act(async () => paper.setLeverage('BTCUSDT', 10))
    expect(analysis().points.slice(-1)[0]?.margin).toBe(50)
    await act(async () => paper.setInitialBalance('USDT', 20000))
    expect(analysis().initial).toBe(20000)
    await act(async () => paper.reset())
    expect(analysis().trades).toHaveLength(0); expect(analysis().points).toHaveLength(0); expect(analysis().winRate).toBeNull(); expect(paper.account.marks).toHaveLength(0)
  })
  it('keeps drawdown invariant to ordering of separate symbol settlement marks', async () => {
    await act(async () => { paper.place('BTCUSDT', 1, 100, 5); paper.place('ETHUSDT', 1, 100, 5) })
    await act(async () => paper.applyAdvance({ BTCUSDT: [{ time: 60000, open: 100, high: 110, low: 100, close: 110, volume: 1 }], ETHUSDT: [{ time: 60000, open: 200, high: 200, low: 190, close: 190, volume: 1 }] }, 120))
    await price(110, 190)
    const a = analysis(), reversed = analyzePaper({ ...paper.account, marks: [...paper.account.marks].reverse() }, paper.quote, clock, { symbol: '', side: 'all' }, 'BTCUSDT')
    expect(a.points.slice(-1)[0]?.equity).toBe(1025); expect(reversed.maxDrawdown).toBe(a.maxDrawdown)
  })
  it('exports Excel-compatible CSV without losing precision or converting missing fees to zero', () => {
    expect(analysisCsv([['name', 'number', 'fee'], ['a,"b\nc', -1.123456789, null], ['=SUM(A1)', 0, null]]))
      .toBe('\ufeffname,number,fee\r\n"a,""b\nc",-1.123456789,\r\n\'=SUM(A1),0,')
  })
})
