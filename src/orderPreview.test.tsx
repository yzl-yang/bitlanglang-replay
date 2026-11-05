// @vitest-environment jsdom
import React, { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { beforeEach, afterEach, describe, it, expect, vi } from 'vitest'
import type { IChartApi, ISeriesApi } from 'lightweight-charts'
import { usePaperTrading, type PaperTrading } from './usePaperTrading'
import { ReplayOrderPreview } from './ReplayOrderPreview'
let root: Root, host: HTMLDivElement, paper: PaperTrading
const chart = { panes: () => [{ getHeight: () => 400 }] } as unknown as IChartApi
const series = { priceToCoordinate: (p: number) => 300 - p, coordinateToPrice: (y: number) => 300 - y } as unknown as ISeriesApi<'Candlestick'>
function Harness({ cutoff = 60, ready = true, price = 100 } = {}) {
  paper = usePaperTrading([], cutoff, { BTCUSDT: price }, ready)
  return <ReplayOrderPreview chart={chart} series={series} paper={paper} symbol="BTCUSDT" tick={.01} ready={ready} />
}
beforeEach(async () => {
  vi.useFakeTimers()
  Object.defineProperty(window, 'localStorage', { configurable: true, value: { getItem: () => null, setItem: () => {} } })
  Object.assign(globalThis, { IS_REACT_ACT_ENVIRONMENT: true })
  const captures = new WeakMap<Element, number>()
  HTMLElement.prototype.setPointerCapture = function(id) { captures.set(this, id) }
  HTMLElement.prototype.hasPointerCapture = function(id) { return captures.get(this) === id }
  HTMLElement.prototype.releasePointerCapture = function() { captures.delete(this) }
  host = document.createElement('div'); document.body.append(host); root = createRoot(host)
  await act(async () => root.render(<Harness />))
})
afterEach(async () => { await act(async () => root.unmount()); host.remove(); vi.useRealTimers() })
const frame = () => act(async () => { vi.advanceTimersByTime(20) })
const begin = async (side: 1 | -1 = 1, limit?: number) => { await act(async () => { paper.previewOrder('BTCUSDT', side, 100, 5, limit) }); await frame() }
const button = (label: string) => host.querySelector<HTMLButtonElement>(`[aria-label="${label}"]`)!
const click = (label: string) => act(async () => button(label).click())
const pointer = (target: Element, type: string, y: number) => act(async () => {
  const event = new MouseEvent(type, { bubbles: true, button: 0, clientY: y })
  Object.defineProperty(event, 'pointerId', { value: 1 }); target.dispatchEvent(event)
})
async function dragLabel(kind: '止盈' | '止损', from: number, to: number) {
  const label = button(`预览${kind}，拖动调整价格`)
  await pointer(label, 'pointerdown', from)
  expect(button('图表确认下单').disabled).toBe(true)
  await pointer(label, 'pointermove', to); await frame()
  expect(button(`预览${kind}，拖动调整价格`)).toBe(label)
  await pointer(label, 'pointerup', to)
  expect(paper.account.fills).toHaveLength(0)
  const accept = button(`确认预览${kind}`)
  if (accept && !accept.disabled) await click(`确认预览${kind}`)
}
describe('optional inline order preview', () => {
  it.each([1, -1] as const)('side %s opens with no protection and confirms only once', async side => {
    const before = paper.account
    await begin(side)
    expect(paper.account).toBe(before)
    expect(paper.available('USDT')).toBe(1000)
    expect(paper.orderPreview?.stopLoss).toBeUndefined()
    expect(paper.orderPreview?.takeProfit).toBeUndefined()
    expect(host.querySelectorAll('[data-preview-line]')).toHaveLength(1)
    expect(host.querySelector('.replay-preview-ticket')).toBeNull()
    expect(host.querySelector('.replay-preview-controls')?.textContent).toBe(`${side === 1 ? '买入' : '卖出'}止盈止损确认×`)
    const confirm = button('图表确认下单')
    await act(async () => { confirm.click(); confirm.click(); paper.confirmPreview() })
    expect(paper.account.fills).toHaveLength(1)
    expect(paper.account.positions[0]).toMatchObject({ side, entry: 100, margin: 100, quantity: 5 })
    expect(paper.account.positions[0].stopLoss).toBeUndefined()
    expect(paper.account.positions[0].takeProfit).toBeUndefined()
    await act(async () => paper.close(paper.account.positions[0]))
    expect(paper.account.positions).toHaveLength(0)
    expect(paper.account.closed).toHaveLength(1)
  })
  it.each([1, -1] as const)('side %s drags both protections, moves unique labels and persists adjusted values', async side => {
    await begin(side)
    await dragLabel('止盈', 200, 200 - side * 10)
    await dragLabel('止损', 200, 200 + side * 5)
    await dragLabel('止盈', 200 - side * 10, 200 - side * 15)
    expect(host.querySelector('[data-preview-pnl="takeProfit"]')?.textContent).toBe('+75.00 USDT')
    expect(host.querySelector('[data-preview-pnl="stopLoss"]')?.textContent).toBe('-25.00 USDT')
    expect(host.querySelectorAll('[data-preview-line]')).toHaveLength(3)
    expect(host.querySelectorAll('[aria-label="预览止盈，拖动调整价格"]')).toHaveLength(1)
    expect(host.querySelector<HTMLElement>('[data-preview-control="takeProfit"]')?.style.top).toBe(`${-side * 15}px`)
    await click('图表确认下单')
    expect(paper.account.positions[0]).toMatchObject({ side, takeProfit: 100 + side * 15, stopLoss: 100 - side * 5 })
  })
  it.each([1, -1] as const)('side %s can set only stop loss and it executes after confirmation', async side => {
    await begin(side)
    await dragLabel('止损', 200, 200 + side * 5)
    await click('图表确认下单')
    expect(paper.account.positions[0].takeProfit).toBeUndefined()
    expect(paper.account.positions[0].stopLoss).toBe(100 - side * 5)
    await act(async () => paper.applyAdvance({ BTCUSDT: [{ time: 60000, open: 100, high: 106, low: 94, close: 100, volume: 1 }] }, 120))
    expect(paper.account.positions).toHaveLength(0)
    expect(paper.account.closed[0]).toMatchObject({ reason: '止损', realizedPnl: -25 })
  })
  it('click and slight pointer movement do not silently set protection; cancelled drag restores unset', async () => {
    await begin()
    const label = button('预览止盈，拖动调整价格')
    await pointer(label, 'pointerdown', 200); await pointer(label, 'pointermove', 198); await pointer(label, 'pointerup', 198)
    await click('预览止盈，拖动调整价格')
    expect(paper.orderPreview?.takeProfit).toBeUndefined()
    await pointer(label, 'pointerdown', 200); await pointer(label, 'pointermove', 180); await pointer(label, 'pointercancel', 180)
    expect(paper.orderPreview?.takeProfit).toBeUndefined()
    expect(button('图表确认下单').disabled).toBe(false)
  })
  it('wrong-side protection blocks confirmation, can be removed, and cancelling leaves account untouched', async () => {
    const before = paper.account
    await begin(-1)
    await dragLabel('止损', 200, 210)
    expect(button('图表确认下单').disabled).toBe(true)
    await act(async () => { paper.confirmPreview() })
    expect(paper.account.fills).toHaveLength(0)
    await click('放弃预览止损调整'); await frame()
    expect(button('图表确认下单').disabled).toBe(false)
    expect(host.querySelectorAll('[data-preview-line]')).toHaveLength(1)
    await click('取消订单预览')
    expect(paper.orderPreview).toBeNull()
    expect(paper.account).toBe(before)
  })
  it('limits reserve only on confirm and retain a single protection through fill', async () => {
    await begin(1, 99)
    await act(async () => paper.updatePreview('takeProfit', 105))
    expect(paper.account.orders).toHaveLength(0)
    await click('图表确认下单')
    expect(paper.account.orders).toHaveLength(1)
    expect(paper.account.orders[0].stopLoss).toBeUndefined()
    await act(async () => paper.applyAdvance({ BTCUSDT: [{ time: 60000, open: 99, high: 100, low: 98, close: 99, volume: 1 }] }, 120))
    expect(paper.account.positions[0]).toMatchObject({ entry: 99, takeProfit: 105 })
    expect(paper.account.positions[0].stopLoss).toBeUndefined()
  })
  it('restores original protection on discard and updates profit live without placing an order', async () => {
    await begin()
    await dragLabel('止盈', 200, 190)
    expect(host.querySelector('[data-preview-pnl="takeProfit"]')?.textContent).toBe('+50.00 USDT')
    const target = button('预览止盈，拖动调整价格')
    await pointer(target, 'pointerdown', 190); await pointer(target, 'pointermove', 180); await frame()
    expect(host.querySelector('[data-preview-pnl="takeProfit"]')?.textContent).toBe('+100.00 USDT')
    expect(host.textContent).toContain('距现价 +20.00%')
    expect(host.querySelector('.replay-protection-area.takeProfit')).not.toBeNull()
    expect(button('图表确认下单').disabled).toBe(true)
    await pointer(target, 'pointerup', 180)
    await click('放弃预览止盈调整')
    expect(paper.orderPreview?.takeProfit).toBe(110)
    expect(paper.account.fills).toHaveLength(0)
    await click('移除预览止盈')
    expect(paper.orderPreview?.takeProfit).toBeUndefined()
  })
  it('navigation, readiness, reset and advance invalidate outstanding previews', async () => {
    await begin()
    const oldConfirm = paper.confirmPreview
    await act(async () => root.render(<Harness cutoff={120} />))
    await act(async () => { oldConfirm() })
    expect(paper.orderPreview).toBeNull()
    expect(paper.account.fills).toHaveLength(0)
    await begin()
    await act(async () => root.render(<Harness cutoff={120} ready={false} />))
    expect(paper.orderPreview).toBeNull()
    await act(async () => root.render(<Harness cutoff={120} />))
    await begin()
    await act(async () => paper.applyAdvance({}, 180))
    expect(paper.orderPreview).toBeNull()
    await begin()
    await act(async () => paper.reset())
    expect(paper.orderPreview).toBeNull()
  })
  it('revalidates balance and market price before confirmation', async () => {
    await begin()
    await act(async () => root.render(<Harness price={101} />))
    await act(async () => { paper.confirmPreview() })
    expect(paper.account.fills).toHaveLength(0)
    await begin()
    await act(async () => paper.place('BTCUSDT', -1, 1000, 5))
    await act(async () => { paper.confirmPreview() })
    expect(paper.account.fills).toHaveLength(1)
    expect(paper.message).toContain('可用余额')
  })
  it('adding without new protection preserves existing same-side protection', async () => {
    await act(async () => paper.place('BTCUSDT', 1, 100, 5, undefined, { stopLoss: 95, takeProfit: 105 }))
    await begin()
    await click('图表确认下单')
    expect(paper.account.positions).toHaveLength(1)
    expect(paper.account.positions[0]).toMatchObject({ quantity: 10, stopLoss: 95, takeProfit: 105 })
  })
})
