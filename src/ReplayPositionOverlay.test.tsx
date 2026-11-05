// @vitest-environment jsdom
import React, { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { beforeEach, afterEach, expect, it, vi } from 'vitest'
import type { IChartApi, ISeriesApi } from 'lightweight-charts'
import { ReplayPositionOverlay } from './ReplayPositionOverlay'
import { usePaperTrading, type PaperTrading } from './usePaperTrading'
let root: Root, host: HTMLDivElement, paper: PaperTrading
const chart = { panes: () => [{ getHeight: () => 400 }] } as unknown as IChartApi
const series = { priceToCoordinate: (p: number) => 300 - p, coordinateToPrice: (y: number) => 300 - y } as unknown as ISeriesApi<'Candlestick'>
function Harness({ ready = true } = {}) {
  paper = usePaperTrading([], 60, { BTCUSDT: 100 })
  return <ReplayPositionOverlay chart={chart} series={series} paper={paper} symbol="BTCUSDT" tick={.01} ready={ready} onEditStart={() => {}} />
}
beforeEach(async () => {
  vi.useFakeTimers()
  Object.assign(globalThis, { IS_REACT_ACT_ENVIRONMENT: true })
  HTMLDialogElement.prototype.showModal = function() { this.open = true }
  Object.defineProperty(window, 'localStorage', { configurable: true, value: { getItem: () => null, setItem: () => {} } })
  const captures = new WeakMap<Element, number>()
  HTMLElement.prototype.setPointerCapture = function(id) { captures.set(this, id) }
  HTMLElement.prototype.hasPointerCapture = function(id) { return captures.get(this) === id }
  HTMLElement.prototype.releasePointerCapture = function() { captures.delete(this) }
  host = document.createElement('div'); document.body.append(host); root = createRoot(host)
  await act(async () => root.render(<Harness />))
  await act(async () => { paper.place('BTCUSDT', 1, 100, 5); paper.place('BTCUSDT', -1, 100, 5) })
  await frame()
})
afterEach(async () => { await act(async () => root.unmount()); host.remove(); vi.useRealTimers() })
const frame = () => act(async () => { vi.advanceTimersByTime(20) })
const pointer = (target: Element, type: string, y: number) => act(async () => {
  const event = new MouseEvent(type, { bubbles: true, button: 0, clientY: y })
  Object.defineProperty(event, 'pointerId', { value: 1 }); target.dispatchEvent(event)
})
const button = (label: string) => host.querySelector<HTMLButtonElement>(`[aria-label="${label}"]`)!
const confirm = () => act(async () => [...document.querySelectorAll<HTMLButtonElement>('dialog button')].find(b => b.textContent === '确认')!.click())

it('keeps overlapping long take-profit and short stop-loss edits bound to their position ids', async () => {
  await act(async () => { paper.protect(1, 'takeProfit', 110); paper.protect(2, 'stopLoss', 110) }); await frame()
  const long = button('止盈1，拖动调整价格'), short = button('止损2，拖动调整价格')
  expect(long.textContent).toContain('多单 · 止盈')
  expect(short.textContent).toContain('空单 · 止损')
  await pointer(long, 'pointerdown', 190); await pointer(long, 'pointermove', 180)
  await pointer(short, 'pointerdown', 218); await pointer(short, 'pointermove', 170); await pointer(short, 'pointerup', 170)
  await frame()
  expect(host.querySelector('[data-edit-state="dragging"]')?.getAttribute('data-position-id')).toBe('1')
  await pointer(long, 'pointerup', 180)
  expect(document.querySelector('dialog')?.textContent).toContain('多单 · 确认止盈')
  await confirm()
  expect(paper.account.positions[0].takeProfit).toBe(120)
  expect(paper.account.positions[1].stopLoss).toBe(110)
})
it('starts dragging a stacked short entry label from its actual price without a vertical jump', async () => {
  const shortStop = [...host.querySelectorAll<HTMLButtonElement>('[data-position-id="2"][data-order-line="entry"] button')].find(b => b.textContent === '止损')!
  // Short label was pushed 28px below the coincident entry line.
  await pointer(shortStop, 'pointerdown', 228); await pointer(shortStop, 'pointermove', 218); await frame()
  expect(host.querySelector('[data-position-id="2"][data-order-line="stopLoss"]')?.getAttribute('data-price')).toBe('110')
  await pointer(shortStop, 'pointerup', 218); await confirm()
  expect(paper.account.positions[0].stopLoss).toBeUndefined()
  expect(paper.account.positions[1].stopLoss).toBe(110)
})
it('discards an outstanding protection edit when replay becomes unready', async () => {
  await act(async () => paper.protect(1, 'takeProfit', 110)); await frame()
  const target = button('止盈1，拖动调整价格')
  await pointer(target, 'pointerdown', 190); await pointer(target, 'pointermove', 180)
  await act(async () => root.render(<Harness ready={false} />)); await frame()
  expect(host.querySelector('[data-edit-state="dragging"]')).toBeNull()
  expect(paper.account.positions[0].takeProfit).toBe(110)
})
