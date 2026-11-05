// @vitest-environment jsdom
import React, { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { beforeEach, afterEach, describe, it, expect } from 'vitest'
import { ReplayOrderPanel } from './ReplayOrderPanel'
import { usePaperTrading, type PaperTrading } from './usePaperTrading'

const market = { symbol: 'BTCUSDT', baseAsset: 'BTC', quoteAsset: 'USDT', contractType: 'PERPETUAL', status: 'TRADING', onboardDate: 0 }
let root: Root, host: HTMLDivElement, paper: PaperTrading
function Harness() {
  paper = usePaperTrading([market], 60, { BTCUSDT: 100 })
  return <ReplayOrderPanel market={market} ready paper={paper} onSearch={() => {}} onEditStart={() => {}} renderClosedTrade={() => null} />
}
beforeEach(async () => {
  const saved = new Map<string, string>()
  Object.defineProperty(window, 'localStorage', { configurable: true, value: { getItem: (key: string) => saved.get(key) ?? null, setItem: (key: string, value: string) => saved.set(key, value) } })
  Object.assign(globalThis, { IS_REACT_ACT_ENVIRONMENT: true })
  host = document.createElement('div'); document.body.append(host); root = createRoot(host)
  await act(async () => { root.render(<Harness />) })
})
afterEach(async () => { await act(async () => root.unmount()); host.remove() })
const cost = () => Number(host.querySelector<HTMLInputElement>('[aria-label="保证金"]')!.value)
const click = async (label: string) => act(async () => { host.querySelector<HTMLButtonElement>(`[aria-label="${label}"]`)!.click() })

describe('percentage allocation and actual paper orders', () => {
  it('shows the selected preview direction, switches without fills, and clears on cancel or confirm', async () => {
    const buy = () => host.querySelector<HTMLButtonElement>('[aria-label="买入做多"]')!
    const sell = () => host.querySelector<HTMLButtonElement>('[aria-label="卖出做空"]')!
    await click('买入做多')
    expect(buy().getAttribute('aria-pressed')).toBe('true')
    expect(buy().textContent).toContain('预览中')
    expect(sell().textContent).not.toContain('预览中')
    expect(host.querySelector('.replay-direction-status')?.textContent).toContain('开多 · 尚未下单')
    await act(async () => paper.updatePreview('takeProfit', 110))
    await click('买入做多')
    expect(paper.orderPreview?.takeProfit).toBe(110)
    await click('卖出做空')
    expect(sell().getAttribute('aria-pressed')).toBe('true')
    expect(buy().getAttribute('aria-pressed')).toBe('false')
    expect(host.querySelector('.replay-direction-status')?.textContent).toContain('开空 · 尚未下单')
    expect(paper.account.fills).toHaveLength(0)
    await act(async () => paper.cancelPreview())
    expect(host.querySelector('.has-preview')).toBeNull()
    await click('买入做多')
    await act(async () => { paper.confirmPreview() })
    expect(host.querySelector('.replay-direction-status')).toBeNull()
    expect(buy().getAttribute('aria-pressed')).toBe('false')
  })
  it('shows two decimals in the funds editor and preserves the original amount when saving unchanged', async () => {
    await act(async () => { paper.setInitialBalance('USDT', 53.3462583) })
    await click('修改账户资金')
    expect(host.querySelector<HTMLInputElement>('[aria-label="账户初始资金"]')!.value).toBe('53.35')
    await act(async () => host.querySelector('form')!.dispatchEvent(new Event('submit', { bubbles: true, cancelable: true })))
    expect(paper.available('USDT')).toBe(53.3462583)
    expect(host.querySelector<HTMLInputElement>('[aria-label="保证金"]')!.value).toBe('53.35')
    expect(host.querySelector('dl')!.textContent).toContain('266.73')
  })
  it('previews then opens a fresh account with the displayed 100% of the default 1000 USDT', async () => {
    expect(cost()).toBe(1000)
    await click('买入做多')
    expect(paper.orderPreview).not.toBeNull()
    await act(async () => { paper.confirmPreview() })
    expect(paper.account.positions).toHaveLength(1)
    expect(paper.account.positions[0].margin).toBe(1000)
    expect(paper.available('USDT')).toBe(0)
  })
  it.each([50, 53.3462583])('keeps the amount aligned after available funds change to %s, without rounding above them', async funds => {
    await act(async () => { paper.setInitialBalance('USDT', funds) })
    expect(cost()).toBe(Number(funds.toFixed(2)))
    expect(host.querySelector<HTMLInputElement>('[aria-label="仓位比例"]')!.value).toBe('100')
    await click('卖出做空')
    expect(paper.orderPreview).not.toBeNull()
    await act(async () => { paper.confirmPreview() })
    expect(paper.account.positions).toHaveLength(1)
    expect(paper.account.positions[0].margin).toBeCloseTo(funds, 10)
    expect(paper.message).not.toContain('请输入有效保证金')
  })
  it('recalculates a selected percentage after an order reserves margin', async () => {
    await act(async () => { [...host.querySelectorAll<HTMLButtonElement>('.replay-order-percent button')].find(b => b.textContent === '25%')!.click() })
    expect(cost()).toBe(250)
    await click('买入做多')
    expect(paper.orderPreview).not.toBeNull()
    await act(async () => { paper.confirmPreview() })
    expect(paper.available('USDT')).toBe(750)
    expect(cost()).toBe(187.5)
    await click('卖出做空')
    expect(paper.orderPreview).not.toBeNull()
    await act(async () => { paper.confirmPreview() })
    expect(paper.account.positions[1].margin).toBe(187.5)
  })
})
