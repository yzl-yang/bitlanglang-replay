import { useEffect, useState, type ReactNode } from 'react'
import type { FuturesSymbol } from './binanceReplay'
import { pnl } from './replayEngine'
import { ReplayPositionConfirm } from './ReplayPositionConfirm'
import { readReplayFavorites, REPLAY_FAVORITES_KEY, replaySymbolList } from './replaySymbolCatalog'
import { paperBalance, paperInitialBalance, paperMoney, paperNumber, type PaperTrading, type PaperClosedTrade } from './usePaperTrading'

export function ReplayOrderPanel({ market, ready, paper, onSearch, renderClosedTrade, onEditStart }: { market?: FuturesSymbol; ready: boolean; paper: PaperTrading; onSearch: () => void; onEditStart: () => void; renderClosedTrade: (trade: PaperClosedTrade, index: number) => ReactNode }) {
  const [type, setType] = useState<'market' | 'limit'>('market')
  const [manualCost, setManualCost] = useState('')
  const [actualManualCost, setActualManualCost] = useState(0)
  const [allocationPercent, setAllocationPercent] = useState<number | null>(100)
  const [limit, setLimit] = useState('')
  const [leverage, setLeverage] = useState(5)
  const [closing, setClosing] = useState<number[] | null>(null)
  const [actualFunds, setActualFunds] = useState(0)
  const [editingFunds, setEditingFunds] = useState(false), [funds, setFunds] = useState('')
  const symbol = market?.symbol ?? '', asset = market?.quoteAsset ?? 'USDT'
  const available = Math.max(0, paper.available(asset))
  // Percentage orders follow the available balance, including after fills or
  // a funds edit. Keep full precision at 100% so rounding cannot overspend.
  const actualCost = allocationPercent === null ? actualManualCost : available * (allocationPercent / 100)
  const cost = allocationPercent === null ? manualCost : asset === 'USDT' ? actualCost.toFixed(2) : String(actualCost)
  const setCost = (value: string) => { setAllocationPercent(null); setManualCost(value); setActualManualCost(Number(value)) }
  const previewSide = paper.orderPreview?.symbol === symbol ? paper.orderPreview.side : undefined
  const price = paper.quote(symbol)
  useEffect(() => { paper.setLimitDraft(type === 'limit' && Number(limit) > 0 ? { symbol, price: Number(limit) } : null); return () => paper.setLimitDraft(null) }, [symbol, type, limit])
  useEffect(() => { paper.cancelPreview(); setLimit(''); setClosing(null); setLeverage(paper.leverageFor(symbol)) }, [symbol])
  const floating = paper.account.positions.filter(p => p.asset === asset).reduce((n, p) => n + pnl(p, paper.quote(p.symbol) ?? p.entry), 0)
  useEffect(() => { setAllocationPercent(100); setManualCost(''); setEditingFunds(false) }, [asset])
  return <div className="replay-order-panel">
    {closing && <ReplayPositionConfirm title="确认平仓" valid={ready && closing.some(id => paper.account.positions.some(p => p.id === id))} onCancel={() => setClosing(null)} onConfirm={percent => { closing.forEach(id => { const p = paper.account.positions.find(p => p.id === id); if (p) paper.close(p, percent) }); setClosing(null) }} />}
    <div className="replay-order-market"><button className="replay-order-symbol" onClick={onSearch}><span>{symbol || '选择合约'}</span><svg viewBox="0 0 16 16" width="14" height="14" aria-hidden="true"><path d="m4 6 4 4 4-4" fill="none" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round" /></svg></button><small>模拟交易</small></div>
    <div className="replay-order-row"><span>逐仓 · 模拟</span><select disabled={!!paper.orderPreview} aria-label="模拟杠杆" value={leverage} onChange={e => { const n = Number(e.target.value); if (paper.setLeverage(symbol, n)) setLeverage(n) }}>{[1, 2, 3, 5, 10, 20, 50, 100].map(n => <option key={n} value={n}>{n}x 杠杆</option>)}</select></div>
    <div className={`replay-order-submit ${previewSide ? 'has-preview' : ''}`} data-preview-side={previewSide}>{([1, -1] as const).map(side => <button key={side} aria-label={side === 1 ? '买入做多' : '卖出做空'} disabled={!ready || !price || available <= 0} aria-pressed={previewSide === side} onClick={() => { if (previewSide === side) return; onEditStart(); paper.previewOrder(symbol, side, actualCost, leverage, type === 'limit' ? Number(limit) : undefined) }}><span>{previewSide === side && '✓ '}{side === 1 ? '开多' : '开空'}</span>{previewSide === side && <small>预览中</small>}</button>)}</div>
    {previewSide && <p className={`replay-direction-status ${previewSide === 1 ? 'long' : 'short'}`} role="status">正在预览{previewSide === 1 ? '开多' : '开空'} · 尚未下单</p>}
    <fieldset className="replay-order-fields" disabled={!!paper.orderPreview}>
    <div className="replay-order-tabs"><button className={type === 'market' ? 'active' : ''} onClick={() => setType('market')}>市价</button><button className={type === 'limit' ? 'active' : ''} onClick={() => setType('limit')}>限价</button></div>
    <label>价格{type === 'limit' ? <input aria-label="限价" type="number" min="0" value={limit} onChange={e => setLimit(e.target.value)} placeholder="输入委托价格" /> : <div className="replay-market-price">市场最优价 <small>模拟</small></div>}</label>
    <label>成本（保证金） <small>{asset}</small><input aria-label="保证金" type="number" min="0" value={cost} onBlur={() => { if (allocationPercent === null && manualCost !== '' && asset === 'USDT') setManualCost(actualManualCost.toFixed(2)) }} onChange={e => setCost(e.target.value)} /></label>
    <input aria-label="仓位比例" className="replay-cost-slider" type="range" min="0" max="100" step="1" value={allocationPercent ?? Math.min(100, Math.max(0, actualCost / Math.max(1e-10, available) * 100))} onChange={e => setAllocationPercent(Number(e.target.value))} />
    <div className="replay-order-percent">{[25, 50, 75, 100].map(n => <button key={n} aria-pressed={allocationPercent === n} onClick={() => setAllocationPercent(n)}>{n}%</button>)}</div>
    <dl><div><dt>可用余额</dt><dd>{paperMoney(paper.available(asset), asset)} {asset} <button aria-label="修改账户资金" onClick={() => { setActualFunds(paperInitialBalance(paper.account, asset)); setFunds(asset === 'USDT' ? paperInitialBalance(paper.account, asset).toFixed(2) : String(paperInitialBalance(paper.account, asset))); setEditingFunds(!editingFunds) }}>修改</button></dd></div><div><dt>委托价值</dt><dd>{paperMoney((actualCost || 0) * leverage, asset)}</dd></div></dl>
    {editingFunds && <form className="replay-funds-settings" onSubmit={e => { e.preventDefault(); if (paper.setInitialBalance(asset, actualFunds)) setEditingFunds(false) }}><input aria-label="账户初始资金" type="number" min="0.00000001" step="any" value={funds} onBlur={() => { if (funds !== '' && asset === 'USDT') setFunds(actualFunds.toFixed(2)) }} onChange={e => { setFunds(e.target.value); setActualFunds(Number(e.target.value)) }} /><button type="submit">保存</button><button type="button" onClick={() => setEditingFunds(false)}>取消</button></form>}
    </fieldset>
    {paper.orderPreview && <p className="replay-order-message">正在预览{paper.orderPreview.side === 1 ? '开多' : '开空'} · 请点击预览线上的「确认」</p>}
    {paper.message && <p className="replay-order-message" role="status">{paper.message}</p>}
    <div className="replay-paper-balance compact"><span>账户权益 <b>{(paperBalance(paper.account, asset) + floating).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 })} {asset}</b></span><span>已实现盈亏 <b>{paper.account.closed.filter(t => t.asset === asset).reduce((n, t) => n + t.realizedPnl, 0).toFixed(2)} {asset}</b></span><span>未实现盈亏 <b>{floating.toFixed(2)} {asset}</b></span></div>
    <section className="replay-paper-positions"><strong>持仓 · {paper.account.positions.length}</strong>{paper.account.positions.map(p => <div className="replay-paper-position" key={p.id}><div><b>{p.symbol} · {p.side === 1 ? '多' : '空'}</b><small>保证金 {paperMoney(p.margin, p.asset)} {p.asset} · 仓位 {paperMoney(p.quantity * p.entry, p.asset)} {p.asset}</small><small>开仓 {paperNumber(p.entry)}</small><small>盈亏 {paperMoney(pnl(p, paper.quote(p.symbol) ?? p.entry), p.asset)} {p.asset} · 收益率 {(pnl(p, paper.quote(p.symbol) ?? p.entry) / p.margin * 100).toFixed(2)}%</small></div><button disabled={!ready} onClick={() => { onEditStart(); setClosing([p.id]) }}>平仓</button></div>)}</section>
    <section className="replay-paper-positions"><strong>委托 · {paper.account.orders.length}</strong>{paper.account.orders.map(o => <div className="replay-paper-position" key={o.id}><div><b>{o.symbol} · {o.side === 1 ? '买入' : '卖出'}</b><small>限价 {paperNumber(o.price)}</small></div><button disabled={!ready} onClick={() => paper.cancel(o.id)}>撤单</button></div>)}</section>
    <section className="paper-trade-history" aria-label="已完成模拟交易"><strong>已完成交易 · {paper.account.closed.length}</strong>{paper.account.closed.map(renderClosedTrade)}</section>
    {paper.account.log.length > 0 && <details className="replay-paper-log"><summary>执行日志（{paper.account.log.length}）</summary>{paper.account.log.map((line, i) => <p key={i}>{line}</p>)}</details>}
    <p className="replay-order-note">本地模拟，按报价资产独立记账。暂不计手续费、资金费、滑点；保证金耗尽采用简化平仓。</p>
  </div>
}

export function ReplaySymbolSearch({ markets, onSelect, onClose }: { markets: FuturesSymbol[]; onSelect: (symbol: string) => void; onClose: () => void }) {
  const [query, setQuery] = useState(''), [favoritesOnly, setFavoritesOnly] = useState(false)
  const [favorites, setFavorites] = useState(readReplayFavorites)
  const toggleFavorite = (symbol: string) => {
    const next = favorites.includes(symbol) ? favorites.filter(s => s !== symbol) : [...favorites, symbol]
    setFavorites(next)
    try { window.localStorage.setItem(REPLAY_FAVORITES_KEY, JSON.stringify(next)) } catch { /* Keep favorites usable for this open dialog. */ }
  }
  useEffect(() => { const escape = (e: KeyboardEvent) => { if (e.key === 'Escape') onClose() }; window.addEventListener('keydown', escape); return () => window.removeEventListener('keydown', escape) }, [onClose])
  const filtered = replaySymbolList(markets, favorites, query, favoritesOnly)
  return <div className="replay-symbol-backdrop" onMouseDown={onClose}><section className="replay-symbol-dialog" role="dialog" aria-label="搜索币安合约" onMouseDown={e => e.stopPropagation()}><header><div><strong>币安 USDⓈ-M 合约</strong><small>当前可交易标的</small></div><button aria-label="关闭搜索" onClick={onClose}>×</button></header>
    <input autoFocus aria-label="搜索合约" placeholder="搜索名称或代码，如 BTC、SOL…" value={query} onChange={e => setQuery(e.target.value)} />
    <div className="replay-order-row"><select aria-label="报价资产筛选" defaultValue="USDT"><option value="USDT">USDT</option></select><select aria-label="合约类型筛选" defaultValue="perpetual"><option value="perpetual">永续</option></select><label className="replay-favorites-filter"><input type="checkbox" checked={favoritesOnly} onChange={e => setFavoritesOnly(e.target.checked)} />仅收藏</label></div>
    <small>{filtered.length} 个匹配合约</small><div className="replay-symbol-results">{filtered.map(m => <div className="replay-symbol-result" key={m.symbol} data-symbol={m.symbol}><button className="replay-symbol-select" onClick={() => { onSelect(m.symbol); onClose() }}><strong>{m.symbol}</strong><span>永续 · USDT</span></button><button className="replay-symbol-favorite" aria-label={`${favorites.includes(m.symbol) ? '取消收藏' : '收藏'} ${m.symbol}`} aria-pressed={favorites.includes(m.symbol)} onClick={() => toggleFavorite(m.symbol)}>{favorites.includes(m.symbol) ? '★' : '☆'}</button></div>)}{!filtered.length && <p>{favoritesOnly ? '没有匹配的收藏合约' : '没有匹配合约'}</p>}</div>
  </section></div>
}
