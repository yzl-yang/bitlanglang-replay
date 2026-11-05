import { useEffect, useRef, useState, type PointerEvent } from 'react'
import type { IChartApi, ISeriesApi } from 'lightweight-charts'
import { ReplayPositionConfirm } from './ReplayPositionConfirm'
import { pnl, type SimPosition } from './replayEngine'
import { paperMoney, paperNumber, type PaperTrading } from './usePaperTrading'

type Kind = 'stopLoss' | 'takeProfit'
export function ReplayPositionOverlay({ chart, series, paper, symbol, tick, ready, onEditStart }: {
  chart: IChartApi | null; series: ISeriesApi<'Candlestick'> | null; paper: PaperTrading; symbol: string; tick: number; ready: boolean; onEditStart: () => void
}) {
  const root = useRef<HTMLDivElement>(null)
  const positions = paper.account.positions.filter(p => p.symbol === symbol)
  const limits = paper.account.orders.filter(o => o.symbol === symbol).map(o => ({ key: `limit:${o.id}`, id: o.id, price: o.price, label: o.side === 1 ? '限价买入' : '限价卖出' }))
  if (paper.limitDraft?.symbol === symbol && !limits.some(o => o.price === paper.limitDraft!.price)) limits.push({ key: 'limit:draft', id: -1, price: paper.limitDraft.price, label: '限价预览' })
  const latestLimits = useRef(limits); latestLimits.current = limits
  const latest = useRef(positions); latest.current = positions
  const [geometry, setGeometry] = useState<Record<string, number>>({})
  const [drag, setDrag] = useState<{ id: number; kind: Kind; price: number } | null>(null)
  const [isDragging, setIsDragging] = useState(false)
  const [confirmOpen, setConfirmOpen] = useState(false)
  const [closing, setClosing] = useState<SimPosition | null>(null)
  const dragging = useRef(drag); dragging.current = drag
  const grabOffset = useRef(0)
  const createGesture = useRef<{ id: number; kind: Kind; y: number; moved: boolean } | null>(null)
  const quote = paper.quote(symbol)
  const quoteRef = useRef(quote); quoteRef.current = quote
  const discard = () => { createGesture.current = null; dragging.current = null; setDrag(null); setIsDragging(false); setConfirmOpen(false) }
  useEffect(() => { if (drag && !positions.some(p => p.id === drag.id)) discard() }, [symbol, positions.map(p => p.id).join(',')])
  useEffect(() => { if (!ready) discard() }, [ready])
  useEffect(() => {
    if (!drag) return
    const key = (e: KeyboardEvent) => { if (e.key === 'Escape') { e.preventDefault(); discard() } }
    window.addEventListener('keydown', key)
    return () => window.removeEventListener('keydown', key)
  }, [!!drag])
  useEffect(() => {
    if (!chart || !series || (!positions.length && !limits.length)) return
    let frame = 0, prior = ''
    const update = () => {
      const next: Record<string, number> = { height: chart.panes()[0]?.getHeight() ?? 0, quote: quoteRef.current ? series.priceToCoordinate(quoteRef.current) ?? -100 : -100 }
      for (const limit of latestLimits.current) next[limit.key] = series.priceToCoordinate(limit.price) ?? -100
      for (const p of latest.current) for (const kind of ['entry', 'stopLoss', 'takeProfit'] as const) {
        const price = dragging.current?.id === p.id && dragging.current.kind === kind ? dragging.current.price : p[kind]
        if (price !== undefined) next[`${p.id}:${kind}`] = series.priceToCoordinate(price) ?? -100
      }
      const json = JSON.stringify(next)
      if (json !== prior) { prior = json; setGeometry(next) }
      frame = requestAnimationFrame(update)
    }
    frame = requestAnimationFrame(update)
    return () => cancelAnimationFrame(frame)
  }, [chart, series, symbol, positions.length, limits.length])
  const snap = (value: number) => Number((Math.round(value / tick) * tick).toFixed(Math.min(12, Math.max(0, Math.ceil(-Math.log10(tick))))))
  function add(p: SimPosition, kind: Kind) {
    const price = paper.quote(symbol) ?? p.entry
    onEditStart()
    const next = { id: p.id, kind, price: p[kind] ?? snap(price * (1 + p.side * (kind === 'takeProfit' ? .005 : -.005))) }
    dragging.current = next; setDrag(next); setIsDragging(false)
  }
  function dragHandlers(p: SimPosition, kind: Kind, price: number, y: number) {
    return {
      onPointerDown: (e: PointerEvent<HTMLButtonElement>) => { if (!ready || e.button !== 0 || (dragging.current && (dragging.current.id !== p.id || dragging.current.kind !== kind))) return; e.stopPropagation(); e.preventDefault(); onEditStart(); e.currentTarget.setPointerCapture(e.pointerId); grabOffset.current = e.clientY - (root.current?.getBoundingClientRect().top ?? 0) - y; const next = { id: p.id, kind, price }; dragging.current = next; setDrag(next); setIsDragging(true) },
      onPointerMove: (e: PointerEvent<HTMLButtonElement>) => { if (!dragging.current || dragging.current.id !== p.id || dragging.current.kind !== kind || !e.currentTarget.hasPointerCapture(e.pointerId)) return; const rect = root.current?.getBoundingClientRect(); if (!rect || !series) return; const value = series.coordinateToPrice(e.clientY - rect.top - grabOffset.current); if (value !== null && value > 0) { const next = { ...dragging.current, price: snap(value) }; dragging.current = next; setDrag(next) } },
      onPointerUp: (e: PointerEvent<HTMLButtonElement>) => { if (dragging.current?.id !== p.id || dragging.current.kind !== kind || !e.currentTarget.hasPointerCapture(e.pointerId)) return; setIsDragging(false); setConfirmOpen(true); if (e.currentTarget.hasPointerCapture(e.pointerId)) e.currentTarget.releasePointerCapture(e.pointerId) },
      onPointerCancel: discard,
    }
  }
  function createHandlers(p: SimPosition, kind: Kind) {
    return {
      onPointerDown: (e: PointerEvent<HTMLButtonElement>) => {
        if (!ready || e.button !== 0 || createGesture.current || (dragging.current && (dragging.current.id !== p.id || dragging.current.kind !== kind))) return
        e.stopPropagation(); e.preventDefault(); onEditStart()
        createGesture.current = { id: p.id, kind, y: e.clientY, moved: false }
        grabOffset.current = e.clientY - (root.current?.getBoundingClientRect().top ?? 0) - (geometry[`${p.id}:entry`] ?? 0)
        e.currentTarget.setPointerCapture(e.pointerId)
      },
      onPointerMove: (e: PointerEvent<HTMLButtonElement>) => {
        const gesture = createGesture.current
        if (!gesture || gesture.id !== p.id || gesture.kind !== kind || !e.currentTarget.hasPointerCapture(e.pointerId)) return
        if (!gesture.moved && Math.abs(e.clientY - gesture.y) < 4) return
        const rect = root.current?.getBoundingClientRect()
        if (!rect || !series) return
        const value = series.coordinateToPrice(e.clientY - rect.top - grabOffset.current)
        if (value === null || value <= 0) return
        gesture.moved = true
        const next = { id: p.id, kind, price: snap(value) }
        dragging.current = next; setDrag(next); setIsDragging(true)
      },
      onPointerUp: (e: PointerEvent<HTMLButtonElement>) => {
        const gesture = createGesture.current
        if (!gesture || gesture.id !== p.id || gesture.kind !== kind || !e.currentTarget.hasPointerCapture(e.pointerId)) return
        createGesture.current = null
        if (e.currentTarget.hasPointerCapture(e.pointerId)) e.currentTarget.releasePointerCapture(e.pointerId)
        if (gesture.moved) { setIsDragging(false); setConfirmOpen(true) }
        else add(p, kind)
      },
      onPointerCancel: discard,
      // Keyboard activation has no pointer sequence; a pointer click is handled above.
      onClick: (e: { detail: number }) => { if (ready && e.detail === 0 && !dragging.current) add(p, kind) },
    }
  }
  const tagY: Record<string, number> = {}
  let bottom = -30
  Object.entries(geometry).filter(([key, y]) => key.includes(':') && y >= 8 && y <= geometry.height - 10).sort((a, b) => a[1] - b[1]).forEach(([key, y]) => {
    tagY[key] = Math.max(y, bottom + 28); bottom = tagY[key]
  })
  const draftY = drag ? geometry[`${drag.id}:${drag.kind}`] : undefined
  return <div className="replay-position-overlay" ref={root} style={{ height: geometry.height || '100%' }}>
    {limits.map(limit => { const y = geometry[limit.key]; return y === undefined ? null : <div key={limit.key} className="replay-position-line limit" data-order-line={limit.id === -1 ? 'limitDraft' : 'limit'} data-price={limit.price} style={{ top: y }}><div className="replay-position-tag" style={{ top: (tagY[limit.key] ?? y) - y }}><span>{limit.label} · {paperNumber(limit.price)}</span>{limit.id !== -1 && <button aria-label={`撤销限价${limit.id}`} onClick={() => paper.cancel(limit.id)}>×</button>}</div><span className="replay-line-price">{paperNumber(limit.price)}</span></div> })}
    {closing && <ReplayPositionConfirm title="确认平仓" valid={ready && positions.some(p => p.id === closing.id)} onCancel={() => setClosing(null)} onConfirm={percent => { paper.close(closing, percent); setClosing(null) }} />}
    {drag && confirmOpen && <ReplayPositionConfirm title={`${positions.find(p => p.id === drag.id)?.side === 1 ? '多单' : '空单'} · ${drag.kind === 'takeProfit' ? '确认止盈' : '确认止损'}`} detail={`价格 ${paperNumber(drag.price)}`} valid={ready && positions.some(p => p.id === drag.id && (drag.kind === 'takeProfit' ? (drag.price - (quote ?? p.entry)) * p.side > 0 : (drag.price - (quote ?? p.entry)) * p.side < 0))} onCancel={discard} onConfirm={percent => { if (paper.protect(drag.id, drag.kind, drag.price, percent)) discard() }} />}
    {drag && draftY !== undefined && geometry.quote >= 0 && <div className={`replay-protection-area ${drag.kind}`} style={{ top: Math.min(draftY, geometry.quote), height: Math.abs(draftY - geometry.quote) }} />}
    {positions.flatMap(p => (['entry', 'takeProfit', 'stopLoss'] as const).map(kind => {
      const y = geometry[`${p.id}:${kind}`]
      if (y === undefined || y < 8 || y > (geometry.height ?? 0) - 10) return null
      const price = drag?.id === p.id && drag.kind === kind ? drag.price : p[kind]
      // Coordinates refresh on animation frames; a cancelled new draft may
      // still have one old coordinate, but it no longer has an order price.
      if (price === undefined) return null
      const editing = drag?.id === p.id && drag.kind === kind
      const protective = kind !== 'entry'
      const label = kind === 'entry' ? (p.side === 1 ? '多' : '空') : kind === 'takeProfit' ? '止盈' : '止损'
      const ownerLabel = `${p.side === 1 ? '多单' : '空单'} · ${label}`
      const current = quote ?? p.entry
      const portion = protective && !editing ? Math.min(1, (p[`${kind}Quantity`] ?? p.quantity) / p.quantity) : 1
      const profit = Math.max(-p.margin, pnl(p, protective ? price : current)) * portion
      const distance = (price - current) / current * 100
      const valid = !protective || (kind === 'takeProfit' ? (price - current) * p.side > 0 : (price - current) * p.side < 0)
      const blockedByDraft = !!drag && !editing
      const handlers = protective ? dragHandlers(p, kind, price, y) : {}
      return <div key={`${p.id}:${kind}`} data-position-id={p.id} data-position-side={p.side} data-order-line={kind} data-price={price} data-confirmed-price={p[kind] ?? ''} data-confirmed-quantity={kind === 'entry' ? p.quantity : p[`${kind}Quantity`] ?? ''} data-edit-state={editing ? isDragging ? 'dragging' : 'pending' : 'confirmed'}
        className={`replay-position-line ${kind} ${p.side === 1 ? 'long' : 'short'} ${editing ? 'editing' : ''}`} style={{ top: y }}>
        {protective && <button className="replay-line-grip" aria-label={`拖动${label}线${p.id}`} disabled={!ready || blockedByDraft} {...handlers} />}
        <div className="replay-position-tag" style={{ top: (tagY[`${p.id}:${kind}`] ?? y) - y }} onPointerDown={e => e.stopPropagation()}>
          <button className={protective ? 'replay-protection-drag' : ''} disabled={!ready || blockedByDraft}
            aria-label={`${label}${p.id}${protective ? '，拖动调整价格' : '持仓'}`}
            {...handlers}
            onKeyDown={e => { if (ready && !blockedByDraft && protective && ['ArrowUp', 'ArrowDown'].includes(e.key)) { e.preventDefault(); onEditStart(); const next = { id: p.id, kind, price: snap(price + (e.key === 'ArrowUp' ? tick : -tick)) }; dragging.current = next; setDrag(next); setIsDragging(false) } }}>
            <b>{protective ? ownerLabel : label}</b><span className={profit >= 0 ? 'profit' : 'loss'}>{profit >= 0 ? '+' : ''}{profit.toFixed(2)} {p.asset}</span>
            {protective ? <span>{paperNumber(price)}{editing && ` · 距现价 ${distance >= 0 ? '+' : ''}${distance.toFixed(2)}%`}</span> : <span title={`仓位价值 ${paperMoney(p.quantity * p.entry, p.asset)} ${p.asset}`}>保证金 {paperMoney(p.margin, p.asset)} {p.asset}</span>}
          </button>
          {!protective && (['takeProfit', 'stopLoss'] as const).map(k => <button key={k} className="replay-protection-create" title="点击添加，或按住直接拖动价格" disabled={!ready || (!!drag && !(createGesture.current?.id === p.id && createGesture.current.kind === k))} {...createHandlers(p, k)}>{k === 'takeProfit' ? '止盈' : '止损'}</button>)}
          {editing ? <><button onClick={discard}>放弃</button><button className="replay-protection-confirm" disabled={!ready || !valid || isDragging} onClick={() => setConfirmOpen(true)}>确认</button>{!valid && <span className="replay-protection-invalid">价格方向不符</span>}</> : <button disabled={!ready} aria-label={`${protective ? '取消' + label : '平仓'}${p.id}`} onClick={() => protective ? paper.protect(p.id, kind, undefined) : (onEditStart(), setClosing(p))}>×</button>}
        </div><span className="replay-line-price">{paperNumber(price)}</span>
      </div>
    }))}
  </div>
}
