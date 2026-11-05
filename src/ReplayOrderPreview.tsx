import { useEffect, useRef, useState, type PointerEvent } from 'react'
import type { IChartApi, ISeriesApi } from 'lightweight-charts'
import { paperMoney, paperNumber, type PaperTrading } from './usePaperTrading'

type Protection = 'takeProfit' | 'stopLoss'
const protections = ['takeProfit', 'stopLoss'] as const

/** Labels stay mounted while moving off the entry row, preserving pointer capture. */
export function ReplayOrderPreview({ chart, series, paper, symbol, tick, ready }: {
  chart: IChartApi | null; series: ISeriesApi<'Candlestick'> | null; paper: PaperTrading; symbol: string; tick: number; ready: boolean
}) {
  const draft = paper.orderPreview?.symbol === symbol ? paper.orderPreview : null
  const root = useRef<HTMLDivElement>(null)
  const current = useRef(draft); current.current = draft
  const [geometry, setGeometry] = useState({ entry: -100, takeProfit: -100, stopLoss: -100, height: 0 })
  const [dragging, setDragging] = useState(false)
  const [editing, setEditing] = useState<{ kind: Protection; original?: number } | null>(null)
  const drag = useRef<{ kind: Protection; pointer: number; start: number; offset: number; original?: number; moved: boolean } | null>(null)
  useEffect(() => {
    if (!chart || !series || !draft) return
    let frame = 0, previous = ''
    const update = () => {
      const d = current.current
      if (!d) return
      const coordinate = (price: number) => Number(series.priceToCoordinate(price) ?? -100)
      const next = { entry: coordinate(d.entry), takeProfit: coordinate(d.takeProfit ?? d.entry), stopLoss: coordinate(d.stopLoss ?? d.entry), height: chart.panes()[0]?.getHeight() ?? 0 }
      const key = JSON.stringify(next)
      if (key !== previous) { previous = key; setGeometry(next) }
      frame = requestAnimationFrame(update)
    }
    frame = requestAnimationFrame(update)
    return () => cancelAnimationFrame(frame)
  }, [chart, series, !!draft])
  useEffect(() => {
    drag.current = null; setDragging(false); setEditing(null)
  }, [!!draft, draft?.side, draft?.entry])
  useEffect(() => {
    if (!draft) return
    const escape = (e: KeyboardEvent) => { if (e.key === 'Escape') paper.cancelPreview() }
    window.addEventListener('keydown', escape)
    return () => window.removeEventListener('keydown', escape)
  }, [!!draft])
  if (!draft) return null
  const invalid = protections.find(kind => {
    const price = draft[kind]
    return price !== undefined && (!Number.isFinite(price) || price <= 0 || (price - draft.entry) * draft.side * (kind === 'takeProfit' ? 1 : -1) <= 0)
  })
  const error = invalid ? `请将${invalid === 'takeProfit' ? '止盈' : '止损'}拖到入场价${(invalid === 'takeProfit' ? draft.side : -draft.side) === 1 ? '上方' : '下方'}` : ''
  const step = Number.isFinite(tick) && tick > 0 ? tick : draft.entry * 1e-6
  const snap = (n: number) => Number((Math.round(n / step) * step).toPrecision(12))
  const discardProtection = () => { if (editing) paper.updatePreview(editing.kind, editing.original); setEditing(null) }
  function handlers(kind: Protection) {
    const finish = (e: PointerEvent<HTMLButtonElement>, cancelled: boolean) => {
      const active = drag.current
      if (!active || active.pointer !== e.pointerId || active.kind !== kind) return
      e.stopPropagation()
      if (cancelled) { paper.updatePreview(kind, active.original); if (!editing || editing.original === active.original) setEditing(null) }
      drag.current = null; setDragging(false)
      if (e.currentTarget.hasPointerCapture(e.pointerId)) e.currentTarget.releasePointerCapture(e.pointerId)
    }
    return {
      onPointerDown: (e: PointerEvent<HTMLButtonElement>) => {
        if (!ready || e.button !== 0 || drag.current || (editing && editing.kind !== kind)) return
        e.preventDefault(); e.stopPropagation(); e.currentTarget.setPointerCapture(e.pointerId)
        drag.current = { kind, pointer: e.pointerId, start: e.clientY, offset: e.clientY - (root.current?.getBoundingClientRect().top ?? 0) - geometry[kind], original: current.current?.[kind], moved: false }
        setDragging(true)
      },
      onPointerMove: (e: PointerEvent<HTMLButtonElement>) => {
        const active = drag.current
        if (!active || active.kind !== kind || active.pointer !== e.pointerId || !series) return
        e.stopPropagation()
        if (!active.moved && Math.abs(e.clientY - active.start) < 4) return
        if (!active.moved && !editing) setEditing({ kind, original: active.original })
        active.moved = true
        const y = Math.max(0, Math.min(geometry.height, e.clientY - (root.current?.getBoundingClientRect().top ?? 0) - active.offset))
        const price = series.coordinateToPrice(y)
        if (price !== null && price > 0) paper.updatePreview(kind, snap(price))
      },
      onPointerUp: (e: PointerEvent<HTMLButtonElement>) => finish(e, false),
      onPointerCancel: (e: PointerEvent<HTMLButtonElement>) => finish(e, true),
      onLostPointerCapture: (e: PointerEvent<HTMLButtonElement>) => finish(e, true),
      onClick: (e: React.MouseEvent<HTMLButtonElement>) => { e.preventDefault(); e.stopPropagation() },
      onKeyDown: (e: React.KeyboardEvent<HTMLButtonElement>) => {
        if (!ready || drag.current || !['ArrowUp', 'ArrowDown'].includes(e.key)) return
        e.preventDefault(); e.stopPropagation()
        if (!editing) setEditing({ kind, original: current.current?.[kind] })
        paper.updatePreview(kind, snap((current.current?.[kind] ?? current.current!.entry) + (e.key === 'ArrowUp' ? step : -step)))
      },
    }
  }
  return <div ref={root} className="replay-order-preview" aria-label="订单预览">
    <div className="replay-preview-lines" style={{ height: geometry.height }}>
      {editing && draft[editing.kind] !== undefined && <div className={`replay-protection-area ${editing.kind}`} style={{ top: Math.min(geometry.entry, geometry[editing.kind]), height: Math.abs(geometry.entry - geometry[editing.kind]) }} />}
      {(['entry', ...protections] as const).map(kind => draft[kind] === undefined ? null :
        <div key={kind} className={`replay-position-line ${kind} preview ${draft.side === 1 ? 'long' : 'short'} ${editing?.kind === kind ? 'editing' : ''}`} data-preview-line={kind} data-price={draft[kind]} style={{ top: geometry[kind] }}>{kind !== 'entry' && <span className="replay-line-price">{paperNumber(draft[kind]!)}</span>}</div>)}
      <div className={`replay-preview-controls ${draft.side === 1 ? 'long' : 'short'}`} style={{ top: geometry.entry }} onPointerDown={e => e.stopPropagation()} onDoubleClick={e => e.stopPropagation()}>
        <span className="replay-preview-direction">{draft.side === 1 ? '买入' : '卖出'}</span>
        {protections.map(kind => {
          const set = draft[kind] !== undefined
          const label = kind === 'takeProfit' ? '止盈' : '止损'
          const isEditing = editing?.kind === kind
          const profit = set ? Math.max(-draft.margin, (draft[kind]! - draft.entry) * draft.side * draft.margin * draft.leverage / draft.entry) : 0
          const distance = set ? (draft[kind]! - (paper.quote(symbol) ?? draft.entry)) / (paper.quote(symbol) ?? draft.entry) * 100 : 0
          // Horizontal separation keeps near-entry labels usable without moving them away from their price line.
          const nearby = Math.abs(geometry[kind] - geometry.entry) < 28 || (draft.takeProfit !== undefined && draft.stopLoss !== undefined && Math.abs(geometry.takeProfit - geometry.stopLoss) < 28)
          return <span key={kind} className={`replay-preview-protection ${kind} ${set ? 'is-set' : ''} ${isEditing ? 'editing' : ''}`} data-preview-control={kind} data-set={set} style={set ? { top: geometry[kind] - geometry.entry, right: nearby ? (kind === 'takeProfit' ? 260 : 190) : 0 } : undefined}>
            <button type="button" disabled={!ready || (!!editing && !isEditing)} aria-label={`预览${label}，拖动调整价格`} title={`拖动设置${label}，或使用上下方向键调整`} {...handlers(kind)}><b>{label}</b>{set && <><span className={profit >= 0 ? 'profit' : 'loss'} data-preview-pnl={kind}>{profit >= 0 ? '+' : ''}{paperMoney(profit, draft.asset)} {draft.asset}</span><span>{paperNumber(draft[kind]!)}{isEditing && ` · 距现价 ${distance >= 0 ? '+' : ''}${distance.toFixed(2)}%`}</span></>}</button>
            {set && (isEditing ? <><button type="button" aria-label={`放弃预览${label}调整`} disabled={dragging} onClick={discardProtection}>放弃</button><button type="button" className="replay-preview-confirm" aria-label={`确认预览${label}`} disabled={!ready || invalid === kind || dragging} onClick={() => setEditing(null)}>确认</button></> : <button type="button" className="replay-preview-remove" aria-label={`移除预览${label}`} disabled={dragging || !!editing} onClick={() => paper.updatePreview(kind, undefined)}>×</button>)}
          </span>
        })}
        <button type="button" className="replay-preview-confirm" aria-label="图表确认下单" disabled={!ready || !!invalid || dragging || !!editing} onClick={() => { if (!drag.current && !editing) paper.confirmPreview() }}>确认</button>
        <button type="button" aria-label="取消订单预览" onClick={paper.cancelPreview}>×</button>
        {error && <span className="replay-preview-error" role="alert">{error}</span>}
      </div>
    </div>
  </div>
}
