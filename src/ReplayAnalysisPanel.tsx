import { useEffect, useMemo, useRef, useState, type ReactNode } from 'react'
import type { PaperTrading } from './usePaperTrading'
import { analyzePaper, analysisCsv, analysisMetrics, tradeCsvRows, fillCsvRows, type AnalysisTrade, type PaperAnalysis } from './paperAnalytics'
import './replayAnalysis.css'

const fmt = (n: number | null, digits = 2) => n === null || !Number.isFinite(n) ? '—' : n.toLocaleString('en-US', { minimumFractionDigits: digits, maximumFractionDigits: digits })
const qty = (n: number) => n.toLocaleString('en-US', { maximumSignificantDigits: 8 })
const date = (n: number, short = false) => new Date(n).toLocaleString('zh-CN', { timeZone: 'Asia/Shanghai', ...(short ? { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit' } : {}), hour12: false })
const tone = (n: number | null) => n === null || Math.abs(n) < 1e-8 ? '' : n > 0 ? 'positive' : 'negative'
function Value({ value, suffix = '', digits = 2 }: { value: number | null; suffix?: string; digits?: number }) { return <span className={tone(value)}>{fmt(value, digits)}{value !== null && suffix && <small> {suffix}</small>}</span> }
function Icon({ name }: { name: 'export' | 'expand' | 'restore' | 'close' | 'minus' | 'chart' | 'list' }) {
  const paths = { export: 'M8 2v8m-3-3 3 3 3-3M3 10v4h10v-4', expand: 'M2 6V2h4m4 0h4v4M2 10v4h4m4 0h4v-4', restore: 'M6 2v4H2m8-4v4h4M6 14v-4H2m8 4v-4h4', close: 'm4 4 8 8M12 4l-8 8', minus: 'M3 8h10', chart: 'M2 2v12h12M4 10l3-4 3 2 4-5', list: 'M5 4h9M5 8h9M5 12h9M2 4h.1M2 8h.1M2 12h.1' }
  return <svg width="16" height="16" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.4" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true"><path d={paths[name]} /></svg>
}
type PlotRow = { label: string; value: number; secondary?: number | null }
/** Bounded SVG geometry; extrema survive compression. Hover and keyboard inspect real points. */
function Plot({ rows, label, secondaryLabel, bars = false, negative = false, percent = false }: { rows: PlotRow[]; label: string; secondaryLabel?: string; bars?: boolean; negative?: boolean; percent?: boolean }) {
  const [hover, setHover] = useState<number | null>(null)
  const plotRoot = useRef<HTMLDivElement>(null), [width, setWidth] = useState(960)
  useEffect(() => { const el = plotRoot.current; if (!el) return; const ro = new ResizeObserver(() => setWidth(Math.max(300, el.clientWidth))); ro.observe(el); setWidth(Math.max(300, el.clientWidth)); return () => ro.disconnect() }, [rows.length === 0])
  const rendered = useMemo(() => {
    if (rows.length <= 600) return rows
    const result = [rows[0]], bucket = Math.ceil(rows.length / 250)
    for (let i = 1; i < rows.length - 1; i += bucket) {
      const section = rows.slice(i, i + bucket)
      let min = 0, max = 0
      section.forEach((p, j) => { if (p.value < section[min].value) min = j; if (p.value > section[max].value) max = j })
      for (const j of [...new Set([min, max])].sort((a, b) => a - b)) result.push(section[j])
    }
    result.push(rows[rows.length - 1]); return result
  }, [rows])
  if (!rendered.length) return <div className="analysis-plot-empty">成交后显示{label}</div>
  const values = rendered.flatMap(r => r.secondary === null || r.secondary === undefined ? [r.value] : [r.value, r.secondary])
  const min = Math.min(0, ...values), max = Math.max(0, ...values), spread = max - min || 1
  const low = min - spread * .08, high = max + spread * .1
  const x = (i: number) => 62 + i / Math.max(1, rendered.length - 1) * (width - 84)
  const y = (n: number) => 186 - (n - low) / (high - low) * 162
  const line = rendered.map((r, i) => `${i ? 'L' : 'M'}${x(i)},${y(r.value)}`).join(' ')
  const secondary = rendered.map((r, i) => r.secondary === null || r.secondary === undefined ? '' : `${i === 0 || rendered[i - 1].secondary == null ? 'M' : 'L'}${x(i)},${y(r.secondary)}`).join(' ')
  const selected = hover === null ? null : Math.min(hover, rendered.length - 1)
  return <div ref={plotRoot} className="analysis-plot" tabIndex={0} role="group" aria-label={`${label}，左右方向键查看数据`} onKeyDown={e => { if (e.key === 'ArrowLeft' || e.key === 'ArrowRight') { e.preventDefault(); setHover(i => Math.max(0, Math.min(rendered.length - 1, (i ?? 0) + (e.key === 'ArrowRight' ? 1 : -1)))) } }} onMouseLeave={() => setHover(null)}>
    <svg viewBox={`0 0 ${width} 220`} preserveAspectRatio="none" aria-hidden="true" onMouseMove={e => { const b = e.currentTarget.getBoundingClientRect(); setHover(Math.max(0, Math.min(rendered.length - 1, Math.round(((e.clientX - b.left) / b.width * width - 62) / (width - 84) * (rendered.length - 1))))) }}>
      {[0, 1, 2, 3].map(i => { const v = low + (high - low) * i / 3; return <g key={i}><line x1="62" x2={width - 22} y1={y(v)} y2={y(v)} className="analysis-grid" /><text x="52" y={y(v) + 4} textAnchor="end">{Math.abs(v) >= 10000 ? `${fmt(v / 1000, 1)}k` : fmt(v, 1)}{percent ? '%' : ''}</text></g> })}
      <line x1="62" x2={width - 22} y1={y(0)} y2={y(0)} className="analysis-zero" />
      {bars ? rendered.map((r, i) => <rect key={i} x={x(i) - Math.min(12, 650 / rendered.length) / 2} width={Math.min(12, 650 / rendered.length)} y={Math.min(y(0), y(r.value))} height={Math.max(1, Math.abs(y(r.value) - y(0)))} rx="1.5" className={r.value < 0 ? 'analysis-loss-fill' : 'analysis-win-fill'} />) : <>
        <path d={`${line} L${x(rendered.length - 1)},${y(0)} L${x(0)},${y(0)} Z`} className={negative ? 'analysis-loss-area' : 'analysis-area'} />
        <path d={line} className={negative ? 'analysis-loss-line' : 'analysis-line'} />
      </>}
      {secondary && <path d={secondary} className="analysis-benchmark-line" />}
      <text x="62" y="212">{rendered[0].label}</text><text x={width - 22} y="212" textAnchor="end">{rendered[rendered.length - 1].label}</text>
      {selected !== null && <g><line x1={x(selected)} x2={x(selected)} y1="18" y2="190" className="analysis-hover-line" /><circle cx={x(selected)} cy={y(rendered[selected].value)} r="3.5" className="analysis-dot" /></g>}
    </svg>
    {selected !== null && <div className="analysis-tooltip" role="status"><strong>{rendered[selected].label}</strong><span>{label} <b>{fmt(rendered[selected].value)} {percent ? '%' : 'USDT'}</b></span>{secondaryLabel && rendered[selected].secondary != null && <span>{secondaryLabel} <b>{fmt(rendered[selected].secondary!)}</b></span>}</div>}
  </div>
}
function MetricsTable({ a }: { a: PaperAnalysis }) { return <table className="analysis-table analysis-metrics-table"><thead><tr><th>指标</th><th>当前筛选</th><th>单位</th></tr></thead><tbody>{analysisMetrics(a).map(([name, value, unit]) => <tr key={name}><th>{name}</th><td>{fmt(value, unit === '笔' ? 0 : 2)}</td><td>{unit}</td></tr>)}</tbody></table> }
function Bars({ rows }: { rows: { name: string; value: number; count: number }[] }) {
  const max = Math.max(1, ...rows.map(r => Math.abs(r.value)))
  return <div className="analysis-horizontal-bars">{rows.map(r => <div key={r.name}><span>{r.name}<small>{r.count} 笔</small></span><div className="analysis-bar-track"><i className={r.value < 0 ? 'analysis-loss-fill' : 'analysis-win-fill'} style={{ width: `${Math.abs(r.value) / max * 100}%` }} /></div><Value value={r.value} /></div>)}</div>
}
function grouped(trades: AnalysisTrade[], key: (t: AnalysisTrade) => string) {
  const result = new Map<string, { name: string; value: number; count: number }>()
  trades.forEach(t => { const name = key(t), old = result.get(name) ?? { name, value: 0, count: 0 }; result.set(name, { name, value: old.value + t.pnl, count: old.count + 1 }) })
  return [...result.values()]
}
function OutcomeDistribution({ a }: { a: PaperAnalysis }) {
  const count = a.completed.length, wins = count ? a.winners.length / count * 100 : 0, losses = count ? a.losers.length / count * 100 : 0
  return <div className="analysis-outcomes"><div className="analysis-donut" style={{ background: count ? `conic-gradient(var(--analysis-positive) 0% ${wins}%, var(--analysis-negative) ${wins}% ${wins + losses}%, var(--replay-muted) ${wins + losses}% 100%)` : 'var(--replay-field)' }}><div><strong>{count}</strong><small>完整交易</small></div></div><div className="analysis-outcome-legend">{[['盈利', a.winners.length, 'positive'], ['亏损', a.losers.length, 'negative'], ['保本', count - a.winners.length - a.losers.length, 'neutral']].map(([label, n, color]) => <div key={label}><span><i className={String(color)} />{label}</span><b>{n} 笔</b><span>{count ? fmt(Number(n) / count * 100) : '—'}{count ? '%' : ''}</span></div>)}</div></div>
}
function Segments({ values, selected, onSelect }: { values: string[]; selected: string; onSelect: (v: string) => void }) { return <div className="analysis-segments" role="tablist">{values.map(v => <button key={v} role="tab" aria-selected={v === selected} className={v === selected ? 'active' : ''} onClick={() => onSelect(v)}>{v}</button>)}</div> }

export function ReplayAnalysisPanel({ paper, cutoff, activeSymbol, onReview, replayControls }: { paper: PaperTrading; cutoff: number; activeSymbol: string; onReview?: (trade: AnalysisTrade) => void; replayControls?: ReactNode }) {
  const [opened, setOpened] = useState(false), [maximized, setMaximized] = useState(false), [height, setHeight] = useState(380), [parentHeight, setParentHeight] = useState(800)
  const [tab, setTab] = useState('交易分析'), [section, setSection] = useState('概览'), [performance, setPerformance] = useState('明细'), [tradeView, setTradeView] = useState('分布'), [curve, setCurve] = useState('权益'), [symbol, setSymbol] = useState(''), [side, setSide] = useState<'all' | 'long' | 'short'>('all')
  const [benchmark, setBenchmark] = useState(true), [percent, setPercent] = useState(false), [expanded, setExpanded] = useState<number | null>(null), [descending, setDescending] = useState(true), [page, setPage] = useState(0), [notice, setNotice] = useState('')
  const root = useRef<HTMLElement>(null), drag = useRef<{ y: number; height: number } | null>(null)
  const symbols = [...new Set(paper.account.fills.map(f => f.symbol))].sort()
  const filter = { symbol, side }, benchmarkSymbol = symbol || activeSymbol
  const quoteVersion = symbols.map(s => `${s}:${paper.quote(s)}`).join('|')
  const a = useMemo(() => analyzePaper(paper.account, paper.quote, cutoff, filter, benchmarkSymbol), [paper.account, cutoff, symbol, side, benchmarkSymbol, quoteVersion])
  const maxHeight = Math.max(160, parentHeight - 160)
  useEffect(() => { const parent = root.current?.parentElement; if (!parent) return; const ro = new ResizeObserver(() => setParentHeight(parent.clientHeight)); ro.observe(parent); setParentHeight(parent.clientHeight); return () => ro.disconnect() }, [])
  useEffect(() => { setPage(0); setExpanded(null) }, [symbol, side, descending])
  useEffect(() => { if (symbol && !symbols.includes(symbol)) setSymbol('') }, [symbol, symbols.join('|')])
  const collapse = () => { setOpened(false); setMaximized(false) }
  function download(kind: 'analysis' | 'trades' | 'fills' | 'curve') {
    let rows: (string | number | null)[][]
    if (kind === 'trades') rows = tradeCsvRows(a)
    else if (kind === 'fills') rows = fillCsvRows(a)
    else if (kind === 'curve') rows = [['time', 'realized_pnl', 'equity', 'drawdown', 'drawdown_percent', 'position_margin', 'benchmark_equity', 'benchmark_symbol'], ...a.points.map(p => [new Date(p.time).toISOString(), p.realized, p.equity, p.drawdown, p.drawdownPercent, p.margin, p.benchmark, benchmarkSymbol])]
    else rows = [['metric', 'value', 'unit', 'symbol_filter', 'direction_filter', 'replay_time', 'basis'], ...analysisMetrics(a).map(([name, value, unit]) => [name, value, unit, symbol || 'all', side, new Date(cutoff * 1000).toISOString(), 'fees_not_simulated; drawdown=sampled_equity; wins=completed_roundtrips'])]
    const url = URL.createObjectURL(new Blob([analysisCsv(rows)], { type: 'text/csv;charset=utf-8;' })), link = document.createElement('a')
    link.href = url; link.download = `replay-${kind}-${symbol || 'all'}-${side}-${new Date(cutoff * 1000).toISOString().replace(/[:.]/g, '-')}.csv`; document.body.append(link); link.click(); link.remove(); setTimeout(() => URL.revokeObjectURL(url), 10000)
    setNotice(`已导出${rows.length - 1}行 · ${kind === 'analysis' ? '统计' : kind === 'curve' ? '曲线' : kind === 'fills' ? '成交明细' : '交易清单'} CSV`)
  }
  const plotRows = (key: 'equity' | 'realized' | 'drawdown' | 'margin', withBenchmark = false): PlotRow[] => a.points.map(p => ({ label: date(p.time, true), value: (key === 'drawdown' ? -p.drawdown : key === 'equity' ? p.equity - a.initial : p[key]) / (percent ? a.initial / 100 : 1), secondary: withBenchmark && p.benchmark !== null ? (p.benchmark - a.initial) / (percent ? a.initial / 100 : 1) : null }))
  const ordered = [...a.trades].sort((x, y) => descending ? y.entryTime - x.entryTime || y.id - x.id : x.entryTime - y.entryTime || x.id - y.id)
  const pageCount = Math.max(1, Math.ceil(ordered.length / 40)), currentPage = Math.min(page, pageCount - 1)
  return <section ref={root} className={`replay-analysis ${opened ? 'is-open' : ''} ${maximized ? 'is-maximized' : ''}`} aria-label="回放交易分析" style={{ height: opened ? Math.min(maximized ? maxHeight : height, maxHeight) : replayControls ? 36 : 30 }} data-realized-pnl={a.realized} data-completed-trades={a.completed.length} data-trade-count={a.trades.length}>
    {opened && <div className="analysis-resizer" role="separator" aria-label="调整交易分析高度" aria-orientation="horizontal" aria-valuenow={Math.round(Math.min(maximized ? maxHeight : height, maxHeight))} aria-valuemin={160} aria-valuemax={maxHeight} tabIndex={0}
      onKeyDown={e => { if (e.key === 'ArrowUp' || e.key === 'ArrowDown') { e.preventDefault(); setMaximized(false); setHeight(h => Math.max(160, Math.min(maxHeight, h + (e.key === 'ArrowUp' ? 30 : -30)))) } }}
      onPointerDown={e => { drag.current = { y: e.clientY, height: root.current!.clientHeight }; e.currentTarget.setPointerCapture(e.pointerId); setMaximized(false) }} onPointerMove={e => { if (drag.current) setHeight(Math.max(160, Math.min(maxHeight, drag.current.height + drag.current.y - e.clientY))) }} onPointerUp={() => { drag.current = null }} onPointerCancel={() => { drag.current = null }} />}
    <header className={`analysis-dock ${replayControls ? 'has-replay-controls' : ''}`}>
      <div className="analysis-entry-group">
      <div className="analysis-main-tabs" role="tablist" aria-label="底部功能栏">{['交易分析', '交易清单'].map(v => <button key={v} role="tab" aria-label={v} aria-selected={opened && tab === v} aria-expanded={opened && tab === v} onClick={() => { if (opened && tab === v) collapse(); else { setTab(v); setOpened(true) } }}><Icon name={v === '交易分析' ? 'chart' : 'list'} />{v}{v === '交易清单' && a.trades.length > 0 && <em>{a.trades.length}</em>}</button>)}</div>
      <span className="analysis-session"><i />本次回放{!opened && a.fills.length > 0 && <Value value={a.total} suffix="USDT" />}</span>
      </div>
      {replayControls}
      <div className="analysis-window-controls"><button aria-label={opened ? '最小化交易分析' : '展开交易分析'} title={opened ? '最小化' : '展开'} onClick={() => opened ? collapse() : setOpened(true)}><Icon name="minus" /></button>{opened && <><button aria-label={maximized ? '还原交易分析高度' : '最大化交易分析'} title={maximized ? '还原' : '最大化'} onClick={() => setMaximized(v => !v)}><Icon name={maximized ? 'restore' : 'expand'} /></button><button aria-label="关闭交易分析" title="关闭面板" onClick={collapse}><Icon name="close" /></button></>}</div>
    </header>
    {opened && <div className="analysis-content" role="tabpanel" aria-label={tab}>
      <div className="analysis-toolbar"><div className="analysis-title"><strong>{tab === '交易清单' ? '交易清单' : '回放表现'}</strong><span>{a.completed.length} 笔完成 · {a.trades.length - a.completed.length} 笔持仓</span></div>
        <div className="analysis-filters"><select aria-label="分析交易品种" value={symbol} onChange={e => setSymbol(e.target.value)}><option value="">全部品种</option>{symbols.map(s => <option key={s}>{s}</option>)}</select><select aria-label="分析交易方向" value={side} onChange={e => setSide(e.target.value as typeof side)}><option value="all">全部方向</option><option value="long">做多</option><option value="short">做空</option></select><button className="analysis-export" onClick={() => download(tab === '交易清单' ? 'trades' : 'analysis')}><Icon name="export" />导出 CSV</button>{tab === '交易清单' && <button title="逐笔入场、加仓和出场记录" onClick={() => download('fills')}>成交明细 CSV</button>}</div>
      </div>
      {tab === '交易分析' ? <>
        <Segments values={['概览', '表现', '交易统计']} selected={section} onSelect={setSection} />
        {!a.fills.length ? <div className="analysis-empty"><Icon name="chart" /><h3>从第一笔交易开始</h3><p>在左侧模拟交易面板开仓，交易表现会在这里实时更新。</p><small>当前筛选暂无成交 · 限价委托成交后计入</small></div> : <>
          {section === '概览' && <>
            <div className="analysis-kpis">
              <div><span>总损益 <small>含浮盈亏</small></span><strong><Value value={a.total} /></strong><small>USDT · 未计费</small></div>
              <div><span>已实现损益</span><strong><Value value={a.realized} /></strong><small>USDT · 含部分平仓</small></div>
              <div><span>最大权益回撤</span><strong>{fmt(a.maxDrawdown)}<small> USDT</small></strong><small>{fmt(a.maxDrawdownPercent)}% · 采样</small></div>
              <div><span>胜率</span><strong>{fmt(a.winRate)}<small>{a.winRate === null ? '' : '%'}</small></strong><small>{a.winners.length} 盈利 / {a.completed.length} 完整交易</small></div>
              <div><span>盈利因子</span><strong>{fmt(a.profitFactor)}</strong><small>毛利润 ÷ 毛亏损绝对值</small></div>
              <div><span>每笔预期收益</span><strong><Value value={a.expectancy} /></strong><small>USDT · 完整交易均值</small></div>
            </div>
            <div className="analysis-chart-card"><div className="analysis-chart-head"><Segments values={['权益', '累计损益', '每笔盈亏', '回撤']} selected={curve} onSelect={setCurve} /><div><label><input type="checkbox" checked={percent} onChange={e => setPercent(e.target.checked)} />百分比</label>{curve === '权益' && <label><input type="checkbox" checked={benchmark} onChange={e => setBenchmark(e.target.checked)} />买入并持有</label>}<button title="导出完整采样数据" onClick={() => download('curve')} aria-label="导出曲线 CSV"><Icon name="export" /></button></div></div>
              <div className="analysis-legend"><span><i />{curve === '权益' ? '权益变动（含浮盈亏）' : curve}</span>{curve === '权益' && benchmark && <span><i className="benchmark" />{benchmarkSymbol} · 无杠杆基准</span>}<span>{percent ? '初始资金的百分比' : 'USDT'}</span></div>
              <Plot label={curve} percent={percent} negative={curve === '回撤'} bars={curve === '每笔盈亏'} secondaryLabel={curve === '权益' && benchmark ? '买入并持有' : undefined} rows={curve === '每笔盈亏' ? a.completed.map(t => ({ label: `#${t.id} · ${date(t.exitTime!, true)}`, value: t.pnl / (percent ? a.initial / 100 : 1) })) : plotRows(curve === '权益' ? 'equity' : curve === '累计损益' ? 'realized' : 'drawdown', curve === '权益' && benchmark)} />
            </div>
            <div className="analysis-distribution"><div className="analysis-chart-card"><h3>利润和亏损 <small>平仓成交 · 含部分平仓</small></h3><Bars rows={[{ name: '毛利润', value: a.grossProfit, count: a.fills.filter(f => (f.realizedPnl ?? 0) > 0).length }, { name: '毛亏损', value: -a.grossLoss, count: a.fills.filter(f => (f.realizedPnl ?? 0) < 0).length }]} /><div className="analysis-mini-stats"><span>平均盈利 <Value value={a.averageWin} /></span><span>平均亏损 <Value value={a.averageLoss} /></span><span>手续费 <small>未模拟</small></span></div></div><div className="analysis-chart-card"><h3>交易分布</h3><OutcomeDistribution a={a} /></div></div>
          </>}
          {section === '表现' && <><Segments values={['明细', '期刊', '基准', '保证金使用', '增长与衰退', '成交信号']} selected={performance} onSelect={setPerformance} />
            {performance === '明细' && <MetricsTable a={a} />}
            {performance === '期刊' && <div className="analysis-chart-card"><h3>每日已实现损益 <small>北京时间 · 按出场日归属</small></h3><Bars rows={Object.entries(a.fills.filter(f => f.kind === 'exit').reduce<Record<string, { value: number; count: number }>>((r, f) => { const k = date(f.time).split(' ')[0]; r[k] ??= { value: 0, count: 0 }; r[k].value += f.realizedPnl ?? 0; r[k].count++; return r }, {})).map(([name, r]) => ({ name, ...r }))} /></div>}
            {performance === '基准' && <div className="analysis-chart-card"><h3>策略与买入并持有 <small>{benchmarkSymbol} · 相同初始资金 {fmt(a.initial)} USDT</small></h3><Plot rows={plotRows('equity', true)} label="权益变动" secondaryLabel="买入并持有" percent={percent} /><p className="analysis-note">基准从该品种在当前筛选内的首次入场开始，使用真实成交价及已记录行情，按无杠杆持有计算。未交易该品种时不显示基准。切换品种筛选可比较对应策略。</p></div>}
            {performance === '保证金使用' && <div className="analysis-chart-card"><div className="analysis-mini-stats"><span>持仓占用 <b>{fmt(a.margin)} USDT</b></span><span>委托冻结 <b>{fmt(a.orderMargin)} USDT</b></span><span>占初始资金 <b>{fmt((a.margin + a.orderMargin) / a.initial * 100)}%</b></span></div><Plot label="持仓保证金" rows={plotRows('margin')} percent={percent} /><p className="analysis-note">曲线为采样时持仓保证金；委托冻结显示当前值。调整杠杆会改变保证金占用。</p></div>}
            {performance === '增长与衰退' && <div className="analysis-chart-card"><h3>逐笔增长与衰退 <small>完整交易 · 初始资金回报率</small></h3><Plot label="每笔收益" bars percent rows={a.completed.map(t => ({ label: `#${t.id}`, value: t.pnl / a.initial * 100 }))} /><div className="analysis-mini-stats"><span>最好交易 <Value value={a.maxWin} suffix="USDT" /></span><span>最差交易 <Value value={a.maxLoss} suffix="USDT" /></span><span>平均持有 <b>{a.averageDuration === null ? '—' : fmt(a.averageDuration / 60000, 1) + ' 分钟'}</b></span></div></div>}
            {performance === '成交信号' && <div className="analysis-chart-card"><h3>出场原因表现 <small>按平仓成交统计，包含部分平仓</small></h3><Bars rows={Object.entries(a.fills.filter(f => f.kind === 'exit').reduce<Record<string, { value: number; count: number }>>((r, f) => { r[f.reason] ??= { value: 0, count: 0 }; r[f.reason].value += f.realizedPnl ?? 0; r[f.reason].count++; return r }, {})).map(([name, r]) => ({ name, ...r }))} /></div>}
          </>}
          {section === '交易统计' && <><Segments values={['分布', '连续盈亏', '时间形态', '多空方向']} selected={tradeView} onSelect={setTradeView} />
            {tradeView === '分布' && <div className="analysis-distribution"><div className="analysis-chart-card"><h3>盈亏交易分布 <small>{a.completed.length} 笔完整交易</small></h3><div className="analysis-ratio">{a.completed.length ? <><i style={{ flex: a.winners.length }} /><i style={{ flex: a.losers.length }} /><i style={{ flex: a.completed.length - a.winners.length - a.losers.length }} /></> : null}</div><div className="analysis-mini-stats"><span>盈利 <b className="positive">{a.winners.length} 笔</b></span><span>亏损 <b className="negative">{a.losers.length} 笔</b></span><span>保本 <b>{a.completed.length - a.winners.length - a.losers.length} 笔</b></span></div><div className="analysis-mini-stats"><span>平均盈利 <Value value={a.averageWin} /></span><span>平均亏损 <Value value={a.averageLoss} /></span><span>平均盈亏比 <b>{fmt(a.payoff)}</b></span></div></div><div className="analysis-chart-card"><h3>回报率分布 <small>按已平仓保证金计算</small></h3><div className="analysis-bins">{[['< −10%', -Infinity, -10], ['−10% ≤ R < 0%', -10, 0], ['0% ≤ R < 10%', 0, 10], ['≥ 10%', 10, Infinity]].map(([name, from, to]) => { const n = a.completed.filter(t => t.roi !== null && t.roi >= Number(from) && t.roi < Number(to)).length; return <div key={name}><b>{n}</b><i style={{ height: `${Math.max(2, n / Math.max(1, a.completed.length) * 100)}px` }} /><span>{name}</span></div> })}</div></div></div>}
            {tradeView === '连续盈亏' && <div className="analysis-chart-card"><div className="analysis-mini-stats"><span>最长连胜 <b className="positive">{a.maxWinStreak} 笔</b></span><span>最长连亏 <b className="negative">{a.maxLossStreak} 笔</b></span><span>保本交易 <small>中断连续序列</small></span></div><div className="analysis-streaks">{a.completed.map(t => <span className={tone(t.pnl)} title={`#${t.id} · ${fmt(t.pnl)} USDT · ${date(t.exitTime!)}`} key={t.id}>#{t.id}<b>{t.pnl > 1e-8 ? '赢' : t.pnl < -1e-8 ? '亏' : '平'}</b></span>)}</div></div>}
            {tradeView === '时间形态' && <div className="analysis-distribution"><div className="analysis-chart-card"><h3>入场时段 <small>北京时间 · 完整交易损益</small></h3><Bars rows={grouped(a.completed, t => { const hour = (new Date(t.entryTime).getUTCHours() + 8) % 24; return `${Math.floor(hour / 6) * 6}:00–${Math.floor(hour / 6) * 6 + 6}:00` }).sort((x, y) => parseInt(x.name) - parseInt(y.name))} /></div><div className="analysis-chart-card"><h3>入场星期 <small>北京时间</small></h3><Bars rows={grouped(a.completed, t => ['周日', '周一', '周二', '周三', '周四', '周五', '周六'][new Date(t.entryTime + 8 * 3600000).getUTCDay()])} /></div></div>}
            {tradeView === '多空方向' && <div className="analysis-chart-card"><h3>多空方向对比 <small>完整交易</small></h3><Bars rows={grouped(a.completed, t => t.side === 1 ? '做多' : '做空')} /><table className="analysis-table"><thead><tr><th>方向</th><th>交易数</th><th>胜率</th><th>平均损益</th></tr></thead><tbody>{[1, -1].map(s => { const rows = a.completed.filter(t => t.side === s); return <tr key={s}><th>{s === 1 ? '做多' : '做空'}</th><td>{rows.length}</td><td>{fmt(rows.length ? rows.filter(t => t.pnl > 1e-8).length / rows.length * 100 : null)}%</td><td><Value value={rows.length ? rows.reduce((n, t) => n + t.pnl, 0) / rows.length : null} /></td></tr> })}</tbody></table></div>}
          </>}
        </>}
      </> : <>
        <div className="analysis-list-summary"><span>每笔交易可展开查看入场、加仓及分批出场</span><span>已实现 <Value value={a.realized} suffix="USDT" /> · 未计费</span></div>
        <div className="analysis-table-scroll"><table className="analysis-table analysis-trades"><thead><tr><th>交易编号</th><th>品种 / 方向</th><th>类型</th><th><button onClick={() => setDescending(v => !v)} aria-label="切换交易时间排序">日期和时间 {descending ? '↓' : '↑'}</button></th><th title="多次成交时按成交量加权">价格 / 均价</th><th>大小</th><th>已实现损益</th><th>回报率</th><th>手续费</th></tr></thead><tbody>
          {ordered.slice(currentPage * 40, currentPage * 40 + 40).map(t => <TradeRows key={t.id} trade={t} expanded={expanded === t.id} onToggle={() => { setExpanded(expanded === t.id ? null : t.id); onReview?.(t) }} />)}
          {!ordered.length && <tr><td colSpan={9} className="analysis-empty-cell">暂无成交。开仓后，这里会自动记录同一交易的所有入场与出场。</td></tr>}
        </tbody></table></div>
        <div className="analysis-pagination"><span>共 {ordered.length} 笔交易 · 北京时间 UTC+8 · 价格与损益 USDT</span><div><button disabled={currentPage === 0} onClick={() => setPage(currentPage - 1)}>上一页</button><span>{currentPage + 1} / {pageCount}</span><button disabled={currentPage + 1 >= pageCount} onClick={() => setPage(currentPage + 1)}>下一页</button></div></div>
      </>}
      <footer className="analysis-footnote"><span>仅本次回放 · 重置或刷新会清空 · 手续费、资金费未模拟 · 胜率按完整交易统计 · 回报率＝已实现损益 ÷ 已平仓保证金</span><details><summary>统计口径</summary><p>总损益含当前浮动盈亏，已实现损益含部分平仓。盈利因子与毛利润/毛亏损按每次平仓成交计算；胜率、平均盈亏、连续盈亏按完整交易计算。加仓和分批出场共用交易编号。</p><p>权益及回撤使用回放采样值：常规推进为分钟收盘；跨日快速跳转中，无触发日使用日线收盘。多品种采用各自最近记录价格，因此不是逐笔价格或盘中极值。收益曲线以等距采样点排列。筛选后仍以账户初始资金作为比较基数。</p><p>手续费和资金费尚未模拟，全部损益均未扣这些费用，CSV 对应字段留空。未完成交易只展示已平部分的回报率；入场/出场均价按各次成交量加权，累计入场数量可大于峰值持仓。</p></details><span role="status">{notice}</span></footer>
    </div>}
  </section>
}
function TradeRows({ trade: t, expanded, onToggle }: { trade: AnalysisTrade; expanded: boolean; onToggle: () => void }) {
  const lastExit = t.fills.filter(f => f.kind === 'exit').slice(-1)[0]
  const notional = t.fills.filter(f => f.kind === 'entry').reduce((n, f) => n + f.price * f.quantity, 0)
  return <><tr className={`analysis-trade-pair ${expanded ? 'is-selected' : ''}`} data-trade-id={t.id}>
    <td rowSpan={2}><button className="analysis-trade-toggle" onClick={onToggle} aria-expanded={expanded} aria-label={`展开交易 #${t.id}`}><span>{expanded ? '⌄' : '›'}</span> #{t.id}</button><small><span className={`analysis-status ${t.remaining ? 'open' : ''}`}>{t.status}</span></small></td>
    <td rowSpan={2}><b>{t.symbol}</b><small className={t.side === 1 ? 'positive' : 'negative'}>{t.side === 1 ? '做多' : '做空'}</small></td>
    <td>{lastExit ? t.remaining ? '部分出场' : '出场' : '未出场'}</td><td>{lastExit ? date(lastExit.time) : '—'}</td><td>{t.exitPrice === null ? '—' : qty(t.exitPrice)}</td>
    <td rowSpan={2}>{fmt(notional)} USDT<small>已平 {fmt(t.fills.filter(f => f.kind === 'exit').reduce((n, f) => n + f.price * f.quantity, 0))} USDT</small></td>
    <td rowSpan={2}><Value value={t.pnl} suffix="USDT" /><small>{t.remaining ? `浮动 ${fmt(t.unrealized)}` : '已结算'}</small></td><td rowSpan={2}><Value value={t.roi} suffix="%" /></td><td rowSpan={2} title="尚未模拟手续费">—</td>
  </tr><tr className={`analysis-trade-entry ${expanded ? 'is-selected' : ''}`}><td>入场</td><td>{date(t.entryTime)}</td><td>{qty(t.entryPrice)}</td></tr>
    {expanded && <tr className="analysis-executions"><td colSpan={9}><div><strong>交易 #{t.id} · {t.fills.length} 次成交</strong><table className="analysis-table"><thead><tr><th>类型</th><th>时间（UTC+8）</th><th>成交价</th><th>金额（USDT）</th><th>保证金</th><th>已实现损益</th><th>原因</th></tr></thead><tbody>{t.fills.map((f, i) => <tr key={`${f.kind}-${f.id}-${i}`}><td>{f.kind === 'exit' ? '出场' : i ? '加仓' : '入场'}</td><td>{date(f.time)}</td><td>{qty(f.price)}</td><td>{fmt(f.price * f.quantity)}</td><td>{fmt(f.margin)}</td><td><Value value={f.realizedPnl ?? null} /></td><td>{f.reason}</td></tr>)}</tbody></table></div></td></tr>}
  </>
}
