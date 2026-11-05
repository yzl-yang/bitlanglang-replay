import { useEffect, useState } from 'react'
import type { IChartApi, MouseEventParams } from 'lightweight-charts'
import type { Candle } from './types'

/** A visual layer on the existing chart; the chart's existing click handler commits the start. */
export function ReplayStartSelector({ chart, candles, onCancel }: { chart: IChartApi | null; candles: Candle[]; onCancel: () => void }) {
  const [point, setPoint] = useState<{ x: number; y: number; time: number } | null>(null)
  useEffect(() => {
    if (!chart) return
    const move = (event: MouseEventParams) => {
      if (!event.point || !candles.length) return
      const logical = chart.timeScale().coordinateToLogical(event.point.x)
      if (logical === null) return
      const candle = candles[Math.max(0, Math.min(candles.length - 1, Math.round(logical)))]
      const x = chart.timeScale().timeToCoordinate(candle.time as never)
      if (x !== null) setPoint({ x, y: event.point.y, time: candle.time })
    }
    const key = (e: KeyboardEvent) => { if (e.key === 'Escape') { e.preventDefault(); onCancel() } }
    chart.subscribeCrosshairMove(move); window.addEventListener('keydown', key)
    return () => { chart.unsubscribeCrosshairMove(move); window.removeEventListener('keydown', key) }
  }, [chart, candles, onCancel])
  return <div className="replay-start-selector" data-selection-time={point?.time ?? ''} aria-label="选择回放起点">
    {point ? <>
      <div className="replay-selection-future" style={{ left: point.x }} />
      <div className="replay-selection-boundary" style={{ left: point.x }}><span className="replay-selection-scissors" style={{ top: point.y }}>✂</span></div>
      <span className="replay-selection-time" style={{ left: `clamp(110px, ${point.x}px, calc(100% - 110px))` }}>回放：{new Date(point.time * 1000).toLocaleString('zh-CN', { timeZone: 'Asia/Shanghai', hour12: false })}</span>
    </> : <span className="replay-selection-instruction">移动鼠标选择起点 · Esc 取消</span>}
  </div>
}
