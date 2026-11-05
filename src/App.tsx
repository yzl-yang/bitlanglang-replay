import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState, type CSSProperties, type FormEvent, type PointerEvent as ReactPointerEvent } from 'react'
import { ReplayOrderPreview } from './ReplayOrderPreview'
import { ReplayPositionOverlay } from './ReplayPositionOverlay'
import { preparePaperReplay } from './paperReplayPreparation'
import langlangWave from './assets/langlang-wave.png'
import { replayTimeAtLogical, replayLogicalAtTime } from './replayViewport'
import { ReplayStartSelector } from './ReplayStartSelector'
import { paperTradeAdapter, type TradeRowData } from './paperTradeAdapter'
import type { PaperTrading } from './usePaperTrading'
import { createBinanceHistoryIndex, isBinanceHistoryChunk, loadBinanceHistoryChunk, projectReplayHistory, REPLAY_TIMEFRAMES, REPLAY_FRAME_MINUTES } from './binanceHistorySource'
import { resolveReplayContract } from './replaySymbolCatalog'
import { loadSymbols, loadMinutes, loadReplayBounds, prefetchReplayMinutes, type FuturesSymbol } from './binanceReplay'
import { requireCoverage, STEPS } from './replayEngine'
import { useBarReplay } from './useBarReplay'
import { usePaperTrading } from './usePaperTrading'
import { ReplayAnalysisPanel } from './ReplayAnalysisPanel'
import { BarReplayControls } from './BarReplayControls'
import { ReplayOrderPanel, ReplaySymbolSearch } from './ReplayOrderPanel'
import './barReplay.css'
import { createPortal } from 'react-dom'
import {
  CandlestickSeries,
  ColorType,
  CrosshairMode,
  HistogramSeries,
  TickMarkType,
  createChart,
  createSeriesMarkers,
  type IChartApi,
  type IPanePrimitivePaneView,
  type IPrimitivePaneRenderer,
  type ISeriesApi,
  type ISeriesPrimitive,
  type ISeriesMarkersPluginApi,
  type Logical,
  type MouseEventParams,
  type Time,
} from 'lightweight-charts'
import { aggregateMarkerTargets, markerAction, markerActionLabel, markerGroupHasTrade, markerGroupIsSelected, markerGroupLabel, markerObjectId, type MarkerAction, type MarkerGroup, type MarkerTarget } from './markerGroups'
import {
  canonicalReplaySearchParams,
  datasetFromUrl,
  datasetLabels,
  displayTradeId,
  emptyTradeFilters,
  filterDatasetTrades,
  isTradeKey,
  selectionAfterDatasetSwitch,
  relationshipForDataset,
  tradeKeyFromUrl,
  tradesForDataset,
  type TradeFilters,
} from './tradeDatasets'
import {
  CURATED_TRADE_COUNT,
  FULL_TRADE_COUNT,
  createLatestTradeDataRequest,
  curatedTradeData,
  isAbortError,
  loadFullTradeData,
} from './tradeDataLoader'
import heatManifest from './data/symbol-heat-ranking.json'
import historyBootstrap from './historyBootstrap.json'
import { countTradeSymbols, sortSymbolsByTradeHeat } from './symbolHeat'
import { chartClickIntent, jumpLocatorShouldRender, scopeAfterOrderSelection, scopeForSelection, sharedCrosshairForRefresh, toggleAllMarkerMode, type InteractionScope } from './interactionState'
import { scrollTopForIndex, virtualWindow } from './virtualList'
import type { Candle, FullTradeData, HistoryChunk, HistoryFrame, HistoryIndex, HistoryOverview, MvpTrade, Timeframe, TradeDataset, TradeKey } from './types'
import {
  CHART_LAYOUT_GROUPS,
  CHART_LAYOUTS,
  equalLayoutRatios,
  getChartLayout,
  gridTrackTemplate,
  type ChartLayoutDefinition,
  type ChartLayoutId,
  type ChartPaneId,
} from './chartLayouts'
const timeframes: Timeframe[] = ['1m', '5m', '15m', '1h', '4h', '1d']
const timeframeNames: Record<Timeframe, string> = {
  '1m': '1分',
  '5m': '5分',
  '15m': '15分',
  '1h': '1小时',
  '4h': '4小时',
  '12h': '12小时',
  '1d': '1日',
}
const timeframeSeconds: Record<Timeframe, number> = {
  '1m': 60,
  '5m': 300,
  '15m': 900,
  '1h': 3_600,
  '4h': 14_400,
  '12h': 43_200,
  '1d': 86_400,
}

const VOLUME_UP_COLOR = '#2fc693'
const VOLUME_DOWN_COLOR = '#ef6674'

export const CANDLE_SERIES_VISUAL_OPTIONS = {
  priceLineVisible: false,
} as const

export const VOLUME_SERIES_OPTIONS = {
  color: VOLUME_UP_COLOR,
  base: 0,
  priceScaleId: 'right',
  priceFormat: { type: 'volume' },
  priceLineVisible: false,
} as const

export function chartPaneSeparatorOptions(theme: Theme) {
  return theme === 'dark'
    ? { enableResize: true, separatorColor: 'rgba(148, 161, 181, 0.22)', separatorHoverColor: 'rgba(148, 161, 181, 0.58)' }
    : { enableResize: true, separatorColor: 'rgba(104, 115, 134, 0.24)', separatorHoverColor: 'rgba(104, 115, 134, 0.58)' }
}

export function withPaneVolumeVisibility(
  current: Record<ChartPaneId, boolean>,
  panel: ChartPaneId,
  visible: boolean,
) {
  return current[panel] === visible ? current : { ...current, [panel]: visible }
}

export function buildVolumeSeriesData(candles: Candle[]) {
  return candles.map((candle) => {
    const volume = typeof candle.volume === 'number' && Number.isFinite(candle.volume) && candle.volume >= 0
      ? candle.volume
      : null
    if (volume === null) return { time: candle.time }
    return {
      time: candle.time,
      value: volume,
      color: candle.close >= candle.open ? VOLUME_UP_COLOR : VOLUME_DOWN_COLOR,
    }
  })
}

type Theme = 'dark' | 'light'
type DatasetMode = 'overview' | 'detail'
type DatasetStatus = 'idle' | 'loading' | 'ready' | 'error' | 'unavailable'
type FullTradeDataStatus = 'idle' | 'loading' | 'ready' | 'error'
type DetailSelection =
  | { kind: 'trade'; tradeKey: TradeKey }
  | { kind: 'group'; groupKey: string; tradeKeys: TradeKey[] }
type PaneSelectionState = {
  selectedTradeKey: TradeKey | null
  highlightedTradeKey: TradeKey | null
  detailSelection: DetailSelection | null
}
type MarkerScope = InteractionScope

const MARKER_COLORS: Record<MarkerAction, string> = {
  openLong: 'rgba(62, 147, 255, 0.88)',
  closeLong: 'rgba(127, 190, 255, 0.72)',
  openShort: 'rgba(255, 91, 105, 0.88)',
  closeShort: 'rgba(255, 165, 173, 0.72)',
}
const MARKER_HIGHLIGHT_YELLOW = '#f2c94c'
const fullDateFormatter = new Intl.DateTimeFormat('zh-CN', {
  timeZone: 'Asia/Shanghai',
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  hour12: false,
})
const dayFormatter = new Intl.DateTimeFormat('zh-CN', {
  timeZone: 'Asia/Shanghai',
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
})
const monthFormatter = new Intl.DateTimeFormat('zh-CN', {
  timeZone: 'Asia/Shanghai',
  year: 'numeric',
  month: '2-digit',
})
const timeFormatter = new Intl.DateTimeFormat('zh-CN', {
  timeZone: 'Asia/Shanghai',
  hour: '2-digit',
  minute: '2-digit',
  hour12: false,
})
const jumpDateFormatter = new Intl.DateTimeFormat('zh-CN', {
  timeZone: 'Asia/Shanghai',
  weekday: 'short',
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
})
const jumpTimeFormatter = new Intl.DateTimeFormat('zh-CN', {
  timeZone: 'Asia/Shanghai',
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
})

function timeToDate(time: Time) {
  if (typeof time === 'number') return new Date(time * 1000)
  if (typeof time === 'string') return new Date(time)
  return new Date(Date.UTC(time.year, time.month - 1, time.day))
}

function datePartMap(date: Date, formatter = fullDateFormatter) {
  return Object.fromEntries(formatter.formatToParts(date).map((part) => [part.type, part.value]))
}

export function formatChartTime(time: Time) {
  const parts = datePartMap(timeToDate(time))
  return `${parts.year}年${parts.month}月${parts.day}日 ${parts.hour}:${parts.minute}`
}

export function formatJumpMarkerDateTime(seconds: number) {
  if (!Number.isFinite(seconds)) return null
  const date = new Date(seconds * 1000)
  const dateParts = datePartMap(date, jumpDateFormatter)
  const timeParts = datePartMap(date, jumpTimeFormatter)
  return {
    date: `${dateParts.weekday} ${dateParts.year}-${dateParts.month}-${dateParts.day}`,
    time: `${timeParts.hour}:${timeParts.minute}`,
  }
}

export function computeJumpMarkerLayout(anchorX: number, plotWidth: number, labelWidth: number, edgeGap = 6) {
  if (!Number.isFinite(anchorX) || !Number.isFinite(plotWidth) || !Number.isFinite(labelWidth)) return null
  if (plotWidth <= 0 || labelWidth <= 0 || anchorX < 0 || anchorX > plotWidth) return null
  const availableWidth = Math.max(0, plotWidth - labelWidth)
  const minLeft = Math.min(Math.max(0, edgeGap), availableWidth)
  const maxLeft = Math.max(minLeft, availableWidth - Math.max(0, edgeGap))
  const labelLeft = Math.max(minLeft, Math.min(maxLeft, anchorX - labelWidth / 2))
  return { anchorX, labelLeft }
}

export function computeJumpMarkerTop(anchorY: number, labelHeight: number, triangleHeight = 7, edgeGap = 8) {
  if (!Number.isFinite(anchorY) || !Number.isFinite(labelHeight) || !Number.isFinite(triangleHeight) || !Number.isFinite(edgeGap)) return null
  if (labelHeight < 0 || triangleHeight < 0 || edgeGap < 0) return null
  return Math.max(edgeGap, anchorY - labelHeight - triangleHeight)
}

function formatAxisTick(time: Time, tickMarkType: TickMarkType) {
  const date = timeToDate(time)
  if (tickMarkType === TickMarkType.Year) return `${datePartMap(date).year}年`
  if (tickMarkType === TickMarkType.Month) {
    const parts = datePartMap(date, monthFormatter)
    return `${parts.year}年${parts.month}月`
  }
  if (tickMarkType === TickMarkType.DayOfMonth) {
    const parts = datePartMap(date, dayFormatter)
    return `${parts.year}年${parts.month}月${parts.day}日`
  }
  return timeFormatter.format(date)
}

export function formatSidebarDate(value: string | null) {
  if (!value) return '时间无法解析'
  const [date, time = ''] = value.split(' ')
  const [year, month, day] = date.split('-')
  return `${year}年${month}月${day}日 ${time}`
}

function formatUsd(value: number | null, digits = 2) {
  if (value === null || !Number.isFinite(value)) return '—'
  return value.toLocaleString('en-US', { minimumFractionDigits: digits, maximumFractionDigits: digits })
}

function formatSignedUsd(value: number) {
  return `${value >= 0 ? '+' : ''}${formatUsd(value, 2)}`
}

function formatDuration(minutes: number | null) {
  if (minutes === null || !Number.isFinite(minutes)) return '—'
  if (minutes === 0) return '0 分钟'
  if (minutes < 60) return `${Math.round(minutes)} 分钟`
  const hours = Math.floor(minutes / 60)
  const rest = Math.round(minutes % 60)
  return rest ? `${hours} 小时 ${rest} 分` : `${hours} 小时`
}

function formatPercent(value: number) {
  return `${(value * 100).toFixed(2)}%`
}

function formatPrice(value: number) {
  if (value === 0) return '—'
  if (Math.abs(value) < 0.001) return value.toExponential(3)
  if (Math.abs(value) < 1) return value.toFixed(5)
  return value.toLocaleString('zh-CN', { maximumFractionDigits: 4 })
}

type CalendarMonth = { year: number; month: number }

type DateJumpPanel = ChartPaneId
type PaneBooleanUpdate = boolean | ((current: boolean) => boolean)
type PaneState = {
  symbol: string
  tradeKey: TradeKey | null
  timeframe: Timeframe
  showMarkers: boolean
  focusAnchor: number
}
type ChartSyncSetting = 'symbol' | 'interval' | 'crosshair' | 'time' | 'dateRange'
type ChartSyncSettings = Record<ChartSyncSetting, boolean>
type SyncVisibleRange = { from: number; to: number }
type SyncTimeRequest = { id: number; source: DateJumpPanel; time: number }
type ChartSyncActions = {
  applyCrosshairTime: (time: number | null) => void
  applyVisibleRange: (range: SyncVisibleRange) => void
  getVisibleRange: () => SyncVisibleRange | null
}

const DEFAULT_CHART_SYNC_SETTINGS: ChartSyncSettings = {
  symbol: false,
  interval: false,
  crosshair: true,
  time: false,
  dateRange: false,
}

const CHART_SYNC_SETTING_LABELS: Record<ChartSyncSetting, string> = {
  symbol: '商品代码',
  interval: '周期',
  crosshair: '十字线',
  time: '时间',
  dateRange: '日期范围',
}

function sameSyncVisibleRange(left: SyncVisibleRange | null, right: SyncVisibleRange | null) {
  if (!left || !right) return left === right
  return Math.abs(left.from - right.from) < 0.5 && Math.abs(left.to - right.to) < 0.5
}
type DateJumpSource = 'user' | 'sidebar' | 'sync'
type ChartMoveDirection = 'older' | 'newer'

type DateJumpRequest = {
  id: number
  time: number
  resolvedTime: number | null
  symbol: string
  timeframe: Timeframe
  target: DateJumpPanel
  source: DateJumpSource
  parentId?: number
}

type DateJumpRequests = Record<DateJumpPanel, DateJumpRequest | null>
type DateJumpErrors = Record<DateJumpPanel, string | null>

function formatGotoDate(seconds: number) {
  const parts = datePartMap(new Date(seconds * 1000))
  return `${parts.year}-${parts.month}-${parts.day}`
}

function formatGotoTime(seconds: number) {
  const parts = datePartMap(new Date(seconds * 1000))
  return `${parts.hour}:${parts.minute}`
}

export function parseGotoDateTime(dateValue: string, timeValue: string) {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(dateValue) || !/^\d{2}:\d{2}$/.test(timeValue)) return null
  const [year, month, day] = dateValue.split('-').map(Number)
  const [hour, minute] = timeValue.split(':').map(Number)
  const daysInMonth = new Date(Date.UTC(year, month, 0)).getUTCDate()
  if (month < 1 || month > 12 || day < 1 || day > daysInMonth || hour > 23 || minute > 59) return null
  const milliseconds = Date.parse(`${dateValue}T${timeValue}:00+08:00`)
  return Number.isFinite(milliseconds) ? Math.floor(milliseconds / 1000) : null
}

function calendarMonthForDate(dateValue: string, fallback: CalendarMonth): CalendarMonth {
  const match = /^(\d{4})-(\d{2})-\d{2}$/.exec(dateValue)
  if (!match) return fallback
  const year = Number(match[1])
  const month = Number(match[2])
  return month >= 1 && month <= 12 ? { year, month } : fallback
}

function shiftCalendarMonth(month: CalendarMonth, delta: number): CalendarMonth {
  const value = month.year * 12 + month.month - 1 + delta
  return { year: Math.floor(value / 12), month: (value % 12) + 1 }
}

function calendarCells(month: CalendarMonth) {
  const firstWeekday = (new Date(Date.UTC(month.year, month.month - 1, 1)).getUTCDay() + 6) % 7
  const count = new Date(Date.UTC(month.year, month.month, 0)).getUTCDate()
  return [
    ...Array.from({ length: firstWeekday }, () => null as number | null),
    ...Array.from({ length: count }, (_, index) => index + 1),
  ]
}

export function historyFrameDateError(frame: HistoryFrame | null | undefined, timeframe: Timeframe, target: number) {
  const chunks = frame?.chunks ?? []
  if (!frame || frame.status === 'unavailable' || !chunks.length) return '当前周期暂无可用行情数据'
  const interval = frame.intervalSeconds ?? timeframeSeconds[timeframe]
  const first = isoSeconds(chunks[0].start)
  const last = isoSeconds(chunks[chunks.length - 1].end) + interval - 1
  if (target < first || target > last || frame.gaps?.some((gap) => target >= gap.from && target <= gap.to)) {
    return '该日期暂无行情数据'
  }
  return null
}

function GoToDateIcon() {
  return <svg
    className="goto-date-icon"
    viewBox="0 0 24 24"
    width={19}
    height={19}
    fill="none"
    stroke="currentColor"
    strokeWidth={1.55}
    strokeLinecap="round"
    strokeLinejoin="round"
    aria-hidden="true"
  >
    <rect x="3.5" y="4.5" width="12" height="15" rx="1.5" />
    <path d="M7 3v4M12 3v4M4 9h11" />
    <path d="M10 14h10m0 0-3.5-3.5M20 14l-3.5 3.5" />
  </svg>
}

function XProfileIcon() {
  return <svg
    className="social-x-icon"
    viewBox="0 0 24 24"
    width={18}
    height={18}
    aria-hidden="true"
  >
    <rect width="24" height="24" fill="#050505" />
    <path
      fill="#fff"
      d="M18.244 2.25h3.308l-7.227 8.26 8.502 11.24h-6.598l-5.17-6.759-5.918 6.759H1.83l7.73-8.835L1.254 2.25H8.02l4.673 6.182L18.244 2.25Zm-1.161 17.52h1.833L7.084 4.126H5.117l11.966 15.644Z"
    />
  </svg>
}

function SupportIcon() {
  return <svg
    className="support-icon"
    viewBox="0 0 24 24"
    width={17}
    height={17}
    fill="none"
    stroke="currentColor"
    strokeWidth={1.7}
    strokeLinecap="round"
    strokeLinejoin="round"
    aria-hidden="true"
  >
    <path d="M5 8h11v5.5A4.5 4.5 0 0 1 11.5 18h-2A4.5 4.5 0 0 1 5 13.5V8Z" />
    <path d="M16 10h2a2.5 2.5 0 0 1 0 5h-2M7 21h11" />
    <path d="M8 4c0 1 1 1 1 2M12 4c0 1 1 1 1 2" />
  </svg>
}

function RebateIcon() {
  return <svg
    className="rebate-icon"
    viewBox="0 0 24 24"
    width={17}
    height={17}
    fill="none"
    stroke="currentColor"
    strokeWidth={1.7}
    strokeLinecap="round"
    strokeLinejoin="round"
    aria-hidden="true"
  >
    <circle cx="12" cy="12" r="8.5" />
    <path d="m9 15 6-6" />
    <circle cx="9" cy="9" r=".85" fill="currentColor" stroke="none" />
    <circle cx="15" cy="15" r=".85" fill="currentColor" stroke="none" />
  </svg>
}

function UsageGuideIcon() {
  return <svg
    className="usage-guide-icon"
    viewBox="0 0 24 24"
    width={17}
    height={17}
    fill="none"
    stroke="currentColor"
    strokeWidth={1.9}
    strokeLinecap="round"
    strokeLinejoin="round"
    aria-hidden="true"
  >
    <circle cx="12" cy="12" r="9" />
    <path d="M12 10.2v5.2M12 7.2v.2" />
  </svg>
}

function CalendarIcon() {
  return <svg className="goto-date-field-icon" viewBox="0 0 24 24" width={18} height={18} fill="none" stroke="currentColor" strokeWidth={1.6} strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
    <rect x="3.5" y="4.5" width="17" height="16" rx="2" />
    <path d="M7 3v4M17 3v4M4 9h16" />
  </svg>
}

function ClockIcon() {
  return <svg className="goto-date-field-icon" viewBox="0 0 24 24" width={18} height={18} fill="none" stroke="currentColor" strokeWidth={1.6} strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
    <circle cx="12" cy="12" r="8.5" />
    <path d="M12 7v5l3.5 2" />
  </svg>
}

export function adjustedPriceScaleRange(range: { from: number; to: number }, deltaY: number) {
  const lower = Math.min(range.from, range.to)
  const upper = Math.max(range.from, range.to)
  const span = upper - lower
  if (!Number.isFinite(lower) || !Number.isFinite(upper) || span <= 0 || deltaY === 0) return range
  const factor = deltaY < 0 ? 0.84 : 1.19
  const nextSpan = Math.min(span * 20, Math.max(span * 0.05, span * factor))
  const center = (lower + upper) / 2
  return { from: center - nextSpan / 2, to: center + nextSpan / 2 }
}

function tradeTimeSeconds(value: string | null) {
  if (!value) return 0
  return Math.floor(new Date(`${value.replace(' ', 'T')}+08:00`).getTime() / 1000)
}

function isoSeconds(value?: string) {
  if (!value) return 0
  return Math.floor(new Date(value).getTime() / 1000)
}

export function lowerBound(candles: Candle[], target: number) {
  let low = 0
  let high = candles.length
  while (low < high) {
    const middle = (low + high) >>> 1
    if (candles[middle].time < target) low = middle + 1
    else high = middle
  }
  return low
}

export function nearestCandleIndex(candles: Candle[], target: number) {
  if (!candles.length || !Number.isFinite(target)) return -1
  const insertion = lowerBound(candles, target)
  if (insertion <= 0) return 0
  if (insertion >= candles.length) return candles.length - 1
  const previous = insertion - 1
  return Math.abs(candles[insertion].time - target) < Math.abs(target - candles[previous].time)
    ? insertion
    : previous
}

/**
 * Return the two real candle timestamps surrounding a drawing timestamp.
 * Drawing points are never stored as an index; this helper is only used to
 * interpolate a screen coordinate when the timestamp is between two candles
 * of the currently loaded timeframe.
 */
export function drawingTimeBracket(candles: Candle[], target: number) {
  if (!candles.length || !Number.isFinite(target)) return null
  if (target < candles[0].time || target > candles[candles.length - 1].time) return null
  const insertion = lowerBound(candles, target)
  if (insertion < candles.length && candles[insertion].time === target) {
    return { from: insertion, to: insertion, ratio: 0 }
  }
  if (insertion <= 0 || insertion >= candles.length) return null
  const from = insertion - 1
  const to = insertion
  const span = candles[to].time - candles[from].time
  if (!Number.isFinite(span) || span <= 0) return null
  return {
    from,
    to,
    ratio: Math.max(0, Math.min(1, (target - candles[from].time) / span)),
  }
}

export function containingCandleIndex(candles: Candle[], target: number, intervalSeconds: number, overview: boolean) {
  if (!candles.length) return -1
  if (overview) {
    let low = 0
    let high = candles.length - 1
    while (low <= high) {
      const middle = (low + high) >>> 1
      const candle = candles[middle]
      const from = candle.fromTime ?? candle.time
      const to = candle.toTime ?? candle.time
      if (target < from) high = middle - 1
      else if (target > to + intervalSeconds - 1) low = middle + 1
      else return middle
    }
    return -1
  }
  const insertion = lowerBound(candles, target)
  const index = insertion < candles.length && candles[insertion].time === target ? insertion : insertion - 1
  if (index < 0) return -1
  return target >= candles[index].time && target < candles[index].time + intervalSeconds ? index : -1
}

export function chunkForTime(frame: HistoryFrame, target: number) {
  const chunks = frame.chunks ?? []
  if (!chunks.length) return -1
  let low = 0
  let high = chunks.length - 1
  while (low <= high) {
    const middle = (low + high) >>> 1
    const start = isoSeconds(chunks[middle].start)
    const end = isoSeconds(chunks[middle].end)
    if (target < start) high = middle - 1
    else if (target > end) low = middle + 1
    else return middle
  }
  return Math.max(0, Math.min(chunks.length - 1, low))
}

export function initialChunkIndexes(frame: HistoryFrame, anchorTime: number, eventTimes: Array<string | null>) {
  const targets = [anchorTime, ...eventTimes.map(tradeTimeSeconds).filter((value) => value > 0)]
  return [...new Set(targets.map((target) => chunkForTime(frame, target)).filter((index) => index >= 0))]
    .sort((a, b) => a - b)
}

export function trimResidentChunkIndexes(indexes: number[], direction: 'older' | 'newer', maximum = 7) {
  const kept = [...new Set(indexes)].sort((a, b) => a - b)
  while (kept.length > maximum) {
    if (direction === 'older') kept.pop()
    else kept.shift()
  }
  return kept
}

export function chooseAdjacentDirection(barsBefore: number, barsAfter: number, threshold = 3_000) {
  if (barsBefore >= threshold && barsAfter >= threshold) return null
  return barsBefore <= barsAfter ? 'older' as const : 'newer' as const
}

export const INITIAL_LEFT_LOGICAL_BUFFER = 32

export function initialVisibleLogicalRange(
  candleCount: number,
  centerIndex: number,
  half: number,
  leftBuffer = INITIAL_LEFT_LOGICAL_BUFFER,
) {
  if (candleCount <= 0) return null
  const lastIndex = candleCount - 1
  const center = Math.max(0, Math.min(lastIndex, Math.floor(centerIndex)))
  const span = Math.max(0, Math.floor(half))
  const firstDataIndex = Math.max(0, center - span)
  const lastDataIndex = Math.min(lastIndex, center + span)
  return {
    // Keep a small logical gap only when the initial range reaches the first
    // resident candle. A mid-history focus keeps the existing centered view.
    from: firstDataIndex === 0 ? -Math.max(1, Math.floor(leftBuffer)) : firstDataIndex,
    to: lastDataIndex,
  }
}

/**
 * A progressive detail load may replace a recent overview with an exact
 * chunk around the focused trade. Preserve the current viewport only when its
 * center is still represented by the newly resident candles; otherwise the
 * chart must recenter on the focused timestamp.
 */
export function visibleRangeCenterIsWithinCandles(
  range: { from: Time; to: Time } | null | undefined,
  candles: Candle[],
  intervalSeconds: number,
) {
  if (!range || !candles.length || !Number.isFinite(intervalSeconds) || intervalSeconds <= 0) return false
  const center = (Number(range.from) + Number(range.to)) / 2
  const first = Number(candles[0].time)
  const last = Number(candles[candles.length - 1].time) + intervalSeconds
  return [center, first, last].every(Number.isFinite) && center >= first && center < last
}

type TradeAvailability = Pick<MvpTrade, 'id' | 'baseSymbol' | 'marketStatus'>

export function preferredTradeIdForSymbol(trades: TradeAvailability[], symbol: string) {
  return trades.find((trade) => trade.baseSymbol === symbol && trade.marketStatus === 'available')?.id
    ?? trades.find((trade) => trade.baseSymbol === symbol)?.id
    ?? null
}

export function reconciledTradeId(activeId: number | null, filteredTrades: Pick<MvpTrade, 'id'>[]) {
  if (!filteredTrades.length) return null
  if (activeId !== null && filteredTrades.some((trade) => trade.id === activeId)) return activeId
  return filteredTrades[0].id
}

type TradeKeyAvailability = Pick<MvpTrade, 'canonicalKey' | 'baseSymbol' | 'marketStatus'>

export function preferredTradeKeyForSymbol(trades: TradeKeyAvailability[], symbol: string) {
  return trades.find((trade) => trade.baseSymbol === symbol && trade.marketStatus === 'available')?.canonicalKey
    ?? trades.find((trade) => trade.baseSymbol === symbol)?.canonicalKey
    ?? null
}

interface HistoryDataset {
  key: string
  mode: DatasetMode
  status: DatasetStatus
  candles: Candle[]
  frame: HistoryFrame | null
  loadedCount: number
  totalCount: number
  loadingMore: boolean
  error: string | null
  approximate?: boolean
  replayMinutes?: Candle[]
}

export function hasUnloadedHistoryEdge(
  dataset: Pick<HistoryDataset, 'candles' | 'frame'>,
  direction: ChartMoveDirection,
) {
  const frame = dataset.frame
  const chunks = frame?.chunks ?? []
  if (!frame || chunks.length < 2 || !dataset.candles.length) return false
  const edgeTime = direction === 'older'
    ? dataset.candles[0].time
    : dataset.candles[dataset.candles.length - 1].time
  const edgeChunk = chunkForTime(frame, edgeTime)
  if (edgeChunk < 0) return false
  return direction === 'older'
    ? edgeChunk > 0
    : edgeChunk < chunks.length - 1
}

interface LoadContext {
  minuteRows: Candle[]
  minuteError?: string | null
  loadReplayMinutes?: (from: number, to: number) => Promise<import('./replayEngine').MinuteBar[]>
  retryMinute?: () => Promise<void>
  key: string
  generation: number
  mode: DatasetMode
  frame: HistoryFrame
  controller: AbortController
  loaded: Map<number, Candle[]>
  failed: Map<number, string>
  preview: Candle[] | null
  pending: Set<number>
  queuedAdjacent: Set<'older' | 'newer'>
  queue: Promise<void>
  load: (indices: number[], direction: 'initial' | 'older' | 'newer') => Promise<void>
  loadAdjacent: (direction: 'older' | 'newer') => Promise<void>
  retryFailed: () => Promise<void>
}

const emptyDataset: HistoryDataset = {
  key: '',
  mode: 'detail',
  status: 'idle',
  candles: [],
  frame: null,
  loadedCount: 0,
  totalCount: 0,
  loadingMore: false,
  error: null,
}

export function resolvedHistoryDatasetStatus(exactCandles: Candle[], preview: Candle[] | null): DatasetStatus {
  return exactCandles.length || preview?.length ? 'ready' : 'error'
}

// Both panes can legitimately request the same symbol/timeframe chunk. Keep a
// small LRU cache outside the hook so those requests share one payload without
// retaining every historical chunk the user ever visits in memory.
const HISTORY_CHUNK_CACHE_LIMIT = 14
const HISTORY_OVERVIEW_CACHE_LIMIT = 18
// The first shell deployment happened before the R2 release existed. Version
// the history requests so a browser that cached that earlier 404/compressed
// response does not keep using it after a release is published.
const HISTORY_PUBLICATION_VERSION = 'r2-gzip-20260830-1'
const historyChunkCache = new Map<string, Candle[]>()
const historyChunkRequests = new Map<string, Promise<Candle[]>>()
const historyOverviewCache = new Map<string, Candle[]>()
const historyOverviewRequests = new Map<string, Promise<Candle[]>>()

function versionHistoryUrl(file: string) {
  return `${file}${file.includes('?') ? '&' : '?'}v=${HISTORY_PUBLICATION_VERSION}`
}

function readCachedHistoryChunk(file: string) {
  const cached = historyChunkCache.get(file)
  if (!cached) return null
  historyChunkCache.delete(file)
  historyChunkCache.set(file, cached)
  return cached
}

function rememberHistoryChunk(file: string, candles: Candle[]) {
  historyChunkCache.delete(file)
  historyChunkCache.set(file, candles)
  while (historyChunkCache.size > HISTORY_CHUNK_CACHE_LIMIT) {
    const oldest = historyChunkCache.keys().next().value
    if (typeof oldest !== 'string') break
    historyChunkCache.delete(oldest)
  }
}

function waitForHistoryRequest<T>(request: Promise<T>, signal: AbortSignal) {
  if (signal.aborted) return Promise.reject(new DOMException('历史分块请求已取消', 'AbortError'))
  return new Promise<T>((resolve, reject) => {
    let settled = false
    const cleanup = () => signal.removeEventListener('abort', onAbort)
    const onAbort = () => {
      if (settled) return
      settled = true
      cleanup()
      reject(new DOMException('历史分块请求已取消', 'AbortError'))
    }
    signal.addEventListener('abort', onAbort, { once: true })
    request.then((value) => {
      if (settled) return
      settled = true
      cleanup()
      resolve(value)
    }, (error: unknown) => {
      if (settled) return
      settled = true
      cleanup()
      reject(error)
    })
  })
}

async function loadHistoryChunk(chunk: HistoryChunk, signal: AbortSignal, priority = 0) {
  if (isBinanceHistoryChunk(chunk)) return loadBinanceHistoryChunk(chunk, signal, priority)
  const cached = readCachedHistoryChunk(chunk.file)
  if (cached) return cached

  let request = historyChunkRequests.get(chunk.file)
  if (!request) {
    request = fetch(versionHistoryUrl(chunk.file), { cache: 'force-cache', credentials: 'same-origin' })
      .then((response) => {
        if (!response.ok) throw new Error(`分块 ${chunk.index} HTTP ${response.status}`)
        return response.json() as Promise<Candle[]>
      })
      .then((payload) => {
        if (!Array.isArray(payload) || payload.length !== chunk.count) throw new Error(`分块 ${chunk.index} 根数不一致`)
        rememberHistoryChunk(chunk.file, payload)
        return payload
      })
    historyChunkRequests.set(chunk.file, request)
    void request.then(() => {
      if (historyChunkRequests.get(chunk.file) === request) historyChunkRequests.delete(chunk.file)
    }, () => {
      if (historyChunkRequests.get(chunk.file) === request) historyChunkRequests.delete(chunk.file)
    })
  }
  return waitForHistoryRequest(request, signal)
}

function rememberHistoryOverview(file: string, candles: Candle[]) {
  historyOverviewCache.delete(file)
  historyOverviewCache.set(file, candles)
  while (historyOverviewCache.size > HISTORY_OVERVIEW_CACHE_LIMIT) {
    const oldest = historyOverviewCache.keys().next().value
    if (typeof oldest !== 'string') break
    historyOverviewCache.delete(oldest)
  }
}

async function loadHistoryOverview(overview: HistoryOverview, signal: AbortSignal) {
  const cached = historyOverviewCache.get(overview.file)
  if (cached) {
    historyOverviewCache.delete(overview.file)
    historyOverviewCache.set(overview.file, cached)
    return cached
  }

  let request = historyOverviewRequests.get(overview.file)
  if (!request) {
    request = fetch(versionHistoryUrl(overview.file), { cache: 'force-cache', credentials: 'same-origin' })
      .then((response) => {
        if (!response.ok) throw new Error(`历史概览 HTTP ${response.status}`)
        return response.json() as Promise<Candle[]>
      })
      .then((payload) => {
        if (!Array.isArray(payload) || payload.length !== overview.count) throw new Error('历史概览根数不一致')
        rememberHistoryOverview(overview.file, payload)
        return payload
      })
    historyOverviewRequests.set(overview.file, request)
    void request.then(() => {
      if (historyOverviewRequests.get(overview.file) === request) historyOverviewRequests.delete(overview.file)
    }, () => {
      if (historyOverviewRequests.get(overview.file) === request) historyOverviewRequests.delete(overview.file)
    })
  }
  return waitForHistoryRequest(request, signal)
}

export function prioritizedAdjacentChunkIndexes(
  loadedIndexes: number[],
  failedIndexes: number[],
  direction: 'older' | 'newer',
  chunkCount: number,
) {
  const loaded = [...new Set(loadedIndexes)].sort((a, b) => a - b)
  const failed = [...new Set(failedIndexes)].filter((index) => index >= 0 && index < chunkCount).sort((a, b) => a - b)
  if (!loaded.length) return failed.slice(0, 3)
  const internal = failed.filter((index) => index > loaded[0] && index < loaded[loaded.length - 1])
  if (internal.length) return direction === 'older' ? internal : internal.reverse()
  const edge = direction === 'older' ? loaded[0] - 1 : loaded[loaded.length - 1] + 1
  return edge >= 0 && edge < chunkCount ? [edge] : []
}

export function failedChunkMessage(failed: Map<number, string>, empty: boolean) {
  if (!failed.size) return null
  const detail = [...failed.entries()].sort(([a], [b]) => a - b).map(([index, error]) => `分块 ${index}：${error}`).join('；')
  return `${empty ? '完整历史载入失败' : '部分历史载入失败'}：${detail}`
}

function useProgressiveHistory(
  trade: Pick<MvpTrade, 'baseSymbol' | 'marketStatus' | 'entryTime' | 'exitTime'> | null,
  timeframe: Timeframe,
  historyIndex: HistoryIndex | null,
  mode: DatasetMode,
  anchorTime: number,
  replay?: { cutoff: number; session: number },
) {
  const [dataset, setDataset] = useState<HistoryDataset>(emptyDataset)
  const generationRef = useRef(0)
  const contextRef = useRef<LoadContext | null>(null)
  const frame = trade ? historyIndex?.symbols[trade.baseSymbol]?.timeframes[timeframe] ?? null : null
  // A different focused trade on the same symbol/timeframe is a new detail
  // dataset. Keeping the anchor in the key lets the chart recenter once, while
  // adjacent chunk loads retain the same key and preserve the user's viewport.
  const key = replay ? `binance|${trade?.baseSymbol}|${timeframe}|${anchorTime}|${replay.session}` : !trade ? `empty|${timeframe}|${mode}` : mode === 'detail'
    ? `${trade.baseSymbol}|${timeframe}|${mode}|${anchorTime}`
    : `${trade.baseSymbol}|${timeframe}|${mode}`

  useEffect(() => {
    generationRef.current += 1
    const generation = generationRef.current
    contextRef.current?.controller.abort()

    if (!trade) {
      contextRef.current = null
      setDataset({ ...emptyDataset, key, mode })
      return
    }
    if (trade.marketStatus === 'unavailable') {
      contextRef.current = null
      setDataset({ ...emptyDataset, key, mode, status: 'unavailable' })
      return
    }
    if (!historyIndex) {
      contextRef.current = null
      setDataset({ ...emptyDataset, key, mode, status: 'loading' })
      return
    }
    if (historyIndex.version === 'history-v2-bootstrap' && !historyIndex.symbols[trade.baseSymbol]) {
      contextRef.current = null
      setDataset({ ...emptyDataset, key, mode, status: 'loading' })
      return
    }
    if (frame?.status === 'unavailable') {
      contextRef.current = null
      setDataset({ ...emptyDataset, key, mode, status: 'unavailable', frame, totalCount: frame.count ?? 0 })
      return
    }
    if (!frame || frame.storageVersion !== 2 || (!frame.provider && (!frame.chunks?.length || !frame.overview?.file))) {
      contextRef.current = null
      setDataset({
        ...emptyDataset,
        key,
        mode,
        status: 'error',
        frame,
        totalCount: frame?.count ?? 0,
        error: '完整历史分块尚未准备好',
      })
      return
    }

    const controller = new AbortController()
    const context = {
      key,
      generation,
      mode,
      frame,
      controller,
      loaded: new Map<number, Candle[]>(),
      minuteRows: [],
      failed: new Map<number, string>(),
      preview: null,
      pending: new Set<number>(),
      queuedAdjacent: new Set<'older' | 'newer'>(),
      queue: Promise.resolve(),
      load: async () => undefined,
      loadAdjacent: async () => undefined,
      retryFailed: async () => undefined,
    } as LoadContext
    contextRef.current = context
    setDataset({
      ...emptyDataset,
      key,
      mode,
      status: 'loading',
      frame,
      totalCount: frame.count,
    })

    const stillCurrent = () => contextRef.current === context && generationRef.current === generation && !controller.signal.aborted
    const loadNow = async (indices: number[], direction: 'initial' | 'older' | 'newer') => {
      const chunks = frame.chunks ?? []
      const wanted = [...new Set(indices)]
        .filter((index) => index >= 0 && index < chunks.length && !context.loaded.has(index) && !context.pending.has(index))
      if (!wanted.length || !stillCurrent()) return
      wanted.forEach((index) => context.pending.add(index))
        setDataset((current) => current.key === key ? { ...current, loadingMore: current.candles.length > 0 } : current)
      try {
        const results = await Promise.allSettled(wanted.map(async (index) => {
          const payload = await loadHistoryChunk(chunks[index], controller.signal, direction === 'initial' ? 0 : 1)
          return { index, payload }
        }))
        if (!stillCurrent()) return
        const loaded = results.flatMap((result) => result.status === 'fulfilled' ? [result.value] : [])
        results.forEach((result, position) => {
          const index = wanted[position]
          if (result.status === 'fulfilled') context.failed.delete(index)
          else context.failed.set(index, result.reason instanceof Error ? result.reason.message : String(result.reason))
        })
        loaded.forEach(({ index, payload }) => context.loaded.set(index, payload))
        const retained = new Set(
          direction === 'initial' || frame.provider
            ? [...context.loaded.keys()]
            : trimResidentChunkIndexes([...context.loaded.keys()], direction),
        )
        for (const index of context.loaded.keys()) if (!retained.has(index)) context.loaded.delete(index)
        const candles = [...context.loaded.entries()]
          .sort(([a], [b]) => a - b)
          .flatMap(([, values]) => values)
        const visibleCandles = candles.length ? candles : context.preview ?? []
        setDataset({
          key,
          mode,
          status: resolvedHistoryDatasetStatus(candles, context.preview),
          candles: visibleCandles,
          replayMinutes: context.minuteRows,
          frame,
          loadedCount: visibleCandles.length,
          totalCount: frame.count,
          loadingMore: false,
          error: context.minuteError || failedChunkMessage(context.failed, visibleCandles.length === 0),
          approximate: !candles.length && visibleCandles.length > 0,
        })
      } catch (error) {
        if (!stillCurrent() || (error instanceof DOMException && error.name === 'AbortError')) return
        const existing = [...context.loaded.entries()].sort(([a], [b]) => a - b).flatMap(([, values]) => values)
        const visibleCandles = existing.length ? existing : context.preview ?? []
        setDataset({
          key,
          mode,
          status: resolvedHistoryDatasetStatus(existing, context.preview),
          candles: visibleCandles,
          frame,
          loadedCount: visibleCandles.length,
          totalCount: frame.count,
          loadingMore: false,
          approximate: !existing.length && visibleCandles.length > 0,
          error: error instanceof Error ? `完整历史载入失败：${error.message}` : '完整历史载入失败',
        })
      } finally {
        wanted.forEach((index) => context.pending.delete(index))
      }
    }
    context.load = (indices, direction) => {
      context.queue = context.queue.then(() => loadNow(indices, direction))
      return context.queue
    }
    context.loadAdjacent = (direction) => {
      if (frame.provider && direction === 'newer') return context.queue
      if (context.queuedAdjacent.has(direction)) return context.queue
      context.queuedAdjacent.add(direction)
      context.queue = context.queue.then(async () => {
        try {
          if (!stillCurrent() || !context.loaded.size) return
          const indices = [...context.loaded.keys()].sort((a, b) => a - b)
          const next = prioritizedAdjacentChunkIndexes(indices, [...context.failed.keys()], direction, frame.chunks?.length ?? 0)
          const buffered = frame.provider && direction === 'older' && next.length
            ? [Math.max(0, Math.min(...next) - 1), ...next]
            : next
          await loadNow([...new Set(buffered)], direction)
        } finally {
          context.queuedAdjacent.delete(direction)
        }
      })
      return context.queue
    }
    context.retryFailed = () => {
      context.queue = context.queue.then(async () => { await loadNow([...context.failed.keys()].slice(0, 3), 'initial'); if (context.minuteError) await context.retryMinute?.() })
      return context.queue
    }

    if (frame.provider && replay) {
      context.loadReplayMinutes = async (from, to) => {
        context.retryMinute = async () => { try { await context.loadReplayMinutes!(from, to) } catch { /* error is shown in the shared chart */ } }
        try {
          const rows = from < to ? await loadMinutes(frame.provider!.symbol, from * 1000, to * 1000, controller.signal) : []
          requireCoverage(rows, from * 1000, to * 1000)
          if (!stillCurrent()) throw new DOMException('回放上下文已切换', 'AbortError')
          context.minuteRows = rows.map(row => ({ ...row, time: row.time / 1000 }))
          context.minuteError = null
          setDataset(current => current.key === key ? { ...current, status: current.candles.length ? 'ready' : current.status, replayMinutes: context.minuteRows, loadingMore: false, error: failedChunkMessage(context.failed, false) } : current)
          // Large-frame playback may skip hundreds of minutes per tick.
          // Do not enqueue unused minute pages faster than the network can drain.
          if (from < to && timeframeSeconds[timeframe] <= 3600) prefetchReplayMinutes(frame.provider!.symbol, to * 1000, controller.signal)
          return rows
        } catch (error) {
          if (stillCurrent()) {
            context.minuteError = (error as Error).message
            setDataset(current => current.key === key ? { ...current, loadingMore: false, error: context.minuteError! } : current)
          }
          throw error
        }
      }
      const from = Math.min(anchorTime, replay.cutoff) - 300 * timeframeSeconds[timeframe]
      const indices = (frame.chunks ?? []).flatMap((chunk, index) => Date.parse(chunk.end) / 1000 >= from && Date.parse(chunk.start) / 1000 < replay.cutoff ? [index] : [])
      const currentBucket = Math.max(Date.parse(frame.start!) / 1000, Math.floor(replay.cutoff / timeframeSeconds[timeframe]) * timeframeSeconds[timeframe])
      if (indices.length) void Promise.all([context.load(indices, 'initial'), context.loadReplayMinutes!(currentBucket, replay.cutoff)]).catch(() => undefined)
      else void context.loadReplayMinutes!(currentBucket, replay.cutoff).then(() => { if (stillCurrent()) setDataset(current => current.key === key ? { ...current, status: 'ready' } : current) }).catch(() => undefined)
    } else if (mode === 'overview') {
      fetch(versionHistoryUrl(frame.overview!.file), { signal: controller.signal })
        .then((response) => {
          if (!response.ok) throw new Error(`HTTP ${response.status}`)
          return response.json() as Promise<Candle[]>
        })
        .then((candles) => {
          if (!stillCurrent()) return
          if (!Array.isArray(candles) || candles.length !== frame.overview?.count) throw new Error('概览根数不一致')
          setDataset({ key, mode, status: 'ready', candles, frame, loadedCount: candles.length, totalCount: frame.count, loadingMore: false, error: null })
        })
        .catch((error) => {
          if (!stillCurrent() || (error instanceof DOMException && error.name === 'AbortError')) return
          setDataset({ ...emptyDataset, key, mode, status: 'error', frame, totalCount: frame.count, error: `历史概览载入失败：${error instanceof Error ? error.message : '未知错误'}` })
        })
    } else {
      const initialIndexes = initialChunkIndexes(frame, anchorTime, [trade.entryTime, trade.exitTime])
      const chunks = frame.chunks ?? []
      const exactPayloadCached = initialIndexes.length > 0
        && initialIndexes.every((index) => Boolean(readCachedHistoryChunk(chunks[index].file)))
      const startExactLoad = () => {
        if (stillCurrent()) void context.load(initialIndexes, 'initial')
      }
      const deferExactLoad = () => {
        if (stillCurrent()) window.setTimeout(startExactLoad, 120)
      }
      if (!exactPayloadCached) {
        void loadHistoryOverview(frame.overview!, controller.signal)
          .then((candles) => {
            if (!stillCurrent()) return
            if (context.loaded.size) {
              deferExactLoad()
              return
            }
            context.preview = candles
            setDataset({
              key,
              mode,
              status: 'ready',
              candles,
              frame,
              loadedCount: candles.length,
              totalCount: frame.count,
              loadingMore: true,
              error: null,
              approximate: true,
            })
            deferExactLoad()
          })
          .catch((error: unknown) => {
            if (!stillCurrent() || (error instanceof DOMException && error.name === 'AbortError')) return
            deferExactLoad()
          })
        // Let the overview paint before the larger exact chunk is parsed.
        // Starting the second request in the same promise turn would batch the
        // state update and make the fast preview invisible on a busy device.
      } else {
        startExactLoad()
      }
    }

    return () => controller.abort()
  }, [frame, historyIndex?.version, key, mode, timeframe, trade?.baseSymbol, trade?.marketStatus])

  const requestAdjacent = useCallback((direction: 'older' | 'newer') => {
    const context = contextRef.current
    if (!context || context.mode !== 'detail' || context.key !== key || !context.loaded.size) return
    // The context computes the edge when this serialized task actually runs;
    // calculating it at event time can go stale when both edges request.
    void context.loadAdjacent(direction)
  }, [key])

  const retryFailed = useCallback(() => {
    const context = contextRef.current
    if (!context || context.mode !== 'detail' || context.key !== key || (!context.failed.size && !context.minuteError)) return
    void context.retryFailed()
  }, [key])

  const prepareThrough = useCallback(async (from: number, to: number) => {
    const context = contextRef.current
    if (!context || context.key !== key || !context.frame.provider) throw new Error('图表数据尚未就绪')
    if (context.loadReplayMinutes) {
      const interval = context.frame.intervalSeconds!
      const bucket = Math.floor(to / interval) * interval
      // Closed bars already exist in the native history cache. Only the
      // unfinished bucket needs minutes; never expose its future native OHLC.
      const indices = context.frame.chunks!.flatMap((chunk, index) => Date.parse(chunk.end) / 1000 >= Math.floor(from / interval) * interval && Date.parse(chunk.start) / 1000 < bucket ? [index] : [])
      if (indices.some(index => !context.loaded.has(index))) await context.load(indices, 'newer')
      if (indices.some(index => !context.loaded.has(index))) throw new Error('回放历史尚未载入，请重试')
      const ahead = context.frame.chunks!.findIndex((chunk, index) => !context.loaded.has(index) && !context.pending.has(index) && Date.parse(chunk.start) / 1000 >= bucket && Date.parse(chunk.start) / 1000 <= to + 32 * interval)
      if (ahead >= 0) void context.load([ahead], 'newer')
      const rows = await context.loadReplayMinutes(Math.max(bucket, Date.parse(context.frame.start!) / 1000), to)
      if (rows.length) return rows.slice(-1)
      const last = [...context.loaded.values()].flat().find(c => c.time + interval === to)
      if (!last) throw new Error('回放边界行情缺失，请重试')
      return [{ ...last, time: (to - 60) * 1000 }]
    }
    const indices = context.frame.chunks!.flatMap((chunk, index) => Date.parse(chunk.end) / 1000 >= from && Date.parse(chunk.start) / 1000 < to ? [index] : [])
    await context.load(indices, 'newer')
    if (contextRef.current !== context || context.controller.signal.aborted) throw new Error('回放上下文已切换')
    const rows = [...context.loaded.values()].flat().filter(c => c.time >= from && c.time < to).sort((a, b) => a.time - b.time).map(c => ({ ...c, time: c.time * 1000 }))
    requireCoverage(rows, from * 1000, to * 1000)
    return rows
  }, [key])
  const visibleDataset = useMemo(() => {
    if (!replay) return dataset
    if (dataset.key !== key) return { ...emptyDataset, key, mode, frame, status: 'loading' as const }
    // The current partial bucket can arrive before the initial history page.
    // Do not initialize/preserve a viewport around that lone candle; publish
    // the first replay chart only when the initial history load has settled.
    if (dataset.status === 'loading') return { ...dataset, candles: [], loadedCount: 0 }
    try {
      const candles = dataset.error ? [] : projectReplayHistory([...dataset.candles, ...(dataset.replayMinutes ?? [])], timeframe, replay.cutoff, frame?.start ? Date.parse(frame.start) / 1000 : undefined)
      return { ...dataset, candles, loadedCount: candles.length, status: dataset.error ? 'error' as const : dataset.status }
    } catch (error) { return { ...dataset, candles: [], loadedCount: 0, status: 'error' as const, error: (error as Error).message } }
  }, [dataset, key, mode, frame, timeframe, replay?.cutoff])
  return { dataset: visibleDataset, requestAdjacent, retryFailed, prepareThrough }
}

export function chartTradesForSymbol(trades: MvpTrade[], symbol: string) {
  return trades.filter((item) => item.baseSymbol === symbol)
}

export function buildMarkerTargets(
  trades: MvpTrade[],
  candles: Candle[],
  intervalSeconds: number,
  overview: boolean,
  tradeDataset: TradeDataset = 'all',
) {
  const targets: MarkerTarget[] = []
  for (const item of trades) {
    if (item.marketStatus !== 'available') continue
    for (const kind of ['entry', 'exit'] as const) {
      const eventValue = kind === 'entry' ? item.entryTime : item.exitTime
      if (!eventValue) continue
      const eventTime = tradeTimeSeconds(eventValue)
      const index = containingCandleIndex(candles, eventTime, intervalSeconds, overview)
      if (index < 0) continue
      const action = markerAction({ kind, side: item.side })
      targets.push({
        tradeKey: item.canonicalKey,
        displayId: displayTradeId(item, tradeDataset),
        eventTime: eventValue,
        time: candles[index].time,
        kind,
        label: markerActionLabel(action),
        side: item.side,
        action,
      })
    }
  }
  targets.sort((a, b) => a.time - b.time || a.tradeKey.localeCompare(b.tradeKey) || a.kind.localeCompare(b.kind))
  return targets
}

export function landedMarkerTradeCount(targets: Pick<MarkerTarget, 'tradeKey'>[]) {
  return new Set(targets.map((target) => target.tradeKey)).size
}

type DrawingTool = 'horizontal' | 'trend' | 'rectangle' | 'path' | 'text' | 'fib' | 'measure'

type DrawingPoint = {
  time: number
  price: number
}

type DrawingObject = {
  id: string
  type: DrawingTool
  points: DrawingPoint[]
  previewPoint?: DrawingPoint
  text?: string
  levels?: number[]
}

type DrawingDraft = Omit<DrawingObject, 'id'>

type DrawingUndoEntry = {
  before: DrawingObject[]
  after: DrawingObject[]
}

type DrawingToolbarStatus = {
  count: number
  selected: boolean
}

type DrawingEditBaseline = {
  drawingId: string
  levelIndex: number
  before: DrawingObject[]
}

function cloneDrawingObject(drawing: DrawingObject): DrawingObject {
  return {
    ...drawing,
    points: drawing.points.map((point) => ({ ...point })),
    ...(drawing.previewPoint ? { previewPoint: { ...drawing.previewPoint } } : {}),
    ...(drawing.levels ? { levels: [...drawing.levels] } : {}),
  }
}

function cloneDrawingSnapshot(drawings: DrawingObject[]) {
  return drawings.map(cloneDrawingObject)
}

function drawingSnapshotsEqual(left: DrawingObject[], right: DrawingObject[]) {
  return JSON.stringify(left) === JSON.stringify(right)
}

type DrawingScreenPoint = {
  x: number
  y: number
}

type DrawingScreenGeometry = {
  drawing: DrawingObject
  points: Array<DrawingScreenPoint | null>
  segments: Array<[DrawingScreenPoint, DrawingScreenPoint]>
  horizontalY: number | null
  rectangle: { x: number; y: number; width: number; height: number } | null
  textAnchor: DrawingScreenPoint | null
  fibLines: Array<{ value: number; y: number }>
  fibRange: { x1: number; x2: number } | null
}

type DrawingHit = {
  id: string
  pointIndex?: number
}

type DrawingPointerInteraction =
  | { kind: 'draw'; tool: DrawingTool; pointerId: number }
  | { kind: 'drag'; drawingId: string; pointIndex: number; pointerId: number; beforeDrawings: DrawingObject[] }

const DRAWING_BLUE = '#3e93ff'
const DRAWING_FIB_BLACK = '#111111'
const DEFAULT_FIB_LEVELS = [0, 0.236, 0.382, 0.5, 0.618, 0.786, 1]
const DRAWING_TOOL_ITEMS: Array<{ type: DrawingTool; label: string; icon: string }> = [
  { type: 'horizontal', label: '水平线', icon: '—' },
  { type: 'trend', label: '趋势线', icon: '╱' },
  { type: 'rectangle', label: '矩形区域', icon: '▱' },
  { type: 'path', label: '路径', icon: '⌁' },
  { type: 'text', label: 'T 文字标注', icon: 'T' },
  { type: 'fib', label: 'Fib 斐波那契回撤', icon: 'Fib' },
  { type: 'measure', label: '测量尺', icon: '↔' },
]

const DRAWING_TOOL_ORDER: DrawingTool[] = ['horizontal', 'trend', 'path', 'rectangle', 'text', 'fib', 'measure']

function DrawingToolIcon({ type }: { type: DrawingTool }) {
  const svgProps = {
    className: 'drawing-tool-icon',
    viewBox: '0 0 24 24',
    width: 21,
    height: 21,
    fill: 'none',
    stroke: 'currentColor',
    strokeWidth: 1.7,
    strokeLinecap: 'round' as const,
    strokeLinejoin: 'round' as const,
    'aria-hidden': true,
  }
  if (type === 'horizontal') return <svg {...svgProps}><path d="M3 12h18" /></svg>
  if (type === 'trend') return <svg {...svgProps}><path d="M4 18 20 6" /><circle cx="4" cy="18" r="1.6" fill="var(--panel)" /><circle cx="20" cy="6" r="1.6" fill="var(--panel)" /></svg>
  if (type === 'path') return <svg {...svgProps}><path d="M3 17 9 10l5 5 7-9" /><path d="m17 6 4 0 0 4" /></svg>
  if (type === 'rectangle') return <svg {...svgProps}><rect x="5" y="5" width="14" height="14" /><circle cx="5" cy="5" r="1.5" fill="var(--panel)" /><circle cx="19" cy="5" r="1.5" fill="var(--panel)" /><circle cx="5" cy="19" r="1.5" fill="var(--panel)" /><circle cx="19" cy="19" r="1.5" fill="var(--panel)" /></svg>
  if (type === 'text') return <svg {...svgProps}><rect x="4" y="3" width="16" height="14" rx="1.5" /><text x="12" y="13.2" textAnchor="middle" fill="currentColor" stroke="none" fontSize="10" fontWeight="700">T</text><path d="M12 17v4" /><circle cx="12" cy="21" r="1.2" fill="var(--panel)" /></svg>
  if (type === 'fib') return <svg {...svgProps}><path d="M3 6h18M3 12h18M3 18h18" /><path d="M7 4v4M12 10v4M17 16v4" /></svg>
  return <svg {...svgProps}><path d="m4 17 13-13 3 3L7 20l-3-3Z" /><path d="m9 15 2 2M12 12l2 2M15 9l2 2M6.5 17.5l2 2" /></svg>
}

function VolumeIcon() {
  return <svg
    className="drawing-tool-icon"
    viewBox="0 0 24 24"
    width={21}
    height={21}
    fill="none"
    stroke="currentColor"
    strokeWidth={1.7}
    strokeLinecap="round"
    strokeLinejoin="round"
    aria-hidden="true"
  >
    <path d="M4 19v-6h3v6M10.5 19V8h3v11M17 19v-8h3v8" />
    <path d="m4 9 5-4 5 2 6-5" />
  </svg>
}

function DrawingDeleteIcon() {
  return <svg
    className="drawing-tool-icon"
    viewBox="0 0 24 24"
    width={21}
    height={21}
    fill="none"
    stroke="currentColor"
    strokeWidth={1.7}
    strokeLinecap="round"
    strokeLinejoin="round"
    aria-hidden="true"
  >
    <path d="M5 7h14M9 7V4h6v3M7 7l1 13h8l1-13M10 11v5M14 11v5" />
  </svg>
}

function drawingTimeSeconds(value: Time | null) {
  if (value === null) return null
  if (typeof value === 'number') return Math.floor(value)
  if (typeof value === 'string') {
    const parsed = Date.parse(value)
    return Number.isFinite(parsed) ? Math.floor(parsed / 1000) : null
  }
  return Math.floor(Date.UTC(value.year, value.month - 1, value.day) / 1000)
}

function formatFibRatio(value: number) {
  return Number(value.toFixed(3)).toString()
}

function formatDrawingDuration(seconds: number) {
  const totalSeconds = Math.max(0, Math.round(Math.abs(seconds)))
  const days = Math.floor(totalSeconds / 86400)
  const hours = Math.floor((totalSeconds % 86400) / 3600)
  const minutes = Math.floor((totalSeconds % 3600) / 60)
  const parts: string[] = []
  if (days) parts.push(`${days} 天`)
  if (hours) parts.push(`${hours} 小时`)
  if (minutes || parts.length === 0) parts.push(`${minutes} 分钟`)
  return parts.join(' ')
}

function drawingCandleCoordinate(chart: IChartApi, time: number) {
  const timeScale = chart.timeScale()
  const direct = timeScale.timeToCoordinate(time as Time)
  if (direct !== null && Number.isFinite(Number(direct))) return Number(direct)
  return null
}

function drawingKnownCandleCoordinate(chart: IChartApi, time: number) {
  const direct = drawingCandleCoordinate(chart, time)
  if (direct !== null) return direct
  const timeScale = chart.timeScale()
  const logical = timeScale.timeToIndex(time as Time, true)
  if (logical === null) return null
  const coordinate = timeScale.logicalToCoordinate(logical as unknown as Logical)
  return coordinate === null || !Number.isFinite(Number(coordinate)) ? null : Number(coordinate)
}

export function drawingTimeCoordinate(chart: IChartApi, candles: Candle[], time: number) {
  const direct = drawingCandleCoordinate(chart, time)
  if (direct !== null) return direct
  const bracket = drawingTimeBracket(candles, time)
  if (bracket) {
    const from = drawingKnownCandleCoordinate(chart, candles[bracket.from].time)
    const to = drawingKnownCandleCoordinate(chart, candles[bracket.to].time)
    return from === null || to === null ? null : from + (to - from) * bracket.ratio
  }
  if (!candles.length || !Number.isFinite(time)) return null
  const scale = chart.timeScale(), last = candles.length - 1
  const anchor = time < candles[0].time ? 0 : last
  const interval = drawingInterval(candles)
  const logical = scale.timeToIndex(candles[anchor].time as Time, false)
  return logical === null ? null : scale.logicalToCoordinate((Number(logical) + (time - candles[anchor].time) / interval) as Logical)
}

function drawingInterval(candles: Candle[]) {
  // Infer the displayed bar cadence, ignoring occasional missing bars.
  const spans = candles.slice(-20).slice(1).map((c, i) => c.time - candles.slice(-20)[i].time).filter(n => n > 0)
  return spans.length ? Math.min(...spans) : Math.max(60, (candles[0]?.toTime ?? 0) - (candles[0]?.time ?? 0))
}

export function drawingPointerTime(chart: IChartApi, candles: Candle[], x: number) {
  const scale = chart.timeScale(), logical = scale.coordinateToLogical(x)
  if (!candles.length || logical === null) return null
  const last = candles.length - 1
  for (const anchor of [0, last]) {
    const index = scale.timeToIndex(candles[anchor].time as Time, false)
    if (index !== null && (anchor === 0 ? logical < index : logical > index)) {
      return candles[anchor].time + (logical - index) * drawingInterval(candles)
    }
  }
  return drawingTimeSeconds(scale.coordinateToTime(x))
}

function drawingScreenPoint(chart: IChartApi, series: ISeriesApi<'Candlestick'>, point: DrawingPoint, candles: Candle[]) {
  const x = drawingTimeCoordinate(chart, candles, point.time)
  const y = series.priceToCoordinate(point.price)
  if (x === null || y === null) return null
  return { x: Number(x), y: Number(y) }
}

function drawingDistanceToSegment(point: DrawingScreenPoint, start: DrawingScreenPoint, end: DrawingScreenPoint) {
  const dx = end.x - start.x
  const dy = end.y - start.y
  const lengthSquared = dx * dx + dy * dy
  if (!lengthSquared) return Math.hypot(point.x - start.x, point.y - start.y)
  const t = Math.max(0, Math.min(1, ((point.x - start.x) * dx + (point.y - start.y) * dy) / lengthSquared))
  return Math.hypot(point.x - (start.x + t * dx), point.y - (start.y + t * dy))
}

function buildDrawingScreenGeometry(
  drawing: DrawingObject,
  chart: IChartApi,
  series: ISeriesApi<'Candlestick'>,
  candles: Candle[],
): DrawingScreenGeometry {
  const dataPoints = drawing.id === 'draft' && drawing.previewPoint
    ? [...drawing.points, drawing.previewPoint]
    : drawing.points
  const points = dataPoints.map((point) => drawingScreenPoint(chart, series, point, candles))
  const segments: Array<[DrawingScreenPoint, DrawingScreenPoint]> = []
  for (let index = 1; index < points.length; index += 1) {
    const start = points[index - 1]
    const end = points[index]
    if (start && end) segments.push([start, end])
  }
  const horizontalY = drawing.type === 'horizontal'
    ? series.priceToCoordinate(dataPoints[0]?.price ?? 0)
    : null
  const first = points[0]
  const second = points[1]
  const rectangle = drawing.type === 'rectangle' && first && second
    ? {
        x: Math.min(first.x, second.x),
        y: Math.min(first.y, second.y),
        width: Math.abs(first.x - second.x),
        height: Math.abs(first.y - second.y),
      }
    : null
  const textAnchor = drawing.type === 'text' ? first : null
  const fibLines = drawing.type === 'fib' && drawing.levels
    ? drawing.levels.flatMap((value) => {
        const price = (dataPoints[0]?.price ?? 0) + ((dataPoints[1]?.price ?? 0) - (dataPoints[0]?.price ?? 0)) * value
        const y = series.priceToCoordinate(price)
        return y === null ? [] : [{ value, y: Number(y) }]
      })
    : []
  const fibRange = drawing.type === 'fib' && first && second
    ? { x1: Math.min(first.x, second.x), x2: Math.max(first.x, second.x) }
    : null
  return {
    drawing,
    points,
    segments,
    horizontalY: horizontalY === null ? null : Number(horizontalY),
    rectangle,
    textAnchor,
    fibLines,
    fibRange,
  }
}

function findDrawingHit(geometries: DrawingScreenGeometry[], x: number, y: number): DrawingHit | null {
  const point = { x, y }
  for (let geometryIndex = geometries.length - 1; geometryIndex >= 0; geometryIndex -= 1) {
    const geometry = geometries[geometryIndex]
    if (geometry.drawing.id === 'draft') continue
    for (let pointIndex = 0; pointIndex < geometry.points.length; pointIndex += 1) {
      const candidate = geometry.points[pointIndex]
      if (candidate && Math.hypot(candidate.x - x, candidate.y - y) <= 10) return { id: geometry.drawing.id, pointIndex }
    }
    if (geometry.horizontalY !== null && Math.abs(geometry.horizontalY - y) <= 9) return { id: geometry.drawing.id, pointIndex: 0 }
    if (geometry.textAnchor && geometry.drawing.text) {
      const width = Math.max(24, geometry.drawing.text.length * 13)
      if (x >= geometry.textAnchor.x - 6 && x <= geometry.textAnchor.x + width && y >= geometry.textAnchor.y - 19 && y <= geometry.textAnchor.y + 6) {
        return { id: geometry.drawing.id, pointIndex: 0 }
      }
    }
    if (geometry.rectangle) {
      const { x: left, y: top, width, height } = geometry.rectangle
      const right = left + width
      const bottom = top + height
      const nearEdge = Math.min(Math.abs(x - left), Math.abs(x - right), Math.abs(y - top), Math.abs(y - bottom)) <= 9
      if (nearEdge || (x >= left && x <= right && y >= top && y <= bottom)) return { id: geometry.drawing.id }
    }
    if (geometry.fibLines.some((line) => Math.abs(line.y - y) <= 7)) return { id: geometry.drawing.id }
    if (geometry.segments.some(([start, end]) => drawingDistanceToSegment(point, start, end) <= 9)) return { id: geometry.drawing.id }
  }
  return null
}

function drawingArrowPoints(end: DrawingScreenPoint, previous: DrawingScreenPoint) {
  const angle = Math.atan2(end.y - previous.y, end.x - previous.x)
  const length = 10
  const wing = Math.PI / 6
  const first = { x: end.x - length * Math.cos(angle - wing), y: end.y - length * Math.sin(angle - wing) }
  const second = { x: end.x - length * Math.cos(angle + wing), y: end.y - length * Math.sin(angle + wing) }
  return `${end.x},${end.y} ${first.x},${first.y} ${second.x},${second.y}`
}

function drawingMeasureLabel(drawing: DrawingObject) {
  const start = drawing.points[0]
  const end = drawing.points[1]
  if (!start || !end || start.price === 0) return ''
  const delta = end.price - start.price
  const percent = end.price / start.price - 1
  return `Δ ${formatPrice(delta)} · ${formatPercent(percent)} · ${formatDrawingDuration(Math.abs(end.time - start.time))}`
}

function countDrawingCandles(candles: Candle[], startTime: number, endTime: number) {
  const from = Math.min(startTime, endTime)
  const to = Math.max(startTime, endTime)
  return candles.reduce((count, candle) => count + (candle.time >= from && candle.time <= to ? 1 : 0), 0)
}

function drawingMeasureDetails(drawing: DrawingObject, candles: Candle[]) {
  const points = drawing.id === 'draft' && drawing.previewPoint
    ? [...drawing.points, drawing.previewPoint]
    : drawing.points
  const start = points[0]
  const end = points[1]
  if (!start || !end || start.price === 0) return null
  const delta = end.price - start.price
  const percent = end.price / start.price - 1
  const candleCount = countDrawingCandles(candles, start.time, end.time)
  return {
    delta,
    percent,
    candleCount,
    duration: formatDrawingDuration(end.time - start.time),
    summary: `${formatPrice(delta)} (${formatPercent(percent)}) · ${candleCount} 根K线 · ${formatDrawingDuration(end.time - start.time)}`,
  }
}

type DrawingPrimitiveTarget = Parameters<IPrimitivePaneRenderer['draw']>[0]
type DrawingPrimitiveAttachedParameter = Parameters<NonNullable<ISeriesPrimitive<Time>['attached']>>[0]

type DrawingPrimitiveSnapshot = {
  drawings: DrawingObject[]
  drawingDraft: DrawingDraft | null
  candles: Candle[]
}

function drawCanvasSegment(
  context: CanvasRenderingContext2D,
  start: DrawingScreenPoint,
  end: DrawingScreenPoint,
  color: string,
  opacity: number,
) {
  context.save()
  context.globalAlpha = opacity
  context.strokeStyle = color
  context.lineWidth = 2
  context.lineCap = 'butt'
  context.lineJoin = 'miter'
  context.beginPath()
  context.moveTo(start.x, start.y)
  context.lineTo(end.x, end.y)
  context.stroke()
  context.restore()
}

function drawCanvasArrow(
  context: CanvasRenderingContext2D,
  end: DrawingScreenPoint,
  previous: DrawingScreenPoint,
  color: string,
  opacity: number,
) {
  const angle = Math.atan2(end.y - previous.y, end.x - previous.x)
  const length = 10
  const wing = Math.PI / 6
  const first = { x: end.x - length * Math.cos(angle - wing), y: end.y - length * Math.sin(angle - wing) }
  const second = { x: end.x - length * Math.cos(angle + wing), y: end.y - length * Math.sin(angle + wing) }
  context.save()
  context.globalAlpha = opacity
  context.fillStyle = color
  context.beginPath()
  context.moveTo(end.x, end.y)
  context.lineTo(first.x, first.y)
  context.lineTo(second.x, second.y)
  context.closePath()
  context.fill()
  context.restore()
}

function drawCanvasRoundedRect(context: CanvasRenderingContext2D, x: number, y: number, width: number, height: number, radius: number) {
  const r = Math.min(radius, Math.max(0, width / 2), Math.max(0, height / 2))
  context.beginPath()
  context.moveTo(x + r, y)
  context.lineTo(x + width - r, y)
  context.arcTo(x + width, y, x + width, y + r, r)
  context.lineTo(x + width, y + height - r)
  context.arcTo(x + width, y + height, x + width - r, y + height, r)
  context.lineTo(x + r, y + height)
  context.arcTo(x, y + height, x, y + height - r, r)
  context.lineTo(x, y + r)
  context.arcTo(x, y, x + r, y, r)
  context.closePath()
}

function drawCanvasText(context: CanvasRenderingContext2D, text: string, x: number, y: number, color: string, font: string, opacity = 1) {
  context.save()
  context.globalAlpha = opacity
  context.fillStyle = color
  context.font = font
  context.textBaseline = 'alphabetic'
  context.fillText(text, x, y)
  context.restore()
}

function renderDrawingGeometryToCanvas(
  context: CanvasRenderingContext2D,
  geometry: DrawingScreenGeometry,
  plotWidth: number,
  chartHeight: number,
  candles: Candle[],
) {
  const drawing = geometry.drawing
  const color = drawing.type === 'fib' ? DRAWING_FIB_BLACK : DRAWING_BLUE
  const opacity = drawing.id === 'draft' ? 0.58 : 0.92
  const first = geometry.points[0]
  const last = geometry.points[geometry.points.length - 1]
  const previous = geometry.points[geometry.points.length - 2]

  if (drawing.type === 'horizontal' && geometry.horizontalY !== null) {
    drawCanvasSegment(context, { x: 0, y: geometry.horizontalY }, { x: plotWidth, y: geometry.horizontalY }, color, opacity)
    return
  }
  if (drawing.type === 'rectangle' && geometry.rectangle) {
    const { x, y, width, height } = geometry.rectangle
    context.save()
    context.globalAlpha = 0.1
    context.fillStyle = DRAWING_BLUE
    context.fillRect(x, y, width, height)
    context.globalAlpha = opacity
    context.strokeStyle = color
    context.lineWidth = 2
    context.strokeRect(x, y, width, height)
    context.restore()
    return
  }
  if (drawing.type === 'fib') {
    for (const line of geometry.fibLines) {
      if (geometry.fibRange) {
        drawCanvasSegment(context, { x: geometry.fibRange.x1, y: line.y }, { x: geometry.fibRange.x2, y: line.y }, color, opacity)
        drawCanvasText(context, formatFibRatio(line.value), geometry.fibRange.x1 + 6, line.y - 4, color, '600 11px sans-serif', opacity)
      }
    }
    return
  }
  if (drawing.type === 'text' && geometry.textAnchor && drawing.text) {
    drawCanvasText(context, drawing.text, geometry.textAnchor.x, geometry.textAnchor.y, color, '650 13px sans-serif', opacity)
    return
  }
  if (drawing.type === 'path') {
    const points = geometry.points.filter((point): point is DrawingScreenPoint => point !== null)
    for (let index = 1; index < points.length; index += 1) {
      drawCanvasSegment(context, points[index - 1], points[index], color, opacity)
    }
    if (drawing.id !== 'draft' && last && previous) drawCanvasArrow(context, last, previous, color, opacity)
    return
  }
  if (drawing.type === 'measure' && first && last) {
    const measure = drawingMeasureDetails(drawing, candles)
    if (!measure) return
    const left = Math.min(first.x, last.x)
    const right = Math.max(first.x, last.x)
    const top = Math.min(first.y, last.y)
    const bottom = Math.max(first.y, last.y)
    const middleX = (left + right) / 2
    const middleY = (top + bottom) / 2
    const measureColor = measure.delta >= 0 ? '#12a780' : '#ef6674'
    const maxBoxWidth = Math.max(170, plotWidth - 12)
    const boxWidth = Math.min(286, maxBoxWidth)
    const boxX = Math.max(6, Math.min(Math.max(6, plotWidth - boxWidth - 6), middleX - boxWidth / 2))
    const belowY = bottom + 12
    const boxY = belowY + 48 <= chartHeight ? belowY : Math.max(8, top - 60)
    const [headline, ...detailParts] = measure.summary.split(' · ')
    const details = detailParts.join(' · ')

    context.save()
    context.fillStyle = measureColor
    context.globalAlpha = drawing.id === 'draft' ? 0.08 : 0.12
    context.fillRect(left, top, right - left, bottom - top)
    context.restore()
    drawCanvasSegment(context, { x: left, y: top }, { x: right, y: top }, measureColor, opacity)
    drawCanvasSegment(context, { x: left, y: bottom }, { x: right, y: bottom }, measureColor, opacity)
    drawCanvasSegment(context, { x: left, y: top }, { x: left, y: bottom }, measureColor, opacity)
    drawCanvasSegment(context, { x: right, y: top }, { x: right, y: bottom }, measureColor, opacity)
    drawCanvasSegment(context, { x: left, y: middleY }, { x: right, y: middleY }, measureColor, 0.72)
    drawCanvasSegment(context, { x: middleX, y: top }, { x: middleX, y: bottom }, measureColor, 0.72)
    drawCanvasArrow(context, { x: right, y: middleY }, { x: right - 8, y: middleY }, measureColor, opacity)
    drawCanvasArrow(context, { x: middleX, y: bottom }, { x: middleX, y: bottom - 8 }, measureColor, opacity)
    context.save()
    context.fillStyle = measureColor
    context.globalAlpha = drawing.id === 'draft' ? 0.76 : 0.94
    drawCanvasRoundedRect(context, boxX, boxY, boxWidth, 48, 6)
    context.fill()
    context.restore()
    drawCanvasText(context, headline, boxX + 10, boxY + 19, '#ffffff', '700 12px sans-serif')
    drawCanvasText(context, details, boxX + 10, boxY + 37, '#ffffff', '650 11px sans-serif')
    return
  }
  if (drawing.type === 'trend' && first && last) {
    drawCanvasSegment(context, first, last, color, opacity)
  }
}

class DrawingPrimitiveView implements IPanePrimitivePaneView {
  constructor(private readonly drawingRenderer: IPrimitivePaneRenderer) {}

  renderer() {
    return this.drawingRenderer
  }

  zOrder() {
    return 'top' as const
  }
}

class DrawingPrimitive implements ISeriesPrimitive<Time> {
  private chart: IChartApi | null = null
  private series: ISeriesApi<'Candlestick'> | null = null
  private requestUpdateCallback: (() => void) | null = null
  private readonly drawingView: DrawingPrimitiveView

  constructor(
    private readonly readSnapshot: () => DrawingPrimitiveSnapshot,
    private readonly publishGeometry: (geometries: DrawingScreenGeometry[]) => void,
  ) {
    this.drawingView = new DrawingPrimitiveView({
      draw: (target) => this.draw(target),
    })
  }

  attached(param: DrawingPrimitiveAttachedParameter) {
    this.chart = param.chart as IChartApi
    this.series = param.series as ISeriesApi<'Candlestick'>
    this.requestUpdateCallback = param.requestUpdate
    this.requestUpdate()
  }

  detached() {
    this.chart = null
    this.series = null
    this.requestUpdateCallback = null
    this.publishGeometry([])
  }

  paneViews() {
    return [this.drawingView]
  }

  updateAllViews() {
    // Coordinates are read during draw(), after Lightweight Charts has applied
    // the current scroll/scale transform. No React state is needed here.
  }

  requestUpdate() {
    this.requestUpdateCallback?.()
  }

  private draw(target: DrawingPrimitiveTarget) {
    const chart = this.chart
    const series = this.series
    if (!chart || !series) {
      this.publishGeometry([])
      return
    }
    const snapshot = this.readSnapshot()
    const visibleDrawings = [...snapshot.drawings]
    if (snapshot.drawingDraft) visibleDrawings.push({ id: 'draft', ...snapshot.drawingDraft })
    const geometries = visibleDrawings.map((drawing) => buildDrawingScreenGeometry(drawing, chart, series, snapshot.candles))
    this.publishGeometry(geometries)
    target.useMediaCoordinateSpace(({ context, mediaSize }) => {
      const plotWidth = Math.min(mediaSize.width, chart.timeScale().width())
      for (const geometry of geometries) renderDrawingGeometryToCanvas(context, geometry, plotWidth, mediaSize.height, snapshot.candles)
    })
  }
}

type MarkerHighlightPrimitiveSnapshot = {
  groups: MarkerGroup[]
  candles: Candle[]
  highlightedTradeKey: TradeKey | null
  selectedGroupKey: string | null
}

type MarkerHighlightPrimitiveAttachedParameter = Parameters<NonNullable<ISeriesPrimitive<Time>['attached']>>[0]

function markerCeiledOdd(value: number) {
  const ceiled = Math.ceil(value)
  return ceiled % 2 === 0 ? ceiled - 1 : ceiled
}

function markerCeiledEven(value: number) {
  const ceiled = Math.ceil(value)
  return ceiled % 2 !== 0 ? ceiled - 1 : ceiled
}

function markerShapeSize(originalSize: number, coefficient: number) {
  const result = Math.min(Math.max(originalSize, 12), 30) * coefficient
  return markerCeiledOdd(result)
}

function markerShapeHeight(barSpacing: number) {
  return markerCeiledEven(markerShapeSize(barSpacing, 1))
}

function markerShapeMargin(barSpacing: number) {
  return Math.max(markerShapeSize(barSpacing, 0.1), 3)
}

function markerCandleAt(candles: Candle[], time: number) {
  const index = lowerBound(candles, time)
  if (index < candles.length && candles[index].time === time) return candles[index]
  return null
}

function drawMarkerArrowOutline(
  context: CanvasRenderingContext2D,
  up: boolean,
  x: number,
  y: number,
  itemSize: number,
  horizontalPixelRatio: number,
  verticalPixelRatio: number,
) {
  const arrowSize = markerShapeSize(itemSize, 1)
  const halfArrowSize = ((arrowSize - 1) / 2) * horizontalPixelRatio
  const baseSize = markerCeiledOdd(itemSize / 2)
  const halfBaseSize = ((baseSize - 1) / 2) * horizontalPixelRatio
  const centerX = Math.round(x * horizontalPixelRatio) + (Math.max(1, Math.floor(horizontalPixelRatio)) % 2) / 2
  const centerY = y * verticalPixelRatio
  context.beginPath()
  if (up) {
    context.moveTo(centerX - halfArrowSize, centerY)
    context.lineTo(centerX, centerY - halfArrowSize)
    context.lineTo(centerX + halfArrowSize, centerY)
    context.lineTo(centerX + halfBaseSize, centerY)
    context.lineTo(centerX + halfBaseSize, centerY + halfArrowSize)
    context.lineTo(centerX - halfBaseSize, centerY + halfArrowSize)
    context.lineTo(centerX - halfBaseSize, centerY)
  } else {
    context.moveTo(centerX - halfArrowSize, centerY)
    context.lineTo(centerX, centerY + halfArrowSize)
    context.lineTo(centerX + halfArrowSize, centerY)
    context.lineTo(centerX + halfBaseSize, centerY)
    context.lineTo(centerX + halfBaseSize, centerY - halfArrowSize)
    context.lineTo(centerX - halfBaseSize, centerY - halfArrowSize)
    context.lineTo(centerX - halfBaseSize, centerY)
  }
  context.closePath()
  context.stroke()
}

function drawMarkerCircleOutline(
  context: CanvasRenderingContext2D,
  x: number,
  y: number,
  itemSize: number,
  horizontalPixelRatio: number,
  verticalPixelRatio: number,
) {
  const circleSize = markerShapeSize(itemSize, 0.8)
  const halfSize = (circleSize - 1) / 2
  const centerX = Math.round(x * horizontalPixelRatio) + (Math.max(1, Math.floor(horizontalPixelRatio)) % 2) / 2
  const centerY = y * verticalPixelRatio
  context.beginPath()
  context.arc(centerX, centerY, halfSize * horizontalPixelRatio + 1.15 * horizontalPixelRatio, 0, 2 * Math.PI)
  context.stroke()
}

class MarkerHighlightPrimitive implements ISeriesPrimitive<Time> {
  private chart: IChartApi | null = null
  private series: ISeriesApi<'Candlestick'> | null = null
  private requestUpdateCallback: (() => void) | null = null
  private readonly view: IPanePrimitivePaneView

  constructor(private readonly readSnapshot: () => MarkerHighlightPrimitiveSnapshot) {
    this.view = {
      renderer: () => ({ draw: (target) => this.draw(target) }),
      zOrder: () => 'top',
    }
  }

  attached(param: MarkerHighlightPrimitiveAttachedParameter) {
    this.chart = param.chart as IChartApi
    this.series = param.series as ISeriesApi<'Candlestick'>
    this.requestUpdateCallback = param.requestUpdate
    this.requestUpdate()
  }

  detached() {
    this.chart = null
    this.series = null
    this.requestUpdateCallback = null
  }

  paneViews() {
    return [this.view]
  }

  updateAllViews() {
    // The current marker coordinates are calculated directly in draw().
  }

  requestUpdate() {
    this.requestUpdateCallback?.()
  }

  private draw(target: DrawingPrimitiveTarget) {
    const chart = this.chart
    const series = this.series
    const snapshot = this.readSnapshot()
    if (!chart || !series || (!snapshot.highlightedTradeKey && !snapshot.selectedGroupKey)) return

    const targetGroups = new Set(snapshot.groups.filter((group) => markerGroupIsSelected(
      group,
      snapshot.highlightedTradeKey,
      snapshot.selectedGroupKey,
    )))
    if (!targetGroups.size) return

    const timeScale = chart.timeScale()
    const barSpacing = timeScale.options().barSpacing
    const shapeHeight = markerShapeHeight(barSpacing)
    const shapeMargin = markerShapeMargin(barSpacing)
    const textHeight = 12
    const invertScale = series.priceScale().options().invertScale
    let activeTime: number | null = null
    let aboveOffset = shapeMargin
    let belowOffset = shapeMargin

    target.useBitmapCoordinateSpace(({ context, horizontalPixelRatio, verticalPixelRatio }) => {
      context.save()
      context.strokeStyle = MARKER_HIGHLIGHT_YELLOW
      context.lineWidth = Math.max(1, horizontalPixelRatio)
      context.lineJoin = 'miter'
      context.lineCap = 'butt'

      for (const group of snapshot.groups) {
        if (group.time !== activeTime) {
          activeTime = group.time
          aboveOffset = shapeMargin
          belowOffset = shapeMargin
        }
        const candle = markerCandleAt(snapshot.candles, group.time)
        const logical = timeScale.timeToIndex(group.time as Time, true)
        if (!candle || logical === null) continue
        const x = timeScale.logicalToCoordinate(logical as unknown as Logical)
        if (x === null) continue
        const price = group.position === 'aboveBar'
          ? (invertScale ? candle.low : candle.high)
          : (invertScale ? candle.high : candle.low)
        const priceY = series.priceToCoordinate(price)
        if (priceY === null) continue
        const multiplier = group.members.length > 1 ? 1.1 : 1
        const itemSize = shapeHeight * multiplier
        const halfSize = itemSize / 2
        const offset = group.position === 'aboveBar' ? aboveOffset : belowOffset
        const centerY = group.position === 'aboveBar'
          ? Number(priceY) - halfSize - offset
          : Number(priceY) + halfSize + offset

        if (targetGroups.has(group)) {
          if (group.members[0].kind === 'entry') {
            drawMarkerArrowOutline(
              context,
              group.members[0].action === 'openLong',
              Number(x),
              centerY,
              itemSize,
              horizontalPixelRatio,
              verticalPixelRatio,
            )
          } else {
            drawMarkerCircleOutline(context, Number(x), centerY, itemSize, horizontalPixelRatio, verticalPixelRatio)
          }
        }

        if (group.position === 'aboveBar') {
          aboveOffset += textHeight * 1.2 + itemSize + shapeMargin
        } else {
          belowOffset += textHeight * 1.2 + itemSize + shapeMargin
        }
      }
      context.restore()
    })
  }
}

function ChartPanel({
  panel,
  isActive,
  onActivate,
  keyboardPanelRef,
  dateDialogOpen,
  trade,
  symbols,
  onSelectSymbol,
  timeframe,
  theme,
  dataset,
  drawingStoreKey,
  storedDrawings,
  onDrawingsChange,
  markerTargets,
  focusAnchor,
  jumpRequest,
  jumpDateError,
  onJumpHandled,
  onClearJumpMarker,
  selectedTradeKey,
  selectedGroupKey,
  highlightedTradeKey,
  allMarkersMode,
  onSelectTrade,
  onSelectGroup,
  onNeedAdjacent,
  onViewportCenter,
  onRetry,
  syncCrosshairTime,
  syncCrosshairSource,
  syncVisibleRange,
  syncTimeRequest,
  onCrosshairMove,
  onVisibleRangeChange,
  onTimeSelect,
  onSyncActionsReady,
  showDrawingToolbar,
  volumeVisible,
  onVolumeVisibleChange,
  volumeToolbarVisible,
  onVolumeToolbarVisibleChange,
  drawingDeleteRequest,
  drawingToolbarStatus,
  onDrawingDeleteRequest,
  onDrawingToolbarStatusChange,
  sharedDrawingTool,
  onDrawingToolChange,
  replayCutoff,
  onReplaySelect,
  onCancelReplaySelect,
  onSearchSymbol,
  replayTickSize,
  replayPaper,
  replayTradingReady,
  onReplayProtectionEdit,
}: {
  panel: DateJumpPanel
  isActive: boolean
  onActivate: (panel: DateJumpPanel) => void
  keyboardPanelRef: { current: DateJumpPanel }
  dateDialogOpen: boolean
  trade: Pick<MvpTrade, 'baseSymbol'>
  symbols: string[]
  onSelectSymbol: (symbol: string) => void
  timeframe: Timeframe
  theme: Theme
  dataset: HistoryDataset
  drawingStoreKey: string
  storedDrawings: DrawingObject[]
  onDrawingsChange: (key: string, drawings: DrawingObject[]) => void
  markerTargets: MarkerTarget[]
  focusAnchor: number
  jumpRequest?: DateJumpRequest | null
  jumpDateError?: string | null
  onJumpHandled?: (panel: DateJumpPanel, id: number, resolvedTime: number) => void
  onClearJumpMarker?: () => void
  selectedTradeKey: TradeKey | null
  selectedGroupKey: string | null
  highlightedTradeKey: TradeKey | null
  allMarkersMode: boolean
  onSelectTrade: (key: TradeKey) => void
  onSelectGroup: (group: MarkerGroup) => void
  onNeedAdjacent: (direction: 'older' | 'newer') => void
  onViewportCenter: (time: number) => void
  onRetry: () => void
  syncCrosshairTime: number | null
  syncCrosshairSource: DateJumpPanel | null
  syncVisibleRange: SyncVisibleRange | null
  syncTimeRequest: SyncTimeRequest | null
  onCrosshairMove: (panel: DateJumpPanel, time: number | null) => void
  onVisibleRangeChange: (panel: DateJumpPanel, range: SyncVisibleRange) => void
  onTimeSelect: (panel: DateJumpPanel, time: number) => void
  onSyncActionsReady?: (panel: DateJumpPanel, actions: ChartSyncActions) => (() => void) | void
  showDrawingToolbar: boolean
  volumeVisible?: boolean
  onVolumeVisibleChange?: (visible: boolean) => void
  volumeToolbarVisible?: boolean
  onVolumeToolbarVisibleChange?: (visible: boolean) => void
  drawingDeleteRequest?: number
  drawingToolbarStatus?: DrawingToolbarStatus
  onDrawingDeleteRequest?: () => void
  onDrawingToolbarStatusChange?: (panel: DateJumpPanel, status: DrawingToolbarStatus) => void
  sharedDrawingTool?: DrawingTool | null
  onDrawingToolChange?: (tool: DrawingTool | null) => void
  replayCutoff?: number
  onReplaySelect?: (time: number) => void
  onCancelReplaySelect?: () => void
  onSearchSymbol?: () => void
  replayTickSize?: number
  replayPaper?: PaperTrading
  replayTradingReady?: boolean
  onReplayProtectionEdit?: () => void
}) {
  const replaySelectRef = useRef(onReplaySelect)
  replaySelectRef.current = onReplaySelect
  const chartInstance = useRef(`chart-${Math.random().toString(36).slice(2)}`)
  const containerRef = useRef<HTMLDivElement>(null)
  const drawingToolbarRef = useRef<HTMLDivElement>(null)
  const drawingToolbarHandleRef = useRef<HTMLButtonElement>(null)
  const chartRef = useRef<IChartApi | null>(null)
  const seriesRef = useRef<ISeriesApi<'Candlestick'> | null>(null)
  const volumeSeriesRef = useRef<ISeriesApi<'Histogram'> | null>(null)
  const markersRef = useRef<ISeriesMarkersPluginApi<Time> | null>(null)
  const markerHighlightPrimitiveRef = useRef<MarkerHighlightPrimitive | null>(null)
  const markerGroups = useMemo(() => aggregateMarkerTargets(markerTargets), [markerTargets])
  const markerGroupsRef = useRef(markerGroups)
  const highlightedTradeKeyRef = useRef(highlightedTradeKey)
  const selectedGroupKeyRef = useRef(selectedGroupKey)
  const dataKeyRef = useRef('')
  const dataApproximateRef = useRef<boolean | undefined>(undefined)
  const datasetRef = useRef(dataset)
  const selectTradeRef = useRef(onSelectTrade)
  const selectGroupRef = useRef(onSelectGroup)
  const adjacentRef = useRef(onNeedAdjacent)
  const viewportRef = useRef(onViewportCenter)
  const activatePanelRef = useRef(onActivate)
  const crosshairRef = useRef(onCrosshairMove)
  const visibleRangeRef = useRef(onVisibleRangeChange)
  const timeSelectRef = useRef(onTimeSelect)
  const rangeBusyRef = useRef(false)
  const crosshairSyncApplyingRef = useRef(false)
  const crosshairTimeRef = useRef<number | null>(syncCrosshairTime)
  const rangeSyncApplyingRef = useRef(false)
  const timeSyncApplyingRef = useRef(false)
  const crosshairSyncReleaseFrameRef = useRef<number | null>(null)
  const rangeSyncReleaseFrameRef = useRef<number | null>(null)
  const jumpRequestRef = useRef(jumpRequest)
  const dateDialogOpenRef = useRef(dateDialogOpen)
  const keyboardDirectionRef = useRef<ChartMoveDirection | null>(null)
  const keyboardDelayRef = useRef<number | null>(null)
  const keyboardRepeatRef = useRef<number | null>(null)
  const moveByKeyboardRef = useRef<(direction: ChartMoveDirection) => boolean>(() => false)
  const chartContextRef = useRef({ symbol: trade.baseSymbol, timeframe })
  const jumpLocatorRef = useRef<HTMLDivElement>(null)
  const jumpLocatorLabelRef = useRef<HTMLDivElement>(null)
  const jumpLocatorFrameRef = useRef<number | null>(null)
  const [drawings, setDrawings] = useState<DrawingObject[]>(() => storedDrawings)
  const [localShowVolume, setLocalShowVolume] = useState(false)
  const volumeScaleModeRef = useRef<'auto' | 'manual'>('auto')
  const [volumeScaleMode, setVolumeScaleMode] = useState<'auto' | 'manual'>('auto')
  const [volumeBarCount, setVolumeBarCount] = useState(0)
  const [chartRenderError, setChartRenderError] = useState<string | null>(null)
  const [volumeRenderError, setVolumeRenderError] = useState<string | null>(null)
  const volumeAxisPointerRef = useRef<{ pointerId: number; startX: number; startY: number } | null>(null)
  const [localDrawingTool, setLocalDrawingTool] = useState<DrawingTool | null>(null)
  const [selectedDrawingId, setSelectedDrawingId] = useState<string | null>(null)
  const [drawingDraft, setDrawingDraft] = useState<DrawingDraft | null>(null)
  const [drawingRevision, setDrawingRevision] = useState(0)
  const [chartSize, setChartSize] = useState({ width: 0, height: 0 })
  const [drawingToolbarPosition, setDrawingToolbarPosition] = useState({ left: 8, top: 50 })
  const [drawingToolbarDragging, setDrawingToolbarDragging] = useState(false)
  const [textEditor, setTextEditor] = useState<{ drawingId: string | null; point: DrawingPoint; x: number; y: number; value: string } | null>(null)
  const drawingsRef = useRef(drawings)
  const showVolume = volumeVisible ?? localShowVolume
  const toolbarShowVolume = volumeToolbarVisible ?? showVolume
  const drawingTool = sharedDrawingTool !== undefined ? sharedDrawingTool : localDrawingTool
  const drawingToolRef = useRef(drawingTool)
  const drawingDraftRef = useRef(drawingDraft)
  const selectedDrawingIdRef = useRef(selectedDrawingId)
  const textEditorRef = useRef(textEditor)
  const drawingGeometryRef = useRef<DrawingScreenGeometry[]>([])
  const drawingPrimitiveRef = useRef<DrawingPrimitive | null>(null)
  const drawingInteractionRef = useRef<DrawingPointerInteraction | null>(null)
  const drawingIdRef = useRef(0)
  const drawingUndoRef = useRef<DrawingUndoEntry[]>([])
  const drawingRedoRef = useRef<DrawingUndoEntry[]>([])
  const fibEditBaselineRef = useRef<DrawingEditBaseline | null>(null)
  const textInputRef = useRef<HTMLInputElement>(null)
  const drawingsChangeRef = useRef(onDrawingsChange)
  const drawingToolbarDragRef = useRef<{ pointerId: number; offsetX: number; offsetY: number } | null>(null)
  const drawingDeleteRequestRef = useRef(drawingDeleteRequest)

  datasetRef.current = dataset
  selectTradeRef.current = onSelectTrade
  selectGroupRef.current = onSelectGroup
  adjacentRef.current = onNeedAdjacent
  viewportRef.current = onViewportCenter
  activatePanelRef.current = onActivate
  crosshairRef.current = onCrosshairMove
  visibleRangeRef.current = onVisibleRangeChange
  timeSelectRef.current = onTimeSelect
  markerGroupsRef.current = markerGroups
  highlightedTradeKeyRef.current = highlightedTradeKey
  selectedGroupKeyRef.current = selectedGroupKey
  drawingsRef.current = drawings
  drawingToolRef.current = drawingTool
  drawingDraftRef.current = drawingDraft
  selectedDrawingIdRef.current = selectedDrawingId
  textEditorRef.current = textEditor
  drawingsChangeRef.current = onDrawingsChange
  jumpRequestRef.current = jumpRequest
  dateDialogOpenRef.current = dateDialogOpen
  chartContextRef.current = { symbol: trade.baseSymbol, timeframe }

  function setVolumeScaleModeValue(next: 'auto' | 'manual') {
    if (volumeScaleModeRef.current === next) return
    volumeScaleModeRef.current = next
    setVolumeScaleMode(next)
  }

  function isPaneAtClientY(paneIndex: number, clientY: number) {
    const element = chartRef.current?.panes()[paneIndex]?.getHTMLElement()
    if (!element) return false
    const bounds = element.getBoundingClientRect()
    return clientY >= bounds.top && clientY <= bounds.bottom
  }

  function isVolumePriceAxisPoint(clientX: number, clientY: number) {
    const chart = chartRef.current
    const container = containerRef.current
    const volumeSeries = volumeSeriesRef.current
    const volumeElement = chart?.panes()[1]?.getHTMLElement()
    if (!chart || !container || !volumeSeries || !volumeElement) return false
    const paneBounds = volumeElement.getBoundingClientRect()
    const containerBounds = container.getBoundingClientRect()
    const scaleWidth = Math.max(volumeSeries.priceScale().width(), chart.priceScale('right').width())
    if (!scaleWidth) return false
    const axisRight = containerBounds.right
    const axisLeft = axisRight - scaleWidth
    return clientY >= paneBounds.top
      && clientY <= paneBounds.bottom
      && clientX >= axisLeft
      && clientX <= axisRight
  }

  function scheduleCrosshairSyncRelease() {
    if (crosshairSyncReleaseFrameRef.current !== null) {
      window.cancelAnimationFrame(crosshairSyncReleaseFrameRef.current)
    }
    crosshairSyncReleaseFrameRef.current = window.requestAnimationFrame(() => {
      crosshairSyncReleaseFrameRef.current = null
      crosshairSyncApplyingRef.current = false
    })
  }

  function scheduleRangeSyncRelease() {
    if (rangeSyncReleaseFrameRef.current !== null) {
      window.cancelAnimationFrame(rangeSyncReleaseFrameRef.current)
    }
    rangeSyncReleaseFrameRef.current = window.requestAnimationFrame(() => {
      rangeSyncReleaseFrameRef.current = null
      rangeSyncApplyingRef.current = false
    })
  }

  function applyCrosshairSyncTime(time: number | null) {
    crosshairTimeRef.current = time
    const container = containerRef.current
    if (container) {
      if (time === null) {
        delete container.dataset.crosshairRequestedTime
        delete container.dataset.crosshairResolvedTime
      } else {
        container.dataset.crosshairRequestedTime = String(time)
      }
    }
    const chart = chartRef.current
    const series = seriesRef.current
    const current = datasetRef.current
    if (!chart || !series || current.status !== 'ready' || !current.candles.length) return
    const candle = time === null
      ? null
      : current.candles[nearestCandleIndex(current.candles, time)] ?? null
    crosshairSyncApplyingRef.current = true
    try {
      if (candle && time !== null) {
        if (container) container.dataset.crosshairResolvedTime = String(candle.time)
        chart.setCrosshairPosition(
          (candle.high + candle.low) / 2,
          // The target timeframe may not contain the source timestamp (for
          // example a 5-minute pointer over a 1-hour chart). Use the real
          // nearest candle time so the label and vertical line describe the
          // same resolved bar instead of an interpolated time.
          candle.time as Time,
          series,
        )
      } else {
        if (container) delete container.dataset.crosshairResolvedTime
        chart.clearCrosshairPosition()
      }
    } catch {
      crosshairSyncApplyingRef.current = false
      return
    }
    scheduleCrosshairSyncRelease()
  }

  function chartVisibleTimeRange(): SyncVisibleRange | null {
    const chart = chartRef.current, current = datasetRef.current
    if (!chart) return null
    if (current.frame?.provider && current.frame.intervalSeconds && current.candles.length) {
      const logical = chart.timeScale().getVisibleLogicalRange()
      if (!logical) return null
      return { from: replayTimeAtLogical(current.candles, logical.from, current.frame.intervalSeconds), to: replayTimeAtLogical(current.candles, logical.to, current.frame.intervalSeconds) }
    }
    const range = chart.timeScale().getVisibleRange()
    return range && typeof range.from === 'number' && typeof range.to === 'number' ? { from: range.from, to: range.to } : null
  }

  function applyVisibleRangeSync(nextRange: SyncVisibleRange) {
    const chart = chartRef.current
    const current = datasetRef.current
    const candles = current.candles
    if (!chart || current.status !== 'ready' || candles.length < 2) return
    const from = Number(nextRange.from)
    const to = Number(nextRange.to)
    const first = Number(candles[0].time)
    const last = Number(candles[candles.length - 1].time)
    if (current.frame?.provider && Number.isFinite(from) && from < first) adjacentRef.current('older')
    if (current.frame?.provider && current.frame.intervalSeconds && [from, to].every(Number.isFinite) && from < to) {
      if (sameSyncVisibleRange(chartVisibleTimeRange(), nextRange)) return
      rangeSyncApplyingRef.current = true
      try { chart.timeScale().setVisibleLogicalRange({ from: replayLogicalAtTime(candles, from, current.frame.intervalSeconds), to: replayLogicalAtTime(candles, to, current.frame.intervalSeconds) }) }
      finally { scheduleRangeSyncRelease() }
      return
    }
    if (![from, to, first, last].every(Number.isFinite) || from >= to || first >= last || to < first || from > last) return
    const targetRange = {
      from: Math.max(from, first),
      to: Math.min(to, last),
    }
    if (targetRange.from >= targetRange.to) return
    const visibleRange = chart.timeScale().getVisibleRange()
    const currentRange = visibleRange
      && typeof visibleRange.from === 'number'
      && typeof visibleRange.to === 'number'
      ? { from: visibleRange.from, to: visibleRange.to }
      : null
    if (sameSyncVisibleRange(currentRange, nextRange)) return
    rangeSyncApplyingRef.current = true
    try {
      chart.timeScale().setVisibleRange({
        from: targetRange.from as Time,
        to: targetRange.to as Time,
      })
    } catch {
      rangeSyncApplyingRef.current = false
      return
    }
    scheduleRangeSyncRelease()
  }

  function updateDrawingTool(next: DrawingTool | null) {
    if (onDrawingToolChange) onDrawingToolChange(next)
    else setLocalDrawingTool(next)
  }

  function updateJumpLocatorPosition() {
    const locator = jumpLocatorRef.current
    const label = jumpLocatorLabelRef.current
    const chart = chartRef.current
    const series = seriesRef.current
    const request = jumpRequestRef.current
    const context = chartContextRef.current
    const current = datasetRef.current
    const container = containerRef.current
    // Sidebar selection recenters the chart silently. The floating date label
    // belongs to the explicit "前往日期" flow, not to an order-row click.
    if (!locator || !label || !chart || !series || !container || !request || request.source === 'sidebar' || request.target !== panel || request.resolvedTime === null
      || request.symbol !== context.symbol || request.timeframe !== context.timeframe
      || current.status === 'unavailable' || !current.candles.length) {
      locator?.classList.remove('is-visible')
      return
    }
    const resolvedIndex = lowerBound(current.candles, request.resolvedTime)
    if (resolvedIndex >= current.candles.length || current.candles[resolvedIndex].time !== request.resolvedTime) {
      locator.classList.remove('is-visible')
      return
    }
    const timeScale = chart.timeScale()
    const plotWidth = timeScale.width()
    const coordinate = timeScale.timeToCoordinate(request.resolvedTime as Time)
    const candle = current.candles[resolvedIndex]
    const priceCoordinate = series.priceToCoordinate(candle.high)
    const chartHeight = container.clientHeight
    const leftPriceScaleWidth = chart.priceScale('left').width()
    if (typeof coordinate !== 'number' || !Number.isFinite(coordinate) || !Number.isFinite(plotWidth)
      || typeof priceCoordinate !== 'number' || !Number.isFinite(priceCoordinate)
      || !Number.isFinite(chartHeight) || plotWidth <= 0 || chartHeight <= 0
      || coordinate < 0 || coordinate > plotWidth || priceCoordinate < 0 || priceCoordinate > chartHeight) {
      locator.classList.remove('is-visible')
      return
    }
    const layout = computeJumpMarkerLayout(coordinate, plotWidth, label.offsetWidth)
    const labelTop = computeJumpMarkerTop(priceCoordinate, label.offsetHeight)
    if (!layout || labelTop === null) {
      locator.classList.remove('is-visible')
      return
    }
    locator.style.left = `${leftPriceScaleWidth}px`
    locator.style.width = `${plotWidth}px`
    locator.style.setProperty('--jump-anchor-x', `${layout.anchorX}px`)
    locator.style.setProperty('--jump-label-left', `${layout.labelLeft}px`)
    locator.style.setProperty('--jump-label-top', `${labelTop}px`)
    locator.classList.add('is-visible')
  }

  function scheduleJumpLocatorPosition() {
    if (jumpLocatorFrameRef.current !== null) return
    jumpLocatorFrameRef.current = window.requestAnimationFrame(() => {
      jumpLocatorFrameRef.current = null
      updateJumpLocatorPosition()
    })
  }

  function moveChartWindow(direction: ChartMoveDirection) {
    const chart = chartRef.current
    const current = datasetRef.current
    if (!chart || current.status === 'unavailable' || !current.candles.length) return false
    const logical = chart.timeScale().getVisibleLogicalRange()
    if (!logical || !Number.isFinite(logical.from) || !Number.isFinite(logical.to)) return false

    const edge = direction === 'older'
      ? logical.from <= 0
      : logical.to >= current.candles.length - 1
    const canLoadMore = hasUnloadedHistoryEdge(current, direction)
    if (edge && !canLoadMore) return false

    // Ask the existing progressive loader for the next resident chunk before
    // the range reaches the edge. It deduplicates requests and keeps the
    // current logical window alive while the data arrives.
    const nearEdge = direction === 'older'
      ? logical.from <= 3
      : logical.to >= current.candles.length - 4
    if (nearEdge && canLoadMore) adjacentRef.current(direction)

    const delta = direction === 'older' ? -1 : 1
    const nextRange = { from: logical.from + delta, to: logical.to + delta }
    const priceScale = chart.priceScale('right')
    const priceRange = priceScale.getVisibleRange()
    try {
      // Horizontal keyboard movement must not make the price axis rescale as
      // the visible candles change. Preserve the exact current range.
      if (priceRange) priceScale.setAutoScale(false)
      chart.timeScale().setVisibleLogicalRange(nextRange)
      if (priceRange) priceScale.setVisibleRange(priceRange)
    } catch {
      return false
    }
    scheduleJumpLocatorPosition()
    return true
  }

  moveByKeyboardRef.current = moveChartWindow

  useEffect(() => {
    const stopKeyboardMove = () => {
      if (keyboardDelayRef.current !== null) {
        window.clearTimeout(keyboardDelayRef.current)
        keyboardDelayRef.current = null
      }
      if (keyboardRepeatRef.current !== null) {
        window.clearInterval(keyboardRepeatRef.current)
        keyboardRepeatRef.current = null
      }
      keyboardDirectionRef.current = null
    }

    const directionForKey = (key: string): ChartMoveDirection | null => {
      if (key === 'ArrowLeft') return 'older'
      if (key === 'ArrowRight') return 'newer'
      return null
    }

    const isEditableTarget = (target: EventTarget | null) => {
      if (!(target instanceof HTMLElement)) return false
      if (target.isContentEditable) return true
      return Boolean(target.closest('input, textarea, select, [contenteditable="true"], [contenteditable=""], [role="textbox"]'))
    }

    const isChartTarget = (target: EventTarget | null) => {
      if (target === document.body || target === document.documentElement) return true
      if (!(target instanceof HTMLElement)) return true
      const container = containerRef.current
      if (!container) return false
      return target === container || target.closest('.chart-canvas') === container
    }

    const keyDownHandler = (event: KeyboardEvent) => {
      const direction = directionForKey(event.key)
      if (!direction) return
      if (dateDialogOpenRef.current || isEditableTarget(event.target)) {
        stopKeyboardMove()
        return
      }
      if (!isChartTarget(event.target) || keyboardPanelRef.current !== panel) return

      event.preventDefault()
      if (keyboardDirectionRef.current === direction
        && (keyboardDelayRef.current !== null || keyboardRepeatRef.current !== null)) return

      stopKeyboardMove()
      if (!moveByKeyboardRef.current(direction)) return
      keyboardDirectionRef.current = direction
      keyboardDelayRef.current = window.setTimeout(() => {
        keyboardDelayRef.current = null
        if (keyboardDirectionRef.current !== direction) return
        keyboardRepeatRef.current = window.setInterval(() => {
          if (document.hidden || dateDialogOpenRef.current || keyboardPanelRef.current !== panel
            || !moveByKeyboardRef.current(direction)) {
            stopKeyboardMove()
          }
        }, 70)
      }, 220)
    }

    const keyUpHandler = (event: KeyboardEvent) => {
      const direction = directionForKey(event.key)
      if (!direction || keyboardDirectionRef.current !== direction) return
      event.preventDefault()
      stopKeyboardMove()
    }

    const blurHandler = () => stopKeyboardMove()
    const visibilityHandler = () => {
      if (document.hidden) stopKeyboardMove()
    }

    window.addEventListener('keydown', keyDownHandler, true)
    window.addEventListener('keyup', keyUpHandler, true)
    window.addEventListener('blur', blurHandler)
    document.addEventListener('visibilitychange', visibilityHandler)
    return () => {
      stopKeyboardMove()
      window.removeEventListener('keydown', keyDownHandler, true)
      window.removeEventListener('keyup', keyUpHandler, true)
      window.removeEventListener('blur', blurHandler)
      document.removeEventListener('visibilitychange', visibilityHandler)
      if (keyboardPanelRef.current === panel) keyboardPanelRef.current = 'primary'
    }
  }, [])

  function nextDrawingId() {
    drawingIdRef.current += 1
    return `drawing-${Date.now()}-${drawingIdRef.current}`
  }

  function clampDrawingToolbarPosition(left: number, top: number) {
    const container = containerRef.current
    const toolbar = drawingToolbarRef.current
    if (!container || !toolbar) return { left, top }
    const padding = 4
    const maxLeft = Math.max(padding, container.clientWidth - toolbar.offsetWidth - padding)
    const maxTop = Math.max(padding, container.clientHeight - toolbar.offsetHeight - padding)
    return {
      left: Math.round(Math.min(maxLeft, Math.max(padding, left))),
      top: Math.round(Math.min(maxTop, Math.max(padding, top))),
    }
  }

  function handleDrawingToolbarPointerDown(event: ReactPointerEvent<HTMLButtonElement>) {
    if (event.button !== 0) return
    const toolbar = drawingToolbarRef.current
    if (!toolbar) return
    event.preventDefault()
    event.stopPropagation()
    const toolbarBounds = toolbar.getBoundingClientRect()
    drawingToolbarDragRef.current = {
      pointerId: event.pointerId,
      offsetX: event.clientX - toolbarBounds.left,
      offsetY: event.clientY - toolbarBounds.top,
    }
    setDrawingToolbarDragging(true)
  }

  function moveDrawingToolbar(clientX: number, clientY: number) {
    const drag = drawingToolbarDragRef.current
    const container = containerRef.current
    if (!drag || !container) return
    const bounds = container.getBoundingClientRect()
    const next = clampDrawingToolbarPosition(
      clientX - bounds.left - drag.offsetX,
      clientY - bounds.top - drag.offsetY,
    )
    setDrawingToolbarPosition((current) => current.left === next.left && current.top === next.top ? current : next)
  }

  function resetDrawingToolbarDrag() {
    const drag = drawingToolbarDragRef.current
    if (!drag) return
    drawingToolbarDragRef.current = null
    setDrawingToolbarDragging(false)
    try { drawingToolbarHandleRef.current?.releasePointerCapture(drag.pointerId) } catch { /* browser may not support capture */ }
  }

  useEffect(() => {
    const pointerMoveHandler = (event: PointerEvent) => {
      const drag = drawingToolbarDragRef.current
      if (!drag || drag.pointerId !== event.pointerId) return
      event.preventDefault()
      moveDrawingToolbar(event.clientX, event.clientY)
    }
    const pointerEndHandler = (event: PointerEvent) => {
      const drag = drawingToolbarDragRef.current
      if (!drag || drag.pointerId !== event.pointerId) return
      event.preventDefault()
      resetDrawingToolbarDrag()
    }
    window.addEventListener('pointermove', pointerMoveHandler, true)
    window.addEventListener('pointerup', pointerEndHandler, true)
    window.addEventListener('pointercancel', pointerEndHandler, true)
    return () => {
      window.removeEventListener('pointermove', pointerMoveHandler, true)
      window.removeEventListener('pointerup', pointerEndHandler, true)
      window.removeEventListener('pointercancel', pointerEndHandler, true)
    }
  }, [])

  function finishDrawingToolbarDrag(event: ReactPointerEvent<HTMLButtonElement>) {
    const drag = drawingToolbarDragRef.current
    if (!drag || drag.pointerId !== event.pointerId) return
    event.preventDefault()
    event.stopPropagation()
    resetDrawingToolbarDrag()
  }

  function recordDrawingHistory(before: DrawingObject[], after: DrawingObject[]) {
    const beforeSnapshot = cloneDrawingSnapshot(before)
    const afterSnapshot = cloneDrawingSnapshot(after)
    if (drawingSnapshotsEqual(beforeSnapshot, afterSnapshot)) return
    drawingRedoRef.current = []
    drawingUndoRef.current = [
      ...drawingUndoRef.current.slice(-99),
      { before: beforeSnapshot, after: afterSnapshot },
    ]
  }

  function replaceDrawings(nextDrawings: DrawingObject[]) {
    const snapshot = cloneDrawingSnapshot(nextDrawings)
    drawingsRef.current = snapshot
    setDrawings(snapshot)
    setDrawingRevision((value) => value + 1)
  }

  function commitDrawing(type: DrawingTool, points: DrawingPoint[], extras: Pick<DrawingObject, 'text' | 'levels'> = {}) {
    const drawing = { id: nextDrawingId(), type, points, ...extras }
    const before = drawingsRef.current
    const after = [...before, drawing]
    recordDrawingHistory(before, after)
    replaceDrawings(after)
    setSelectedDrawingId(drawing.id)
    setDrawingDraft(null)
      updateDrawingTool(null)
  }

  function chooseDrawingTool(next: DrawingTool) {
    setTextEditor(null)
    setDrawingDraft(null)
    updateDrawingTool(drawingTool === next ? null : next)
  }

  function toggleVolume() {
    const nextVisible = !showVolume
    if (onVolumeVisibleChange) onVolumeVisibleChange(nextVisible)
    else setLocalShowVolume(nextVisible)
  }

  function toggleToolbarVolume() {
    if (onVolumeToolbarVisibleChange) onVolumeToolbarVisibleChange(!toolbarShowVolume)
    else toggleVolume()
  }

  function deleteSelectedDrawing() {
    const id = selectedDrawingIdRef.current
    if (!id) return
    const before = drawingsRef.current
    if (!before.some((drawing) => drawing.id === id)) return
    const after = before.filter((drawing) => drawing.id !== id)
    recordDrawingHistory(before, after)
    replaceDrawings(after)
    setSelectedDrawingId(null)
    setTextEditor(null)
    drawingInteractionRef.current = null
  }

  function updateDrawingPoint(drawingId: string, pointIndex: number, point: DrawingPoint) {
    const next = drawingsRef.current.map((drawing) => drawing.id !== drawingId
      ? drawing
      : { ...drawing, points: drawing.points.map((candidate, index) => index === pointIndex ? point : candidate) })
    replaceDrawings(next)
  }

  function updateFibLevel(drawingId: string, levelIndex: number, value: string) {
    const parsed = Number(value)
    if (!Number.isFinite(parsed)) return
    const next = drawingsRef.current.map((drawing) => {
      if (drawing.id !== drawingId || drawing.type !== 'fib' || !drawing.levels) return drawing
      return { ...drawing, levels: drawing.levels.map((level, index) => index === levelIndex ? parsed : level) }
    })
    replaceDrawings(next)
  }

  function beginFibLevelEdit(drawingId: string, levelIndex: number) {
    fibEditBaselineRef.current = {
      drawingId,
      levelIndex,
      before: cloneDrawingSnapshot(drawingsRef.current),
    }
  }

  function finishFibLevelEdit() {
    const baseline = fibEditBaselineRef.current
    if (!baseline) return
    recordDrawingHistory(baseline.before, drawingsRef.current)
    fibEditBaselineRef.current = null
  }

  function commitTextEditor(editor = textEditor) {
    if (!editor) return
    const value = editor.value.trim()
    if (editor.drawingId) {
      if (value) {
        const before = drawingsRef.current
        const after = before.map((drawing) => drawing.id === editor.drawingId ? { ...drawing, text: value } : drawing)
        recordDrawingHistory(before, after)
        replaceDrawings(after)
      }
    } else if (value) {
      commitDrawing('text', [editor.point], { text: value })
    }
    setTextEditor(null)
  }

  function undoLatestDrawing() {
    finishFibLevelEdit()
    const entry = drawingUndoRef.current.pop()
    if (!entry) return
    drawingRedoRef.current = [
      ...drawingRedoRef.current.slice(-99),
      entry,
    ]
    const restored = cloneDrawingSnapshot(entry.before)
    replaceDrawings(restored)
    setSelectedDrawingId((current) => current && restored.some((drawing) => drawing.id === current) ? current : null)
    setDrawingDraft(null)
    setTextEditor(null)
    drawingInteractionRef.current = null
  }

  function redoLatestDrawing() {
    finishFibLevelEdit()
    const entry = drawingRedoRef.current.pop()
    if (!entry) return
    drawingUndoRef.current = [
      ...drawingUndoRef.current.slice(-99),
      entry,
    ]
    const restored = cloneDrawingSnapshot(entry.after)
    replaceDrawings(restored)
    setSelectedDrawingId((current) => current && restored.some((drawing) => drawing.id === current) ? current : null)
    setDrawingDraft(null)
    setTextEditor(null)
    drawingInteractionRef.current = null
  }

  function deleteAllDrawings() {
    const before = drawingsRef.current
    if (!before.length) return
    recordDrawingHistory(before, [])
    replaceDrawings([])
    setSelectedDrawingId(null)
    setDrawingDraft(null)
    updateDrawingTool(null)
    setTextEditor(null)
    drawingInteractionRef.current = null
    fibEditBaselineRef.current = null
  }

  function handleDeleteDrawing() {
    if (selectedDrawingIdRef.current) {
      deleteSelectedDrawing()
      return
    }
    const count = drawingsRef.current.length
    if (!count) return
    const confirmed = window.confirm(
      `确认删除当前标的 ${trade.baseSymbol} 下的全部 ${count} 个绘图对象吗？\n\n此操作不会影响 K 线、交易数据和交易标记。按一次 Ctrl+Z 可以恢复。`,
    )
    if (confirmed) deleteAllDrawings()
  }

  useEffect(() => {
    onDrawingToolbarStatusChange?.(panel, {
      count: drawings.length,
      selected: selectedDrawingId !== null,
    })
  }, [drawings.length, onDrawingToolbarStatusChange, panel, selectedDrawingId])

  useEffect(() => {
    if (drawingDeleteRequest === undefined || drawingDeleteRequestRef.current === drawingDeleteRequest) return
    drawingDeleteRequestRef.current = drawingDeleteRequest
    handleDeleteDrawing()
  }, [drawingDeleteRequest])

  function finishPath() {
    const draft = drawingDraftRef.current
    if (!draft || draft.type !== 'path') return
    const points = draft.points.filter((point, index) => index === 0
      || point.time !== draft.points[index - 1].time
      || Math.abs(point.price - draft.points[index - 1].price) > Number.EPSILON)
    if (points.length >= 2) commitDrawing('path', points)
  }

  useEffect(() => {
    if (textEditor) window.requestAnimationFrame(() => textInputRef.current?.focus())
  }, [textEditor])

  const [loadedDrawingKey, setLoadedDrawingKey] = useState(drawingStoreKey)
  useLayoutEffect(() => {
    if (loadedDrawingKey === drawingStoreKey) return
    setDrawings(storedDrawings); setDrawingDraft(null); setSelectedDrawingId(null); setTextEditor(null)
    drawingUndoRef.current = []; drawingRedoRef.current = []; drawingInteractionRef.current = null; fibEditBaselineRef.current = null
    setLoadedDrawingKey(drawingStoreKey)
  }, [drawingStoreKey, loadedDrawingKey, storedDrawings])
  useEffect(() => {
    if (loadedDrawingKey === drawingStoreKey) drawingsChangeRef.current(drawingStoreKey, drawings)
  }, [drawingStoreKey, drawings, loadedDrawingKey])

  useEffect(() => {
    const next = clampDrawingToolbarPosition(drawingToolbarPosition.left, drawingToolbarPosition.top)
    setDrawingToolbarPosition((current) => current.left === next.left && current.top === next.top ? current : next)
  }, [chartSize.height, chartSize.width])

  useEffect(() => {
    // DrawingPrimitive reads the refs during Lightweight Charts' own paint
    // pass. This request only invalidates the primitive after an object or
    // draft changes; viewport movement itself does not go through React.
    drawingPrimitiveRef.current?.requestUpdate()
  }, [dataset.candles, drawingDraft, drawings, selectedDrawingId])

  useEffect(() => {
    markerHighlightPrimitiveRef.current?.requestUpdate()
  }, [dataset.candles, highlightedTradeKey, markerGroups, selectedGroupKey, selectedTradeKey])

  useLayoutEffect(() => {
    const container = containerRef.current
    if (!container) return
    const chart = createChart(container, {
      width: container.clientWidth,
      height: container.clientHeight,
      layout: {
        background: { type: ColorType.Solid, color: '#0b1018' },
        textColor: '#94a1b5',
        panes: chartPaneSeparatorOptions(theme),
      },
      grid: { vertLines: { color: '#1b2431' }, horzLines: { color: '#1b2431' } },
      crosshair: { mode: CrosshairMode.Normal },
      rightPriceScale: { borderColor: '#263243', autoScale: true },
      localization: { timeFormatter: formatChartTime },
      timeScale: {
        borderColor: '#263243',
        timeVisible: true,
        secondsVisible: false,
        rightOffset: 5,
        barSpacing: 4,
        fixLeftEdge: false,
        fixRightEdge: false,
        lockVisibleTimeRangeOnResize: true,
        tickMarkFormatter: formatAxisTick,
        tickMarkMaxCharacterLength: 13,
      },
      handleScroll: { mouseWheel: true, pressedMouseMove: true, horzTouchDrag: true, vertTouchDrag: false },
      handleScale: { mouseWheel: true, pinch: true, axisPressedMouseMove: true },
    })
    const series = chart.addSeries(CandlestickSeries, {
      ...CANDLE_SERIES_VISUAL_OPTIONS,
      upColor: '#2fc693',
      downColor: '#ef6674',
      borderUpColor: '#2fc693',
      borderDownColor: '#ef6674',
      wickUpColor: '#2fc693',
      wickDownColor: '#ef6674',
    })
    const markerApi = createSeriesMarkers(series, [])
    const drawingPrimitive = new DrawingPrimitive(
      () => ({
        drawings: drawingsRef.current,
        drawingDraft: drawingDraftRef.current,
        candles: datasetRef.current.candles,
      }),
      (geometries) => { drawingGeometryRef.current = geometries },
    )
    const markerHighlightPrimitive = new MarkerHighlightPrimitive(
      () => ({
        groups: markerGroupsRef.current,
        candles: datasetRef.current.candles,
        highlightedTradeKey: highlightedTradeKeyRef.current,
        selectedGroupKey: selectedGroupKeyRef.current,
      }),
    )
    series.attachPrimitive(drawingPrimitive)
    series.attachPrimitive(markerHighlightPrimitive)
    chartRef.current = chart
    seriesRef.current = series
    markersRef.current = markerApi
    drawingPrimitiveRef.current = drawingPrimitive
    markerHighlightPrimitiveRef.current = markerHighlightPrimitive
    const rightPriceScale = chart.priceScale('right')

    const clickHandler = (param: MouseEventParams) => {
      if (replaySelectRef.current && typeof param.time === 'number') { replaySelectRef.current(param.time); return }
      const rawObjectId = param.hoveredInfo?.objectId ?? param.hoveredObjectId
      // Plain chart clicks only activate/focus this pane. They must not publish
      // a new time request: panes can snap that request to different candles
      // and overwrite an already aligned shared crosshair. Marker clicks stay
      // stationary too; only sidebar/date navigation may move the viewport.
      if (chartClickIntent(rawObjectId) === 'focus' || typeof rawObjectId !== 'string') return
      // Transparent hit markers and the selection halo intentionally share
      // the same target as the visible marker. Resolve either layer back to
      // the stable trade/group id before selecting data.
      const objectId = rawObjectId.replace(/^(?:hit|halo):/, '')
      const tradeMatch = /^trade:(full:\d+):(entry|exit)$/.exec(objectId)
      if (tradeMatch) {
        selectTradeRef.current(tradeMatch[1] as TradeKey)
        return
      }
      const match = /^marker-group:(.+)$/.exec(objectId)
      if (!match) return
      let groupKey = ''
      try {
        groupKey = decodeURIComponent(match[1])
      } catch {
        return
      }
      const group = markerGroupsRef.current.find((candidate) => candidate.key === groupKey)
      if (!group) return
      if (group.members.length === 1) {
        selectTradeRef.current(group.members[0].tradeKey)
      } else {
        selectGroupRef.current(group)
      }
    }
    const rangeHandler = () => {
      container.dataset.logicalRange = JSON.stringify(chart.timeScale().getVisibleLogicalRange())
      scheduleJumpLocatorPosition()
      if (rangeBusyRef.current) return
      // The native primitive redraws in the same Lightweight Charts update
      // as the scroll/zoom. Only the floating text editor needs a React
      // position refresh while it is open.
      if (textEditorRef.current) setDrawingRevision((value) => value + 1)
      const timeRange = chartVisibleTimeRange()
      if (timeRange && typeof timeRange.from === 'number' && typeof timeRange.to === 'number') {
        const nextRange = { from: timeRange.from, to: timeRange.to }
        container.dataset.viewportCenter = String((nextRange.from + nextRange.to) / 2)
        container.dataset.viewportFrom = String(nextRange.from)
        container.dataset.viewportTo = String(nextRange.to)
        viewportRef.current((nextRange.from + nextRange.to) / 2)
        if (!rangeSyncApplyingRef.current && !timeSyncApplyingRef.current) {
          visibleRangeRef.current(panel, nextRange)
          if (datasetRef.current.frame?.provider) timeSelectRef.current(panel, (nextRange.from + nextRange.to) / 2)
        }
      }
      const current = datasetRef.current
      if (current.mode !== 'detail' || current.status !== 'ready' || !current.candles.length) return
      const logical = chart.timeScale().getVisibleLogicalRange()
      if (!logical) return
      const bars = series.barsInLogicalRange(logical)
      if (!bars) return
      // Replay's right edge is intentional future space. It must never win
      // over the older edge and suppress historical prefetch during zoom-out.
      const direction = current.frame?.provider
        ? (bars.barsBefore < Math.max(350, (logical.to - logical.from) * 2) ? 'older' : null)
        : chooseAdjacentDirection(bars.barsBefore, bars.barsAfter, 3000)
      if (direction) adjacentRef.current(direction)
    }
    const sizeHandler = () => {
      scheduleJumpLocatorPosition()
    }
    const crosshairHandler = (param: MouseEventParams) => {
      if (crosshairSyncApplyingRef.current || rangeBusyRef.current) return
      const time = drawingTimeSeconds(param.time ?? null)
      // Moving from the chart to a toolbar/period button emits an empty
      // crosshair event before the button click. Preserve the last real time
      // so the ensuing chart rebuild can restore both panes immediately.
      if (time === null) return
      crosshairTimeRef.current = time
      container.dataset.crosshairRequestedTime = String(time)
      container.dataset.crosshairResolvedTime = String(time)
      crosshairRef.current(panel, time)
    }
    const priceAxisWheelHandler = (event: WheelEvent) => {
      const volumeScale = volumeSeriesRef.current?.priceScale()
      if (volumeScale && isVolumePriceAxisPoint(event.clientX, event.clientY) && event.deltaY !== 0) {
        const range = volumeScale.getVisibleRange()
        if (!range) return
        const nextRange = adjustedPriceScaleRange(range, event.deltaY)
        event.preventDefault()
        event.stopImmediatePropagation()
        volumeScale.setAutoScale(false)
        volumeScale.setVisibleRange(nextRange)
        setVolumeScaleModeValue('manual')
        return
      }
      if (!isPaneAtClientY(0, event.clientY)) return
      const bounds = container.getBoundingClientRect()
      const priceScaleWidth = rightPriceScale.width()
      const x = event.clientX - bounds.left
      if (!priceScaleWidth || x < bounds.width - priceScaleWidth || event.deltaY === 0) return
      const range = rightPriceScale.getVisibleRange()
      if (!range) return
      const nextRange = adjustedPriceScaleRange(range, event.deltaY)
      event.preventDefault()
      event.stopImmediatePropagation()
      rightPriceScale.setAutoScale(false)
      rightPriceScale.setVisibleRange(nextRange)
      scheduleJumpLocatorPosition()
      if (textEditorRef.current) setDrawingRevision((value) => value + 1)
    }

    const pointFromPointer = (event: PointerEvent) => {
      const bounds = container.getBoundingClientRect()
      const plotWidth = Math.max(1, Math.min(bounds.width, chart.timeScale().width()))
      const x = Math.max(0, Math.min(plotWidth - 1, event.clientX - bounds.left))
      const y = Math.max(0, Math.min(bounds.height - 1, event.clientY - bounds.top))
      const time = drawingPointerTime(chart, datasetRef.current.candles, x)
      const price = series.coordinateToPrice(y)
      if (time === null || price === null || !Number.isFinite(Number(price))) return null
      return { point: { time, price: Number(price) }, screen: { x, y } }
    }

    const stopChartPointer = (event: Event) => {
      event.preventDefault()
      event.stopImmediatePropagation()
    }

    const pointerDownHandler = (event: PointerEvent) => {
      if (event.button !== 0) return
      if (isVolumePriceAxisPoint(event.clientX, event.clientY)) {
        volumeAxisPointerRef.current = { pointerId: event.pointerId, startX: event.clientX, startY: event.clientY }
        keyboardPanelRef.current = panel
        activatePanelRef.current(panel)
        return
      }
      keyboardPanelRef.current = panel
      activatePanelRef.current(panel)
      container.focus({ preventScroll: true })
      if (replaySelectRef.current) return
      const mapped = pointFromPointer(event)
      const tool = drawingToolRef.current
      if (tool) {
        if (!mapped) return
        stopChartPointer(event)
        drawingInteractionRef.current = { kind: 'draw', tool, pointerId: event.pointerId }
        try { container.setPointerCapture(event.pointerId) } catch { /* browser may not support capture */ }
        return
      }
      if (!mapped) return
      const hit = findDrawingHit(drawingGeometryRef.current, mapped.screen.x, mapped.screen.y)
      if (!hit) return
      stopChartPointer(event)
      setSelectedDrawingId(hit.id)
      if (hit.pointIndex !== undefined) {
        drawingInteractionRef.current = {
          kind: 'drag',
          drawingId: hit.id,
          pointIndex: hit.pointIndex,
          pointerId: event.pointerId,
          beforeDrawings: cloneDrawingSnapshot(drawingsRef.current),
        }
        try { container.setPointerCapture(event.pointerId) } catch { /* browser may not support capture */ }
      }
    }

    const pointerMoveHandler = (event: PointerEvent) => {
      const volumeAxisPointer = volumeAxisPointerRef.current
      if (volumeAxisPointer?.pointerId === event.pointerId) {
        const movedX = event.clientX - volumeAxisPointer.startX
        const movedY = event.clientY - volumeAxisPointer.startY
        if (Math.hypot(movedX, movedY) >= 2) {
          volumeSeriesRef.current?.priceScale().setAutoScale(false)
          setVolumeScaleModeValue('manual')
        }
        return
      }
      scheduleJumpLocatorPosition()
      const interaction = drawingInteractionRef.current
      if (!interaction) {
        const tool = drawingToolRef.current
        const draft = drawingDraftRef.current
        if (!tool || !draft || draft.type !== tool || tool === 'horizontal' || tool === 'text') return
        const mapped = pointFromPointer(event)
        if (!mapped) return
        stopChartPointer(event)
        setDrawingDraft((current) => current && current.type === tool
          ? { ...current, previewPoint: mapped.point }
          : current)
        return
      }
      if (interaction.pointerId !== event.pointerId) return
      const mapped = pointFromPointer(event)
      if (!mapped) return
      stopChartPointer(event)
      if (interaction.kind === 'drag') {
        updateDrawingPoint(interaction.drawingId, interaction.pointIndex, mapped.point)
        return
      }
      setDrawingDraft((current) => current && current.type === interaction.tool
        ? { ...current, previewPoint: mapped.point }
        : current)
    }

    const pointerUpHandler = (event: PointerEvent) => {
      if (volumeAxisPointerRef.current?.pointerId === event.pointerId) {
        volumeAxisPointerRef.current = null
        return
      }
      const interaction = drawingInteractionRef.current
      if (!interaction || interaction.pointerId !== event.pointerId) return
      const mapped = pointFromPointer(event)
      stopChartPointer(event)
      drawingInteractionRef.current = null
      try { container.releasePointerCapture(event.pointerId) } catch { /* browser may not support capture */ }
      if (!mapped) return
      if (interaction.kind === 'drag') {
        recordDrawingHistory(interaction.beforeDrawings, drawingsRef.current)
        return
      }

      if (interaction.tool === 'horizontal') {
        commitDrawing('horizontal', [mapped.point])
        return
      }
      if (interaction.tool === 'text') {
        updateDrawingTool(null)
        setTextEditor({ drawingId: null, point: mapped.point, x: mapped.screen.x, y: mapped.screen.y, value: '' })
        return
      }
      const draft = drawingDraftRef.current
      if (interaction.tool === 'path') {
        if (draft?.type === 'path') setDrawingDraft({ ...draft, points: [...draft.points, mapped.point], previewPoint: undefined })
        else setDrawingDraft({ type: 'path', points: [mapped.point] })
        return
      }
      if (draft?.type === interaction.tool && draft.points.length === 1) {
        commitDrawing(interaction.tool, [draft.points[0], mapped.point], interaction.tool === 'fib' ? { levels: [...DEFAULT_FIB_LEVELS] } : {})
      } else {
        setDrawingDraft({
          type: interaction.tool,
          points: [mapped.point],
          previewPoint: mapped.point,
          ...(interaction.tool === 'fib' ? { levels: [...DEFAULT_FIB_LEVELS] } : {}),
        })
      }
    }

    const contextMenuHandler = (event: MouseEvent) => {
      if (drawingToolRef.current !== 'path') return
      const draft = drawingDraftRef.current
      if (!draft || draft.type !== 'path') return

      const bounds = container.getBoundingClientRect()
      const plotWidth = Math.max(1, Math.min(bounds.width, chart.timeScale().width()))
      const x = Math.max(0, Math.min(plotWidth - 1, event.clientX - bounds.left))
      const y = Math.max(0, Math.min(bounds.height - 1, event.clientY - bounds.top))
      const time = drawingPointerTime(chart, datasetRef.current.candles, x)
      const price = series.coordinateToPrice(y)
      if (time === null || price === null || !Number.isFinite(Number(price))) return

      event.preventDefault()
      event.stopImmediatePropagation()
      const finalPoint = { time, price: Number(price) }
      const points = [...draft.points, finalPoint].filter((point, index, allPoints) => (
        index === 0
        || point.time !== allPoints[index - 1].time
        || Math.abs(point.price - allPoints[index - 1].price) > Number.EPSILON
      ))
      if (points.length >= 2) commitDrawing('path', points)
    }

    const doubleClickHandler = (event: MouseEvent) => {
      if (isVolumePriceAxisPoint(event.clientX, event.clientY)) {
        volumeSeriesRef.current?.priceScale().setAutoScale(true)
        setVolumeScaleModeValue('auto')
        return
      }
      const tool = drawingToolRef.current
      if (tool === 'path') {
        stopChartPointer(event)
        finishPath()
        return
      }
      if (tool) return
      const bounds = container.getBoundingClientRect()
      const plotWidth = Math.max(1, Math.min(bounds.width, chart.timeScale().width()))
      const x = Math.max(0, Math.min(plotWidth - 1, event.clientX - bounds.left))
      const y = Math.max(0, Math.min(bounds.height - 1, event.clientY - bounds.top))
      const hit = findDrawingHit(drawingGeometryRef.current, x, y)
      const drawing = hit ? drawingsRef.current.find((candidate) => candidate.id === hit.id) : null
      if (!drawing || drawing.type !== 'text') return
      const point = drawingScreenPoint(chart, series, drawing.points[0], datasetRef.current.candles)
      if (!point) return
      stopChartPointer(event)
      setSelectedDrawingId(drawing.id)
      setTextEditor({ drawingId: drawing.id, point: drawing.points[0], x: point.x, y: point.y, value: drawing.text ?? '' })
    }

    const keyDownHandler = (event: KeyboardEvent) => {
      const target = event.target as HTMLElement | null
      if (target?.tagName === 'INPUT' || target?.tagName === 'TEXTAREA') return
      if (event.key === 'Escape') {
        if (drawingDraftRef.current || drawingToolRef.current || textEditorRef.current) {
          event.preventDefault()
          event.stopImmediatePropagation()
          setDrawingDraft(null)
          updateDrawingTool(null)
          setTextEditor(null)
          drawingInteractionRef.current = null
          return
        }
        if (selectedDrawingIdRef.current) {
          event.preventDefault()
          event.stopImmediatePropagation()
          setSelectedDrawingId(null)
          return
        }
      }
      if (event.key === 'Enter' && drawingToolRef.current === 'path' && drawingDraftRef.current?.points.length && drawingDraftRef.current.points.length >= 2) {
        event.preventDefault()
        event.stopImmediatePropagation()
        finishPath()
        return
      }
      if ((event.ctrlKey || event.metaKey) && !event.shiftKey && event.key.toLowerCase() === 'z') {
        if (drawingDraftRef.current || drawingInteractionRef.current || textEditorRef.current) return
        event.preventDefault()
        event.stopImmediatePropagation()
        undoLatestDrawing()
        return
      }
      if ((event.ctrlKey || event.metaKey) && !event.shiftKey && event.key.toLowerCase() === 'y') {
        if (drawingDraftRef.current || drawingInteractionRef.current || textEditorRef.current) return
        event.preventDefault()
        event.stopImmediatePropagation()
        redoLatestDrawing()
        return
      }
      if ((event.key === 'Delete' || event.key === 'Backspace') && selectedDrawingIdRef.current) {
        if (drawingDraftRef.current || drawingToolRef.current || drawingInteractionRef.current) return
        event.preventDefault()
        event.stopImmediatePropagation()
        deleteSelectedDrawing()
      }
    }

    const focusHandler = () => {
      keyboardPanelRef.current = panel
      activatePanelRef.current(panel)
    }

    chart.subscribeClick(clickHandler)
    chart.subscribeCrosshairMove(crosshairHandler)
    chart.timeScale().subscribeVisibleLogicalRangeChange(rangeHandler)
    chart.timeScale().subscribeSizeChange(sizeHandler)
    container.addEventListener('wheel', priceAxisWheelHandler, { capture: true, passive: false })
    container.addEventListener('pointerdown', pointerDownHandler, true)
    container.addEventListener('pointermove', pointerMoveHandler, true)
    container.addEventListener('pointerup', pointerUpHandler, true)
    container.addEventListener('contextmenu', contextMenuHandler, true)
    container.addEventListener('dblclick', doubleClickHandler, true)
    container.addEventListener('keydown', keyDownHandler, true)
    container.addEventListener('focus', focusHandler)
    const resizeObserver = new ResizeObserver(() => {
      chart.applyOptions({ width: container.clientWidth, height: container.clientHeight })
      scheduleJumpLocatorPosition()
      window.requestAnimationFrame(() => {
        if (chartRef.current === chart) applyCrosshairSyncTime(crosshairTimeRef.current)
      })
      setChartSize((current) => current.width === container.clientWidth && current.height === container.clientHeight
        ? current
        : { width: container.clientWidth, height: container.clientHeight })
    })
    resizeObserver.observe(container)
    setChartSize({ width: container.clientWidth, height: container.clientHeight })
    const unregisterSyncActions = onSyncActionsReady?.(panel, {
      applyCrosshairTime: applyCrosshairSyncTime,
      applyVisibleRange: applyVisibleRangeSync,
      getVisibleRange: chartVisibleTimeRange,
    })
    return () => {
      resizeObserver.disconnect()
      if (jumpLocatorFrameRef.current !== null) {
        window.cancelAnimationFrame(jumpLocatorFrameRef.current)
        jumpLocatorFrameRef.current = null
      }
      if (crosshairSyncReleaseFrameRef.current !== null) {
        window.cancelAnimationFrame(crosshairSyncReleaseFrameRef.current)
        crosshairSyncReleaseFrameRef.current = null
      }
      if (rangeSyncReleaseFrameRef.current !== null) {
        window.cancelAnimationFrame(rangeSyncReleaseFrameRef.current)
        rangeSyncReleaseFrameRef.current = null
      }
      crosshairSyncApplyingRef.current = false
      rangeSyncApplyingRef.current = false
      unregisterSyncActions?.()
      chart.unsubscribeClick(clickHandler)
      chart.unsubscribeCrosshairMove(crosshairHandler)
      chart.timeScale().unsubscribeVisibleLogicalRangeChange(rangeHandler)
      chart.timeScale().unsubscribeSizeChange(sizeHandler)
      container.removeEventListener('wheel', priceAxisWheelHandler, true)
      container.removeEventListener('pointerdown', pointerDownHandler, true)
      container.removeEventListener('pointermove', pointerMoveHandler, true)
      container.removeEventListener('pointerup', pointerUpHandler, true)
      container.removeEventListener('contextmenu', contextMenuHandler, true)
      container.removeEventListener('dblclick', doubleClickHandler, true)
      container.removeEventListener('keydown', keyDownHandler, true)
      container.removeEventListener('focus', focusHandler)
      markerApi.detach()
      series.detachPrimitive(markerHighlightPrimitive)
      series.detachPrimitive(drawingPrimitive)
      drawingPrimitiveRef.current = null
      markerHighlightPrimitiveRef.current = null
      volumeAxisPointerRef.current = null
      chart.remove()
      chartRef.current = null
      seriesRef.current = null
      volumeSeriesRef.current = null
      markersRef.current = null
    }
  }, [])

  useEffect(() => {
    const chart = chartRef.current
    if (!chart) return

    if (!showVolume) {
      const volumeSeries = volumeSeriesRef.current
      if (volumeSeries) {
        chart.removeSeries(volumeSeries)
        volumeSeriesRef.current = null
      }
      if (chart.panes().length > 1) chart.removePane(1)
      setVolumeBarCount(0)
      setVolumeRenderError(null)
      setVolumeScaleModeValue('auto')
      return
    }

    let volumeSeries = volumeSeriesRef.current
    if (!volumeSeries) {
      const volumePane = chart.addPane()
      volumePane.setStretchFactor(0.28)
      volumeSeries = volumePane.addSeries(HistogramSeries, VOLUME_SERIES_OPTIONS)
      volumeSeries.priceScale().applyOptions({
        borderVisible: false,
        scaleMargins: { top: 0.08, bottom: 0 },
      })
      volumeSeriesRef.current = volumeSeries
      setVolumeScaleModeValue('auto')
    }
    const targetSeries = volumeSeries
    const updateFrame = window.requestAnimationFrame(() => {
      if (volumeSeriesRef.current !== targetSeries) return
      const volumeData = buildVolumeSeriesData(dataset.candles)
      try {
        targetSeries.setData(volumeData as never)
        setVolumeBarCount(volumeData.reduce((count, item) => count + ('value' in item ? 1 : 0), 0))
        setVolumeRenderError(null)
      } catch (error) {
        console.error('Volume series render failed', error)
        setVolumeRenderError('成交量渲染失败，请切换周期后重试')
      }
    })
    return () => window.cancelAnimationFrame(updateFrame)
  }, [dataset.candles, dataset.key, showVolume])

  useEffect(() => {
    const chart = chartRef.current
    const candles = datasetRef.current.candles
    if (!chart || !syncTimeRequest || syncTimeRequest.source === panel || dataset.status !== 'ready' || !candles.length) return
    const centerIndex = replayCutoff !== undefined ? replayLogicalAtTime(candles, syncTimeRequest.time, timeframeSeconds[timeframe]) : nearestCandleIndex(candles, syncTimeRequest.time)
    if (centerIndex < 0 && replayCutoff === undefined) return
    const previousLogical = chart.timeScale().getVisibleLogicalRange()
    const half = replayCutoff !== undefined && previousLogical ? (previousLogical.to - previousLogical.from) / 2 : Math.min(360, Math.max(40, Math.floor(candles.length / 2)))
    if (replayCutoff !== undefined && syncTimeRequest.time - half * timeframeSeconds[timeframe] < candles[0].time) adjacentRef.current('older')
    const logicalRange = replayCutoff !== undefined ? { from: centerIndex - half, to: centerIndex + half } : initialVisibleLogicalRange(candles.length, centerIndex, half)
    if (!logicalRange) return
    timeSyncApplyingRef.current = true
    try {
      chart.timeScale().setVisibleLogicalRange(logicalRange)
    } catch {
      timeSyncApplyingRef.current = false
      return
    }
    scheduleJumpLocatorPosition()
    const frame = window.requestAnimationFrame(() => {
      timeSyncApplyingRef.current = false
    })
    return () => {
      window.cancelAnimationFrame(frame)
      timeSyncApplyingRef.current = false
    }
  }, [dataset.candles, dataset.key, dataset.status, panel, syncTimeRequest?.id, syncTimeRequest?.source, syncTimeRequest?.time])

  useEffect(() => {
    const chart = chartRef.current
    if (!chart) return
    const dark = theme === 'dark'
    chart.applyOptions({
      layout: {
        background: { type: ColorType.Solid, color: dark ? '#0b1018' : '#f9fbfd' },
        textColor: dark ? '#94a1b5' : '#687386',
        panes: chartPaneSeparatorOptions(theme),
      },
      grid: { vertLines: { color: dark ? '#1b2431' : '#e7edf3' }, horzLines: { color: dark ? '#1b2431' : '#e7edf3' } },
      rightPriceScale: { borderColor: dark ? '#263243' : '#d8e0e8' },
      timeScale: { borderColor: dark ? '#263243' : '#d8e0e8' },
    })
  }, [theme])

  useLayoutEffect(() => {
    const tick = replayTickSize && replayTickSize > 0 ? replayTickSize : 0.01
    seriesRef.current?.applyOptions({ priceFormat: { type: 'price', minMove: tick, precision: Math.max(0, Math.ceil(-Math.log10(tick))) } })
    if (containerRef.current) containerRef.current.dataset.renderedPriceFormat = JSON.stringify(seriesRef.current?.options().priceFormat)
  }, [replayTickSize])

  useLayoutEffect(() => {
    const chart = chartRef.current
    const series = seriesRef.current
    if (!chart || !series) return
    if (dataset.status === 'loading' && !dataset.candles.length && replayCutoff === undefined) return
    if (!dataset.candles.length) markersRef.current?.setMarkers([])
    // A retained volume timeline / crosshair can point into the old dataset
    // while a mode or date switch replaces the candle series.
    if (dataKeyRef.current !== dataset.key) chart.clearCrosshairPosition()
    volumeSeriesRef.current?.setData([])
    const previousRange = chart.timeScale().getVisibleRange()
    const previousLogical = chart.timeScale().getVisibleLogicalRange()
    const previousCount = series.data().length
    const previousFirstTime = Number(series.data()[0]?.time ?? 0)
    const previousLastTime = Number(series.data()[series.data().length - 1]?.time ?? 0)
    const sameKey = dataKeyRef.current === dataset.key
    const interval = dataset.frame?.intervalSeconds ?? timeframeSeconds[timeframe]
    const replacingOverview = sameKey
      && dataApproximateRef.current === true
      && dataset.approximate !== true
    const preservePreviousRange = sameKey
      && !replacingOverview
      && visibleRangeCenterIsWithinCandles(previousRange, dataset.candles, interval)
    rangeBusyRef.current = true
    try {
      const priceScale = chart.priceScale('right')
      if (!sameKey) {
        priceScale.setAutoScale(true)
        chart.applyOptions({ rightPriceScale: { autoScale: true } })
      }
      series.setData(dataset.candles as never)
      if (containerRef.current) {
        containerRef.current.dataset.renderedBars = String(series.data().length)
        containerRef.current.dataset.renderedLastCandle = JSON.stringify(series.data()[series.data().length - 1] ?? null)
        // Minute histories can exceed the engine's function-argument limit.
        containerRef.current.dataset.renderedMaxSourceEnd = String(dataset.candles.reduce((latest, candle) => Math.max(latest, candle.replaySourceEnd ?? 0), 0))
      }
      drawingPrimitiveRef.current?.requestUpdate()
      scheduleJumpLocatorPosition()
      if (!sameKey) {
        priceScale.setAutoScale(true)
        chart.applyOptions({ rightPriceScale: { autoScale: true } })
      }
      if (dataset.candles.length) {
        if (replayCutoff !== undefined && sameKey && previousLogical && previousCount) {
          const prepended = lowerBound(dataset.candles, previousFirstTime)
          const following = previousLogical.to >= previousCount - 1
          const appended = Math.max(0, dataset.candles.length - previousCount - prepended)
          const shift = prepended + (following ? appended : 0)
          chart.timeScale().setVisibleLogicalRange({ from: previousLogical.from + shift, to: previousLogical.to + shift })
        } else if (preservePreviousRange && previousRange) {
          const nextLastTime = dataset.candles[dataset.candles.length - 1].time
          const tailDelta = replayCutoff !== undefined && Number(previousRange.to) >= previousLastTime ? Math.max(0, nextLastTime - previousLastTime) : 0
          chart.timeScale().setVisibleRange(tailDelta ? { from: (Number(previousRange.from) + tailDelta) as Time, to: (Number(previousRange.to) + tailDelta) as Time } : previousRange)
        } else if (dataset.mode === 'overview') {
          chart.timeScale().fitContent()
        } else {
          const centerIndex = Math.max(0, Math.min(dataset.candles.length - 1, lowerBound(dataset.candles, focusAnchor)))
          const half = Math.min(360, Math.max(40, Math.floor(dataset.candles.length / 2)))
          const logicalRange = initialVisibleLogicalRange(dataset.candles.length, centerIndex, half)
          if (replayCutoff !== undefined) chart.timeScale().setVisibleLogicalRange({ from: Math.max(0, centerIndex - 140), to: centerIndex + 24 })
          else if (logicalRange) chart.timeScale().setVisibleLogicalRange(logicalRange)
          // The range callback is muted during this data transaction, so keep
          // the parent-side viewport ref in step with the explicit recenter.
          viewportRef.current(focusAnchor)
        }
      }
      dataKeyRef.current = dataset.key
      const writtenRange = chartVisibleTimeRange()
      if (containerRef.current) containerRef.current.dataset.logicalRange = JSON.stringify(chart.timeScale().getVisibleLogicalRange())
      if (containerRef.current && writtenRange) {
        containerRef.current.dataset.viewportFrom = String(writtenRange.from)
        containerRef.current.dataset.viewportTo = String(writtenRange.to)
        containerRef.current.dataset.viewportCenter = String((Number(writtenRange.from) + Number(writtenRange.to)) / 2)
      }
      dataApproximateRef.current = dataset.approximate === true
      setChartRenderError(null)
    } catch (error) {
      rangeBusyRef.current = false
      console.error('Candlestick series render failed', error)
      setChartRenderError('K线渲染失败，请切换周期后重试')
      return
    }
    // The range callback is muted during this data transaction. Repaint the
    // drawing layer once the chart has applied the new series and range so
    // every point is converted through the current time/price scales.
    setDrawingRevision((value) => value + 1)
    const shouldReportSyncedRange = syncVisibleRange !== null && replayCutoff === undefined
    const finalizeFrame = window.requestAnimationFrame(() => {
      rangeBusyRef.current = false
      scheduleJumpLocatorPosition()
      if (chartRef.current === chart) {
        // Range changes settle on the chart's animation frame. Record the
        // resulting viewport, rather than leaving the previous range in QA data.
        const settledRange = chartVisibleTimeRange()
        if (containerRef.current && settledRange) {
          containerRef.current.dataset.viewportFrom = String(settledRange.from)
          containerRef.current.dataset.viewportTo = String(settledRange.to)
          containerRef.current.dataset.viewportCenter = String((settledRange.from + settledRange.to) / 2)
          containerRef.current.dataset.logicalRange = JSON.stringify(chart.timeScale().getVisibleLogicalRange())
        }
        if (dataset.frame?.provider) {
          const range = chart.timeScale().getVisibleLogicalRange()
          const bars = range && series.barsInLogicalRange(range)
          if (range && bars && bars.barsBefore < Math.max(350, (range.to - range.from) * 2)) adjacentRef.current('older')
        }
        if (shouldReportSyncedRange) {
          const visibleRange = chart.timeScale().getVisibleRange()
          if (visibleRange && typeof visibleRange.from === 'number' && typeof visibleRange.to === 'number') {
            // A newly selected timeframe can only have a resident subset of
            // the previous absolute range. Report the actual clamped range
            // so the other pane adopts the same usable window immediately.
            visibleRangeRef.current(panel, { from: visibleRange.from, to: visibleRange.to })
          }
        }
        setDrawingRevision((value) => value + 1)
      }
    })
    return () => window.cancelAnimationFrame(finalizeFrame)
  }, [dataset.candles, dataset.key, dataset.mode, dataset.status, focusAnchor])

  // Apply parent-provided sync state after the new candle series and its
  // default focus range have been written. Applying it before the data effect
  // lets a timeframe change immediately overwrite the shared range again.
  useEffect(() => {
    if (syncVisibleRange) applyVisibleRangeSync(syncVisibleRange)
  }, [dataset.candles, dataset.key, dataset.status, syncVisibleRange?.from, syncVisibleRange?.to])

  useEffect(() => {
    if (syncCrosshairSource === panel) {
      crosshairTimeRef.current = syncCrosshairTime
      return
    }
    applyCrosshairSyncTime(syncCrosshairTime)
  }, [panel, syncCrosshairSource, syncCrosshairTime])

  useEffect(() => {
    applyCrosshairSyncTime(crosshairTimeRef.current)
  }, [chartSize.height, chartSize.width, dataset.candles, dataset.key, dataset.status])

  useEffect(() => {
    const chart = chartRef.current
    if (!chart || !jumpRequest || jumpRequest.resolvedTime !== null
      || jumpRequest.target !== panel
      || jumpRequest.symbol !== trade.baseSymbol || jumpRequest.timeframe !== timeframe) return
    // The focus anchor is part of the detail dataset key. Do not resolve a
    // request against the previous resident chunks during the render in which
    // a newer jump has already changed that anchor; the progressive loader
    // will publish the new key after its targeted chunks arrive.
    const expectedDatasetKey = `${trade.baseSymbol}|${timeframe}|${dataset.mode}|${focusAnchor}`
    const matchesContext = dataset.frame?.provider
      ? dataset.key.startsWith(`binance|${trade.baseSymbol}|${timeframe}|${focusAnchor}|`)
      : dataset.key === expectedDatasetKey
    if (dataset.mode === 'detail' && !matchesContext) return
    const candles = dataset.candles
    const interval = dataset.frame?.intervalSeconds ?? timeframeSeconds[timeframe]
    if (!candles.length || jumpRequest.time < candles[0].time || jumpRequest.time >= candles[candles.length - 1].time + interval) return
    const centerIndex = nearestCandleIndex(candles, jumpRequest.time)
    if (centerIndex < 0) return
    const resolvedTime = candles[centerIndex].time
    const half = Math.min(360, Math.max(40, Math.floor(candles.length / 2)))
    const logicalRange = initialVisibleLogicalRange(candles.length, centerIndex, half)
    if (logicalRange) chart.timeScale().setVisibleLogicalRange(logicalRange)
    viewportRef.current(resolvedTime)
    onJumpHandled?.(panel, jumpRequest.id, resolvedTime)
    scheduleJumpLocatorPosition()
  }, [dataset.candles, dataset.frame?.intervalSeconds, dataset.key, dataset.mode, focusAnchor, jumpRequest?.id, jumpRequest?.resolvedTime, jumpRequest?.symbol, jumpRequest?.target, jumpRequest?.time, jumpRequest?.timeframe, onJumpHandled, panel, timeframe, trade.baseSymbol])

  useEffect(() => {
    scheduleJumpLocatorPosition()
  }, [chartSize.height, chartSize.width, dataset.candles, dataset.key, jumpRequest?.id, jumpRequest?.resolvedTime, timeframe, trade.baseSymbol])

  useLayoutEffect(() => {
    const markerApi = markersRef.current
    if (!markerApi) return
    const markers = markerGroups.flatMap((group, groupIndex) => {
      const target = group.members[0]
      const action = target.action
      const baseId = markerObjectId(group, groupIndex)
      const selected = selectedGroupKey === group.key
        || (selectedTradeKey !== null && markerGroupHasTrade(group, selectedTradeKey) && group.members.some((member) => member.tradeKey === selectedTradeKey && member.kind === 'entry'))
      const isEntry = target.kind === 'entry'
      const marker = {
        id: baseId,
        time: group.time as Time,
        position: group.position,
        color: MARKER_COLORS[action],
        shape: isEntry ? (action === 'openLong' ? 'arrowUp' as const : 'arrowDown' as const) : 'circle' as const,
        text: markerGroupLabel(group),
        // The native bar-marker layout already keeps the shape outside the
        // candle. A tiny size cue is enough for selection without adding a
        // second stacked marker or changing the semantic color.
        size: (group.members.length > 1 ? 1.1 : 1) * (!allMarkersMode && selected ? 1.06 : 1),
      }
      // Transparent hit/halo markers participate in the plugin's above/below
      // bar stacking and make the visible marker look artificially detached.
      return [marker]
    }).flat()
    markerApi.setMarkers(markers)
    if (containerRef.current) containerRef.current.dataset.renderedMarkers = JSON.stringify(markers)
  }, [allMarkersMode, markerGroups, selectedGroupKey, selectedTradeKey])

  const drawingGeometries = useMemo(() => {
    const chart = chartRef.current
    const series = seriesRef.current
    if (!chart || !series || chartSize.width <= 0 || chartSize.height <= 0) {
      drawingGeometryRef.current = []
      return []
    }
    void drawingRevision
    const visibleDrawings: DrawingObject[] = [...drawings]
    if (drawingDraft) visibleDrawings.push({ id: 'draft', ...drawingDraft })
    const geometries = visibleDrawings.map((drawing) => buildDrawingScreenGeometry(drawing, chart, series, dataset.candles))
    drawingGeometryRef.current = geometries
    return geometries
  }, [chartSize, dataset.candles, drawingDraft, drawingRevision, drawings])
  const selectedDrawing = selectedDrawingId ? drawings.find((drawing) => drawing.id === selectedDrawingId) ?? null : null
  const drawingPlotWidth = chartRef.current ? Math.min(chartSize.width, chartRef.current.timeScale().width()) : chartSize.width
  const currentTextPoint = textEditor && chartRef.current && seriesRef.current
    ? drawingScreenPoint(chartRef.current, seriesRef.current, textEditor.point, dataset.candles)
    : null
  const drawingEditorPosition = currentTextPoint ? {
    left: Math.max(6, Math.min(Math.max(6, chartSize.width - 210), currentTextPoint.x)),
    top: Math.max(44, Math.min(Math.max(44, chartSize.height - 42), currentTextPoint.y - 17)),
  } : null

  const renderError = chartRenderError ?? volumeRenderError
  const overlay = renderError
    ?? jumpDateError
    ?? (dataset.status === 'unavailable'
    ? '行情不可用'
    : dataset.status === 'error'
      ? dataset.error ?? '完整历史载入失败'
      : dataset.status === 'loading'
        ? '正在载入完整历史…'
        : null)
  const jumpMarkerLabel = jumpRequest
    && jumpRequest.target === panel
    && jumpLocatorShouldRender(jumpRequest.source, jumpRequest.resolvedTime)
    && jumpRequest.symbol === trade.baseSymbol
    && jumpRequest.timeframe === timeframe
    ? formatJumpMarkerDateTime(jumpRequest.resolvedTime!)
    : null

  return (
    <div
      className={`chart-stage ${isActive ? 'is-active' : ''}`}
      data-panel={panel}
      data-symbol={trade.baseSymbol}
      data-timeframe={timeframe}
      data-dataset-key={dataset.key}
      data-chart-instance={chartInstance.current}
      data-replay-cutoff={replayCutoff}
      data-replay-source-end={dataset.candles[dataset.candles.length - 1]?.replaySourceEnd}
      data-last-bar={dataset.candles[dataset.candles.length - 1]?.time}
      data-last-close={dataset.candles[dataset.candles.length - 1]?.close}
      data-last-volume={dataset.candles[dataset.candles.length - 1]?.volume}
      data-drawing-count={drawings.length}
      data-dataset-status={dataset.status}
      data-focus-anchor={focusAnchor}
      data-selected-trade-key={selectedTradeKey ?? ''}
      data-selected-group-key={selectedGroupKey ?? ''}
      data-highlighted-trade-key={highlightedTradeKey ?? ''}
      data-all-markers={allMarkersMode ? 'true' : 'false'}
      data-volume-visible={showVolume ? 'true' : 'false'}
      data-volume-scale-mode={showVolume ? volumeScaleMode : 'auto'}
      data-volume-bars={String(volumeBarCount)}
      data-marker-group-count={markerGroups.length}
      data-jump-request-id={jumpRequest?.id ?? ''}
      data-jump-request-source={jumpRequest?.source ?? ''}
      data-jump-resolved-time={jumpRequest?.resolvedTime ?? ''}
    >
      <div className="chart-symbol-control">
        <select
          className="symbol-switcher chart-symbol-switcher"
          value={trade.baseSymbol}
          onPointerDown={() => onActivate(panel)}
          onFocus={() => onActivate(panel)}
          onChange={(event) => {
            onActivate(panel)
            onSelectSymbol(event.target.value)
          }}
          aria-label={panel === 'primary' ? '主图标的' : panel === 'secondary' ? '副图标的' : panel === 'tertiary' ? '第三窗标的' : '第四窗标的'}
        >
          {symbols.map((symbol) => <option key={symbol} value={symbol}>{symbol}{replayCutoff === undefined ? 'USDT' : ''}</option>)}
        </select>
        {onSearchSymbol && <button className="replay-search-button" aria-label="搜索合约" onClick={onSearchSymbol}>⌕</button>}
      </div>
      {showDrawingToolbar && <>
        <div
          ref={drawingToolbarRef}
          className={`drawing-toolbar ${drawingToolbarDragging ? 'is-dragging' : ''}`}
          style={{ left: drawingToolbarPosition.left, top: drawingToolbarPosition.top }}
          role="toolbar"
          aria-label="画图工具"
        >
          <button
            type="button"
            className="drawing-toolbar-handle"
            ref={drawingToolbarHandleRef}
            aria-label="拖动画图工具栏"
            title="拖动画图工具栏"
            onPointerDown={handleDrawingToolbarPointerDown}
            onPointerUp={finishDrawingToolbarDrag}
            onPointerCancel={finishDrawingToolbarDrag}
          >
            <span className="drawing-toolbar-grip" aria-hidden="true" />
          </button>
          {DRAWING_TOOL_ORDER.map((toolType) => {
            const item = DRAWING_TOOL_ITEMS.find((candidate) => candidate.type === toolType)
            if (!item) return null
            if (toolType === 'fib') return [
              <span key="volume-divider" className="drawing-toolbar-divider" aria-hidden="true" />,
              <button
                key="volume"
                type="button"
                className={`drawing-tool ${toolbarShowVolume ? 'active' : ''}`}
                data-drawing-tool="volume"
                aria-label="成交量"
                aria-pressed={toolbarShowVolume}
                title="成交量"
                onClick={toggleToolbarVolume}
              >
                <VolumeIcon />
              </button>,
              <button
                key={item.type}
                type="button"
                className={`drawing-tool ${drawingTool === item.type ? 'active' : ''}`}
                data-drawing-tool={item.type}
                aria-label={item.label}
                aria-pressed={drawingTool === item.type}
                title={item.label}
                onClick={() => chooseDrawingTool(item.type)}
              >
                <DrawingToolIcon type={item.type} />
              </button>,
            ]
            return <button
              key={item.type}
              type="button"
              className={`drawing-tool ${drawingTool === item.type ? 'active' : ''}`}
              data-drawing-tool={item.type}
              aria-label={item.label}
              aria-pressed={drawingTool === item.type}
              title={item.label}
              onClick={() => chooseDrawingTool(item.type)}
            >
              <DrawingToolIcon type={item.type} />
            </button>
          })}
          <span className="drawing-toolbar-divider" aria-hidden="true" />
          <button
            type="button"
            className="drawing-delete"
            aria-label="删除绘图"
            title={drawingToolbarStatus
              ? drawingToolbarStatus.selected ? '删除当前分屏选中绘图' : drawingToolbarStatus.count ? '删除当前分屏全部绘图' : '当前分屏暂无绘图可删除'
              : selectedDrawingId ? '删除选中绘图' : drawings.length ? '删除全部绘图' : '暂无绘图可删除'}
            disabled={drawingToolbarStatus ? drawingToolbarStatus.count === 0 : !drawings.length}
            onClick={onDrawingDeleteRequest ?? handleDeleteDrawing}
          >
            <DrawingDeleteIcon />
          </button>
        </div>
        {selectedDrawing?.type === 'fib' && selectedDrawing.levels && <div
          className="drawing-fib-editor"
          style={{ left: drawingToolbarPosition.left, top: drawingToolbarPosition.top + 40 }}
          role="group"
          aria-label="Fib比例编辑"
        >
          <span>Fib比例</span>
          {selectedDrawing.levels.map((level, index) => (
            <label key={`${selectedDrawing.id}-${index}`}>
              <span>{index + 1}</span>
              <input
                type="number"
                step="0.001"
                aria-label={`Fib比例 ${index + 1}`}
                value={level}
                onFocus={() => beginFibLevelEdit(selectedDrawing.id, index)}
                onBlur={finishFibLevelEdit}
                onChange={(event) => updateFibLevel(selectedDrawing.id, index, event.target.value)}
              />
            </label>
          ))}
        </div>}
      </>}
      <div ref={containerRef} className="chart-canvas" tabIndex={0} aria-label={`${trade.baseSymbol} ${timeframeNames[timeframe]} K线图`} />
      {onReplaySelect && <ReplayStartSelector chart={chartRef.current} candles={dataset.candles} onCancel={onCancelReplaySelect!} />}
      {replayPaper && !onReplaySelect && isActive && <ReplayOrderPreview chart={chartRef.current} series={seriesRef.current} paper={replayPaper} symbol={trade.baseSymbol} tick={replayTickSize || .01} ready={!!replayTradingReady} />}
      {replayPaper && !onReplaySelect && <ReplayPositionOverlay chart={chartRef.current} series={seriesRef.current} paper={replayPaper} symbol={trade.baseSymbol} tick={replayTickSize || .01} ready={!!replayTradingReady} onEditStart={onReplayProtectionEdit!} />}
      {jumpMarkerLabel && <div
        ref={jumpLocatorRef}
        className="jump-date-locator"
        data-testid="jump-date-marker"
        aria-label={`${jumpMarkerLabel.date} ${jumpMarkerLabel.time}`}
      >
        <span ref={jumpLocatorLabelRef} className="jump-date-locator-label">
          <span>{jumpMarkerLabel.date}</span>
          <span>{jumpMarkerLabel.time}</span>
          <button
            type="button"
            className="jump-date-locator-close"
            aria-label="清除跳转日期标记"
            title="清除跳转日期标记"
            onClick={() => onClearJumpMarker?.()}
          >×</button>
        </span>
      </div>}
      <svg
        className="drawing-layer"
        style={{ display: 'none' }}
        width={chartSize.width}
        height={chartSize.height}
        viewBox={`0 0 ${Math.max(1, chartSize.width)} ${Math.max(1, chartSize.height)}`}
        aria-hidden="true"
      >
        {drawingGeometries.map((geometry) => {
          const drawing = geometry.drawing
          const selected = drawing.id === selectedDrawingId
          const color = drawing.type === 'fib' ? DRAWING_FIB_BLACK : DRAWING_BLUE
          const opacity = drawing.id === 'draft' ? 0.58 : 0.92
          const lineProps = { stroke: color, strokeWidth: 2, fill: 'none', opacity }
          const first = geometry.points[0]
          const last = geometry.points[geometry.points.length - 1]
          const previous = geometry.points[geometry.points.length - 2]
          if (drawing.type === 'horizontal' && geometry.horizontalY !== null) {
            return <g key={drawing.id} className={`drawing-object ${selected ? 'selected' : ''}`}>
              <line x1={0} x2={drawingPlotWidth} y1={geometry.horizontalY} y2={geometry.horizontalY} {...lineProps} />
            </g>
          }
          if (drawing.type === 'rectangle' && geometry.rectangle) {
            return <g key={drawing.id} className={`drawing-object ${selected ? 'selected' : ''}`}>
              <rect x={geometry.rectangle.x} y={geometry.rectangle.y} width={geometry.rectangle.width} height={geometry.rectangle.height} stroke={color} strokeWidth={2} fill={DRAWING_BLUE} fillOpacity={0.1} opacity={opacity} />
            </g>
          }
          if (drawing.type === 'fib') {
            return <g key={drawing.id} className={`drawing-object ${selected ? 'selected' : ''}`}>
              {geometry.fibLines.map((line) => <g key={`${drawing.id}-${line.value}`}>
                {geometry.fibRange && <line x1={geometry.fibRange.x1} x2={geometry.fibRange.x2} y1={line.y} y2={line.y} {...lineProps} />}
                {geometry.fibRange && <text x={geometry.fibRange.x1 + 6} y={line.y - 4} fill={color} fontSize={11} fontWeight={600}>{formatFibRatio(line.value)}</text>}
              </g>)}
            </g>
          }
          if (drawing.type === 'text' && geometry.textAnchor && drawing.text) {
            return <g key={drawing.id} className={`drawing-object ${selected ? 'selected' : ''}`}>
              <text x={geometry.textAnchor.x} y={geometry.textAnchor.y} fill={color} fontSize={13} fontWeight={650}>{drawing.text}</text>
            </g>
          }
          if (drawing.type === 'path') {
            const points = geometry.points.flatMap((point) => point ? [`${point.x},${point.y}`] : [])
            return <g key={drawing.id} className={`drawing-object ${selected ? 'selected' : ''}`}>
              {points.length > 1 && <polyline points={points.join(' ')} {...lineProps} strokeLinecap="butt" strokeLinejoin="miter" />}
              {drawing.id !== 'draft' && last && previous && <polygon points={drawingArrowPoints(last, previous)} fill={color} stroke={color} strokeWidth={2} opacity={opacity} />}
            </g>
          }
          if (drawing.type === 'measure' && first && last) {
            const measure = drawingMeasureDetails(drawing, dataset.candles)
            if (!measure) return null
            const left = Math.min(first.x, last.x)
            const right = Math.max(first.x, last.x)
            const top = Math.min(first.y, last.y)
            const bottom = Math.max(first.y, last.y)
            const middleX = (left + right) / 2
            const middleY = (top + bottom) / 2
            const measureColor = measure.delta >= 0 ? '#12a780' : '#ef6674'
            const maxBoxWidth = Math.max(170, drawingPlotWidth - 12)
            const boxWidth = Math.min(286, maxBoxWidth)
            const boxX = Math.max(6, Math.min(Math.max(6, drawingPlotWidth - boxWidth - 6), middleX - boxWidth / 2))
            const belowY = bottom + 12
            const boxY = belowY + 48 <= chartSize.height ? belowY : Math.max(8, top - 60)
            const [headline, ...detailParts] = measure.summary.split(' · ')
            const details = detailParts.join(' · ')
            return <g key={drawing.id} className={`drawing-object ${selected ? 'selected' : ''} drawing-measure-object`}>
              <rect x={left} y={top} width={right - left} height={bottom - top} fill={measureColor} fillOpacity={drawing.id === 'draft' ? 0.08 : 0.12} stroke="none" />
              <line x1={left} y1={top} x2={right} y2={top} stroke={measureColor} strokeWidth={2} opacity={opacity} />
              <line x1={left} y1={bottom} x2={right} y2={bottom} stroke={measureColor} strokeWidth={2} opacity={opacity} />
              <line x1={left} y1={top} x2={left} y2={bottom} stroke={measureColor} strokeWidth={2} opacity={opacity} />
              <line x1={right} y1={top} x2={right} y2={bottom} stroke={measureColor} strokeWidth={2} opacity={opacity} />
              <line x1={left} y1={middleY} x2={right} y2={middleY} stroke={measureColor} strokeWidth={2} opacity={0.72} />
              <line x1={middleX} y1={top} x2={middleX} y2={bottom} stroke={measureColor} strokeWidth={2} opacity={0.72} />
              <polygon points={`${right},${middleY} ${right - 8},${middleY - 4} ${right - 8},${middleY + 4}`} fill={measureColor} opacity={opacity} />
              <polygon points={`${middleX},${bottom} ${middleX - 4},${bottom - 8} ${middleX + 4},${bottom - 8}`} fill={measureColor} opacity={opacity} />
              <g className="drawing-measure-card">
                <rect x={boxX} y={boxY} width={boxWidth} height={48} rx={6} fill={measureColor} opacity={drawing.id === 'draft' ? 0.76 : 0.94} />
                <text x={boxX + 10} y={boxY + 19} fill="#ffffff" fontSize={12} fontWeight={700}>{headline}</text>
                <text x={boxX + 10} y={boxY + 37} fill="#ffffff" fontSize={11} fontWeight={650}>{details}</text>
              </g>
            </g>
          }
          if (drawing.type === 'trend' && first && last) {
            return <g key={drawing.id} className={`drawing-object ${selected ? 'selected' : ''}`}>
              <line x1={first.x} y1={first.y} x2={last.x} y2={last.y} {...lineProps} strokeLinecap="butt" />
            </g>
          }
          return null
        })}
      </svg>
      {textEditor && drawingEditorPosition && <form
        className="drawing-text-editor"
        style={{ left: drawingEditorPosition.left, top: drawingEditorPosition.top }}
        onSubmit={(event) => { event.preventDefault(); commitTextEditor() }}
      >
        <input
          ref={textInputRef}
          value={textEditor.value}
          aria-label="文字标注内容"
          placeholder="输入文字"
          onChange={(event) => setTextEditor((current) => current ? { ...current, value: event.target.value } : current)}
          onKeyDown={(event) => {
            if (event.key === 'Escape') { event.preventDefault(); setTextEditor(null) }
          }}
        />
        <button type="submit" aria-label="确认文字标注">✓</button>
      </form>}
      {overlay && <div className={`chart-overlay ${renderError ? 'error' : jumpDateError ? 'jump-date-error' : dataset.status}`}><div><strong>{overlay}</strong>{!renderError && !jumpDateError && dataset.status === 'error' && dataset.mode === 'detail' && <button onClick={onRetry}>重试失败分块</button>}</div></div>}
      {dataset.loadingMore && <div className="loading-chip">{dataset.approximate ? '正在载入精细K线…' : '正在载入相邻历史…'}</div>}
      {!dataset.loadingMore && dataset.approximate && dataset.error && <div className="loading-chip history-warning">当前显示真实概览 K 线<button type="button" onClick={onRetry}>重试精细 K 线</button></div>}
    </div>
  )
}

function GoToDateDialog({
  initialTime,
  onClose,
  onSubmit,
}: {
  initialTime: number
  onClose: () => void
  onSubmit: (time: number) => string | null | Promise<string | null>
}) {
  const initialDate = formatGotoDate(initialTime)
  const [dateValue, setDateValue] = useState(initialDate)
  const [timeValue, setTimeValue] = useState(formatGotoTime(initialTime))
  const [calendarMonth, setCalendarMonth] = useState<CalendarMonth>(() => calendarMonthForDate(initialDate, { year: 1970, month: 1 }))
  const [error, setError] = useState('')
  const dateInputRef = useRef<HTMLInputElement>(null)

  useEffect(() => {
    const nextDate = formatGotoDate(initialTime)
    setDateValue(nextDate)
    setTimeValue(formatGotoTime(initialTime))
    setCalendarMonth(calendarMonthForDate(nextDate, { year: 1970, month: 1 }))
    setError('')
    window.requestAnimationFrame(() => dateInputRef.current?.focus())
  }, [initialTime])

  useEffect(() => {
    const keyHandler = (event: KeyboardEvent) => {
      if (event.key !== 'Escape') return
      event.preventDefault()
      event.stopPropagation()
      onClose()
    }
    window.addEventListener('keydown', keyHandler, true)
    return () => window.removeEventListener('keydown', keyHandler, true)
  }, [onClose])

  async function submitValues() {
    const nextDate = dateValue.trim()
    const nextTime = timeValue.trim()
    if (!nextDate) {
      setError('请输入日期')
      return
    }
    if (!/^\d{4}-\d{2}-\d{2}$/.test(nextDate)) {
      setError('日期格式应为 YYYY-MM-DD')
      return
    }
    if (!nextTime) {
      setError('请输入时间')
      return
    }
    if (!/^\d{2}:\d{2}$/.test(nextTime)) {
      setError('时间格式应为 HH:mm')
      return
    }
    const target = parseGotoDateTime(nextDate, nextTime)
    if (target === null) {
      setError('日期或时间无效')
      return
    }
    const result = await onSubmit(target)
    if (result) {
      setError(result)
      return
    }
    onClose()
  }

  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    submitValues()
  }

  const cells = calendarCells(calendarMonth)
  return <div className="goto-date-backdrop" onMouseDown={onClose}>
    <section
      className="goto-date-dialog"
      role="dialog"
      aria-modal="true"
      aria-labelledby="goto-date-title"
      onMouseDown={(event) => event.stopPropagation()}
    >
      <form onSubmit={submit}>
        <div className="goto-date-head">
          <h2 id="goto-date-title">前往到</h2>
          <button type="button" className="goto-date-close" onClick={onClose} aria-label="关闭前往日期">×</button>
        </div>
        <div className="goto-date-tabs" aria-hidden="true">
          <span className="active">日期</span>
          <span>自定义范围</span>
        </div>
        <div className="goto-date-fields">
          <label className="goto-date-field">
            <span className="sr-only">日期</span>
            <input
              ref={dateInputRef}
              value={dateValue}
              inputMode="numeric"
              placeholder="YYYY-MM-DD"
              aria-label="日期，格式 YYYY-MM-DD"
              onKeyDown={(event) => {
                if (event.key !== 'Enter' && event.key !== 'NumpadEnter' && event.code !== 'Enter') return
                event.preventDefault()
                submitValues()
              }}
              onChange={(event) => {
                const next = event.target.value
                setDateValue(next)
                setCalendarMonth((current) => calendarMonthForDate(next, current))
                setError('')
              }}
            />
            <CalendarIcon />
          </label>
          <label className="goto-date-field">
            <span className="sr-only">时间</span>
            <input
              value={timeValue}
              inputMode="numeric"
              placeholder="HH:mm"
              aria-label="时间，格式 HH:mm"
              onKeyDown={(event) => {
                if (event.key !== 'Enter' && event.key !== 'NumpadEnter' && event.code !== 'Enter') return
                event.preventDefault()
                submitValues()
              }}
              onChange={(event) => { setTimeValue(event.target.value); setError('') }}
            />
            <ClockIcon />
          </label>
        </div>
        <div className="goto-date-calendar" aria-label="日期选择日历">
          <div className="goto-date-month-head">
            <button type="button" onClick={() => setCalendarMonth((current) => shiftCalendarMonth(current, -1))} aria-label="上一个月">‹</button>
            <strong>{calendarMonth.year}年{calendarMonth.month}月</strong>
            <button type="button" onClick={() => setCalendarMonth((current) => shiftCalendarMonth(current, 1))} aria-label="下一个月">›</button>
          </div>
          <div className="goto-date-weekdays" aria-hidden="true">
            {['周一', '周二', '周三', '周四', '周五', '周六', '周日'].map((weekday) => <span key={weekday}>{weekday}</span>)}
          </div>
          <div className="goto-date-days">
            {cells.map((day, index) => day === null ? <span key={`empty-${index}`} aria-hidden="true" /> : (() => {
              const dayValue = `${calendarMonth.year}-${String(calendarMonth.month).padStart(2, '0')}-${String(day).padStart(2, '0')}`
              return <button
                key={dayValue}
                type="button"
                className={dateValue === dayValue ? 'selected' : ''}
                onClick={() => { setDateValue(dayValue); setError('') }}
                aria-label={dayValue}
                aria-pressed={dateValue === dayValue}
              >{day}</button>
            })())}
          </div>
        </div>
        {error && <p className="goto-date-error" role="alert">{error}</p>}
        <div className="goto-date-actions">
          <button type="button" className="goto-date-cancel" onClick={onClose}>取消</button>
          <button type="submit" className="goto-date-submit">前往到</button>
        </div>
      </form>
    </section>
  </div>
}

const SUPPORT_QR_IMAGES = [
  { label: '微信支付', src: '/assets/c844cf8dad23885ac609963d5c77f6f6.webp', fallbackSrc: '/assets/c844cf8dad23885ac609963d5c77f6f6.jpg', alt: '微信支付收款码' },
  { label: '支付宝', src: '/assets/3cb02980be9ebe32816cd96472c4180d.webp', fallbackSrc: '/assets/3cb02980be9ebe32816cd96472c4180d.jpg', alt: '支付宝收款码' },
] as const

let supportQrPreloaders: HTMLImageElement[] | null = null

function preloadSupportQrImages() {
  if (typeof window === 'undefined' || supportQrPreloaders) return
  supportQrPreloaders = SUPPORT_QR_IMAGES.map(({ src }) => {
    const image = new window.Image()
    image.decoding = 'async'
    image.setAttribute('fetchpriority', 'low')
    image.src = src
    return image
  })
}

function SupportAuthorDialog({ onClose }: { onClose: () => void }) {
  const [enlargedImage, setEnlargedImage] = useState<typeof SUPPORT_QR_IMAGES[number] | null>(null)

  useEffect(() => {
    const keyHandler = (event: KeyboardEvent) => {
      if (event.key !== 'Escape') return
      event.preventDefault()
      event.stopPropagation()
      if (enlargedImage) setEnlargedImage(null)
      else onClose()
    }
    window.addEventListener('keydown', keyHandler, true)
    return () => window.removeEventListener('keydown', keyHandler, true)
  }, [enlargedImage, onClose])

  return <>
    <div className="support-backdrop" onMouseDown={onClose}>
      <section
        className="support-dialog"
        role="dialog"
        aria-modal="true"
        aria-label="支持作者"
        onMouseDown={(event) => event.stopPropagation()}
      >
        <button type="button" className="support-close" onClick={onClose} aria-label="关闭支持作者">×</button>
        <div className="support-copy">
          <p>如果这个工具帮你少走一点弯路、少交一次学费，欢迎请我喝杯咖啡☕</p>
          <p>目前所有功能免费，赞赏只为支持它继续进化。</p>
        </div>
        <div className="support-payments">
          {SUPPORT_QR_IMAGES.map((image) => (
            <figure className="support-payment" key={image.src}>
              <figcaption>{image.label}</figcaption>
              <button
                type="button"
                className="support-qr-button"
                onClick={() => setEnlargedImage(image)}
                aria-label={`放大${image.alt}`}
              >
                <picture>
                  <source srcSet={image.src} type="image/webp" />
                  <img src={image.fallbackSrc} alt={image.alt} loading="eager" decoding="async" />
                </picture>
              </button>
            </figure>
          ))}
        </div>
      </section>
    </div>
    {enlargedImage && <div className="support-qr-lightbox" onMouseDown={() => setEnlargedImage(null)}>
      <div className="support-qr-lightbox-panel" onMouseDown={(event) => event.stopPropagation()}>
        <button type="button" className="support-close" onClick={() => setEnlargedImage(null)} aria-label="关闭放大收款码">×</button>
        <picture>
          <source srcSet={enlargedImage.src} type="image/webp" />
          <img src={enlargedImage.fallbackSrc} alt={enlargedImage.alt} loading="eager" decoding="async" />
        </picture>
      </div>
    </div>}
  </>
}

function SupportAuthorButton() {
  const [open, setOpen] = useState(false)

  useEffect(() => {
    const timer = window.setTimeout(preloadSupportQrImages, 1800)
    return () => window.clearTimeout(timer)
  }, [])

  return <>
    <button
      type="button"
      className="support-button"
      onPointerEnter={preloadSupportQrImages}
      onFocus={preloadSupportQrImages}
      onTouchStart={preloadSupportQrImages}
      onClick={() => { preloadSupportQrImages(); setOpen(true) }}
      aria-label="支持作者"
      aria-haspopup="dialog"
      aria-expanded={open}
      title="请我喝杯咖啡"
    >
      <SupportIcon />
    </button>
    {open && createPortal(<SupportAuthorDialog onClose={() => setOpen(false)} />, document.body)}
  </>
}

const REBATE_PLATFORMS = [
  { id: 'okx', label: '欧易', icon: '/rebate/logos/okx.png', title: '欧易官方注册链接（20%自+20%手）', detail: '官方注册 · 返佣对接' },
  { id: 'binance', label: '币安', icon: '/rebate/logos/binance.png', title: '币安官方链接（40%手）', detail: '手动返 · 注册完成后联系我对接' },
  { id: 'bitget', label: 'Bitget', icon: '/rebate/logos/bitget.png', title: 'BG 第三大所（20%自+40%手）', detail: '节点对接 · 返佣方案' },
  { id: 'gate', label: '芝麻 Gate', icon: '/rebate/logos/gate.png', title: '芝麻 Gate（20%自+55%手，合计 75%）', detail: '专享高返 · 灵活结算' },
  { id: 'weex', label: 'Weex', icon: '/rebate/logos/weex.png', title: 'Weex官方注册链接（40%自+35%手）', detail: '无需实名即可使用' },
  { id: 'bitlanglang', label: 'Bit浪浪', icon: '/rebate/logos/wave.png', title: 'Bit浪浪22-24年5000等交割单', detail: '浪浪、比特皇、老恶魔等币圈大型KOL｜内部课程详细交易系统找我' },
] as const

type RebatePlatform = typeof REBATE_PLATFORMS[number]

function RebateBenefitsDialog({ onClose, onContact, contactOpen }: { onClose: () => void; onContact: (platform: RebatePlatform) => void; contactOpen: boolean }) {
  useEffect(() => {
    if (contactOpen) return
    const keyHandler = (event: KeyboardEvent) => {
      if (event.key !== 'Escape') return
      event.preventDefault()
      event.stopPropagation()
      onClose()
    }
    window.addEventListener('keydown', keyHandler, true)
    return () => window.removeEventListener('keydown', keyHandler, true)
  }, [contactOpen, onClose])

  return <div className="rebate-page-backdrop" onMouseDown={onClose}>
    <section
      className="rebate-page"
      role="dialog"
      aria-modal="true"
      aria-label="高返权益平台福利"
      aria-hidden={contactOpen}
      onMouseDown={(event) => event.stopPropagation()}
    >
      <button type="button" className="rebate-page-close" onClick={onClose} aria-label="关闭高返权益">×</button>
      <div className="rebate-page-head">
        <div className="rebate-page-intro" aria-label="返佣说明">
          <p>推荐使用欧易、币安交易所</p>
          <p>各大平台节点主理人</p>
          <p>点位置顶｜大户日结｜普户周结</p>
          <p className="rebate-page-contact-line">邀请链接/手返部分请联系WX：Spiral_YZL</p>
        </div>
      </div>
      <div className="rebate-platform-list">
        {REBATE_PLATFORMS.map((platform) => (
          <button type="button" className={`rebate-platform-card rebate-platform-card-${platform.id}`} key={platform.id} onClick={() => onContact(platform)}>
            <img className={`rebate-platform-logo rebate-platform-logo-${platform.id}`} src={platform.icon} alt="" aria-hidden="true" />
            <span className="rebate-platform-copy">
              <strong>{platform.title}</strong>
              <small>{platform.detail}</small>
            </span>
            <span className="rebate-platform-more" aria-hidden="true">⋮</span>
          </button>
        ))}
      </div>
      <p className="rebate-page-foot">点击任意平台卡片，获取返手续费链接</p>
    </section>
  </div>
}

function RebateContactDialog({ platform, onClose }: { platform: RebatePlatform; onClose: () => void }) {
  const [copied, setCopied] = useState(false)

  useEffect(() => {
    const keyHandler = (event: KeyboardEvent) => {
      if (event.key !== 'Escape') return
      event.preventDefault()
      event.stopPropagation()
      onClose()
    }
    window.addEventListener('keydown', keyHandler, true)
    return () => window.removeEventListener('keydown', keyHandler, true)
  }, [onClose])

  async function copyWechat() {
    try {
      if (!navigator.clipboard) return
      await navigator.clipboard.writeText('Spiral_YZL')
      setCopied(true)
      window.setTimeout(() => setCopied(false), 1800)
    } catch {
      setCopied(false)
    }
  }

  return <div className="rebate-contact-backdrop" onMouseDown={onClose}>
    <section
      className="rebate-contact-dialog"
      role="dialog"
      aria-modal="true"
      aria-labelledby="rebate-contact-title"
      onMouseDown={(event) => event.stopPropagation()}
    >
      <button type="button" className="rebate-contact-close" onClick={onClose} aria-label="关闭返手续费链接">×</button>
      <div className="rebate-contact-content">
        <span className="rebate-contact-badge">返佣对接 · {platform.label}</span>
        <div className="rebate-contact-mark" aria-hidden="true"><img className="rebate-contact-platform-logo" src={platform.icon} alt="" /></div>
        <h2 id="rebate-contact-title">返手续费链接</h2>
        <p className="rebate-contact-message">请联系微信获取专属链接</p>
        <div className="rebate-contact-code">
          <span className="rebate-contact-code-label">WX</span>
          <strong>Spiral_YZL</strong>
          <button type="button" onClick={copyWechat}>{copied ? '已复制' : '复制微信号'}</button>
        </div>
        <p className="rebate-contact-note">返手续费链接请联系WX：Spiral_YZL</p>
        <p className="rebate-contact-hint">当前平台：{platform.label} · 添加时备注“返佣”，方便快速对接。</p>
      </div>
    </section>
  </div>
}

// Temporarily unpublished. Set to true to restore the entry; keep dialogs and assets.
const REBATE_BENEFITS_ENABLED = false

function RebateBenefitsButton() {
  const [benefitsOpen, setBenefitsOpen] = useState(false)
  const [contactPlatform, setContactPlatform] = useState<RebatePlatform | null>(null)

  function openContact(platform: RebatePlatform) {
    setContactPlatform(platform)
  }

  function closeContact() {
    setContactPlatform(null)
  }

  return <>
    <div className="rebate-trigger-wrap">
      <button
        type="button"
        className="rebate-trigger"
        onClick={() => { setContactPlatform(null); setBenefitsOpen(true) }}
        aria-haspopup="dialog"
        aria-expanded={benefitsOpen}
        aria-label="高返权益"
        title="高返权益"
      >
        <RebateIcon />
        <span>高返权益</span>
      </button>
    </div>
    {benefitsOpen && createPortal(<RebateBenefitsDialog contactOpen={contactPlatform !== null} onClose={() => setBenefitsOpen(false)} onContact={openContact} />, document.body)}
    {contactPlatform && createPortal(<RebateContactDialog platform={contactPlatform} onClose={closeContact} />, document.body)}
  </>
}

function UsageGuideDialog({ onClose }: { onClose: () => void }) {
  useEffect(() => {
    const keyHandler = (event: KeyboardEvent) => {
      if (event.key !== 'Escape') return
      event.preventDefault()
      event.stopPropagation()
      onClose()
    }
    window.addEventListener('keydown', keyHandler, true)
    return () => window.removeEventListener('keydown', keyHandler, true)
  }, [onClose])

  return <div className="usage-guide-backdrop" onMouseDown={onClose}>
    <section
      className="usage-guide-dialog"
      role="dialog"
      aria-modal="true"
      aria-label="使用教程"
      onMouseDown={(event) => event.stopPropagation()}
    >
      <button type="button" className="support-close usage-guide-close" onClick={onClose} aria-label="关闭使用教程">×</button>
      <img className="usage-guide-image" src="/assets/usage-guide.png" alt="浪浪精选复盘使用教程" />
    </section>
  </div>
}

function ChartSyncPopover({
  layoutId,
  settings,
  onToggle,
  onSelectLayout,
  onClose,
  replayMode = false,
}: {
  layoutId: ChartLayoutId
  settings: ChartSyncSettings
  onToggle: (setting: ChartSyncSetting) => void
  onSelectLayout: (layoutId: ChartLayoutId) => void
  onClose: () => void
  replayMode?: boolean
}) {
  const splitScreen = layoutId !== 'single'
  const onToggleSplit = () => onSelectLayout(splitScreen ? 'single' : 'two-horizontal')

  return <>
    <button className="chart-sync-backdrop" type="button" aria-label="关闭分屏布局与同步设置" onClick={onClose} />
    <section className="chart-sync-popover" role="dialog" aria-label="分屏布局与图表同步设置">
      <div className="chart-sync-head">
        <div>
          <strong>分屏布局</strong>
          <span>布局与同步选项</span>
        </div>
        <button type="button" className="chart-sync-close" onClick={onClose} aria-label="关闭分屏布局与同步设置">×</button>
      </div>
      <div className="chart-layout-list">
        <div className="chart-layout-list chart-layout-list-expanded">
          {CHART_LAYOUT_GROUPS.map(({ group, layouts }) => <div className="chart-layout-group" key={`expanded-${group}`}>
            <span className="chart-layout-group-label" aria-hidden="true">{group}</span>
            <div className="chart-layout-group-options">
              {layouts.map((layout) => <button
                type="button"
                className={`chart-layout-option ${layoutId === layout.id ? 'active' : ''}`}
                aria-pressed={layoutId === layout.id}
                aria-label={layout.label}
                title={layout.label}
                onClick={() => onSelectLayout(layout.id)}
                key={layout.id}
              >
                <ChartLayoutPreview layout={layout} />
              </button>)}
            </div>
          </div>)}
        </div>
        <button
          type="button"
          className={`chart-layout-option legacy-chart-layout-option ${splitScreen ? 'active' : ''}`}
          aria-pressed={splitScreen}
          onClick={onToggleSplit}
        >
          <span className="chart-layout-icon" aria-hidden="true"><span /><span /></span>
          <span className="chart-layout-copy"><strong>上下双窗</strong><small>{splitScreen ? '已开启' : '点击开启'}</small></span>
        </button>
      </div>
      <div className="chart-sync-section-title">同步图表</div>
      <div className="chart-sync-list">
        {(Object.keys(CHART_SYNC_SETTING_LABELS) as ChartSyncSetting[]).map((setting) => (
          <div className="chart-sync-row" key={setting}>
            <span>{CHART_SYNC_SETTING_LABELS[setting]}</span>
            <button
              type="button"
              className={`chart-sync-switch ${settings[setting] ? 'active' : ''}`}
              role="switch"
              aria-checked={settings[setting]}
              aria-label={`${CHART_SYNC_SETTING_LABELS[setting]}同步`}
              onClick={() => onToggle(setting)}
            >
              <span aria-hidden="true" />
            </button>
          </div>
        ))}
      </div>
      <p className="chart-sync-note">{replayMode ? '回放进度始终共享。时间同步对齐视图中心；日期范围同步对齐可视区间。十字线仅同步时间，价格独立。' : '十字线只对齐竖向时间；横向价格线保持各图独立。'}</p>
    </section>
  </>
}

function ChartLayoutPreview({ layout }: { layout: ChartLayoutDefinition }) {
  return <span
    className="chart-layout-preview"
    style={{
      gridTemplateColumns: `repeat(${layout.previewColumns}, minmax(0, 1fr))`,
      gridTemplateRows: `repeat(${layout.previewRows}, minmax(0, 1fr))`,
    }}
    aria-hidden="true"
  >
    {layout.iconCells.map((cell, index) => <span key={`${layout.id}-${index}`} style={cell} />)}
  </span>
}

function App() {
  const [workMode, setWorkMode] = useState<'trades' | 'replay'>('trades')
  const isReplay = workMode === 'replay'
  const replay = useBarReplay(isReplay)
  const [markets, setMarkets] = useState<FuturesSymbol[]>([])
  const [catalogError, setCatalogError] = useState<string | null>(null)
  const [catalogRetry, setCatalogRetry] = useState(0)
  const [navigationBusy, setNavigationBusy] = useState(false)
  const [historyStart, setHistoryStart] = useState<{ symbol: string; time: number } | null>(null)
  const navigationEpoch = useRef(0)
  const [searchPanel, setSearchPanel] = useState<ChartPaneId | null>(null)
  const catalogTime = useRef(Date.now())
  const tradePaneSnapshot = useRef<Record<ChartPaneId, PaneState> | null>(null)
  const hasEnteredReplay = useRef(false)
  useEffect(() => {
    if (!isReplay) return
    let cancelled = false
    setCatalogError(null); setNavigationBusy(true)
    void resolveReplayNavigation('latest', chartLayout.paneIds.map(panel => paneStates[panel].symbol)).then(result => {
      if (cancelled) return
      commitReplayNavigation(result); resetReplay(result.at); setNavigationBusy(false)
    }, error => { if (!cancelled) { setCatalogError(error.message); setNavigationBusy(false) } })
    return () => { cancelled = true; navigationEpoch.current++ }
  }, [isReplay, catalogRetry])
  const initialParams = useMemo(() => new URLSearchParams(window.location.search), [])
  const initialDataset = initialParams.has('dataset') || initialParams.has('screen')
    ? datasetFromUrl(initialParams.get('dataset'), initialParams.get('screen'))
    : 'all'
  const requestedUrlTrade = initialParams.get('trade')
  const requestedTradeKey = tradeKeyFromUrl(requestedUrlTrade, curatedTradeData.trades)
    ?? (isTradeKey(requestedUrlTrade) ? requestedUrlTrade : null)
  const defaultTrade = curatedTradeData.trades.find((trade) => trade.baseSymbol === 'BTC' && trade.marketStatus === 'available')
    ?? curatedTradeData.trades.find((trade) => trade.baseSymbol === 'BTC')
    ?? curatedTradeData.trades[0]
  const initialTradeKey = initialDataset === 'all'
    ? requestedTradeKey ?? null
    : requestedTradeKey && curatedTradeData.trades.some((trade) => trade.canonicalKey === requestedTradeKey)
      ? requestedTradeKey
      : defaultTrade.canonicalKey
  const [tradeDataset, setTradeDataset] = useState<TradeDataset>(initialDataset)
  // These states deliberately do not share the primary/focus trade state.
  // `activeTradeKey` drives the chart's symbol and replay context; the
  // detail selection is only the last marker/card item the user clicked.
  const initialTimeframe = timeframes.includes(initialParams.get('tf') as Timeframe) ? initialParams.get('tf') as Timeframe : '1d'
  const initialShowAll = initialParams.get('markers') === 'all' || initialParams.get('neighbors') === 'all'
  const initialFocusAnchor = tradeTimeSeconds(
    curatedTradeData.trades.find((item) => item.canonicalKey === initialTradeKey)?.entryTime
      ?? defaultTrade.entryTime,
  )
  const initialPaneSymbol = curatedTradeData.trades.find((item) => item.canonicalKey === initialTradeKey)?.baseSymbol
    ?? defaultTrade.baseSymbol
    ?? 'BTC'
  const [paneStates, setPaneStates] = useState<Record<ChartPaneId, PaneState>>(() => ({
    primary: { symbol: initialPaneSymbol, tradeKey: initialTradeKey, timeframe: initialTimeframe, showMarkers: initialShowAll, focusAnchor: initialFocusAnchor },
    secondary: { symbol: initialPaneSymbol, tradeKey: null, timeframe: initialTimeframe, showMarkers: true, focusAnchor: initialFocusAnchor },
    tertiary: { symbol: initialPaneSymbol, tradeKey: null, timeframe: initialTimeframe, showMarkers: true, focusAnchor: initialFocusAnchor },
    quaternary: { symbol: initialPaneSymbol, tradeKey: null, timeframe: initialTimeframe, showMarkers: true, focusAnchor: initialFocusAnchor },
  }))
  const [paneVolumeVisible, setPaneVolumeVisible] = useState<Record<ChartPaneId, boolean>>({
    primary: false,
    secondary: false,
    tertiary: false,
    quaternary: false,
  })
  const paneStatesRef = useRef(paneStates)
  paneStatesRef.current = paneStates
  const activeTradeKey = paneStates.primary.tradeKey
  const timeframe = paneStates.primary.timeframe
  const showAllMarkers = paneStates.primary.showMarkers
  const focusAnchor = paneStates.primary.focusAnchor
  const secondarySymbol = paneStates.secondary.symbol
  const secondaryTradeKey = paneStates.secondary.tradeKey
  const secondaryTimeframe = paneStates.secondary.timeframe
  const secondaryShowMarkers = paneStates.secondary.showMarkers
  const secondaryFocusAnchor = paneStates.secondary.focusAnchor
  const [paneSelections, setPaneSelections] = useState<Record<ChartPaneId, PaneSelectionState>>(() => ({
    primary: { selectedTradeKey: null, highlightedTradeKey: null, detailSelection: null },
    secondary: { selectedTradeKey: null, highlightedTradeKey: null, detailSelection: null },
    tertiary: { selectedTradeKey: null, highlightedTradeKey: null, detailSelection: null },
    quaternary: { selectedTradeKey: null, highlightedTradeKey: null, detailSelection: null },
  }))
  const [detailPanel, setDetailPanel] = useState<DateJumpPanel>('primary')
  const { selectedTradeKey, highlightedTradeKey, detailSelection } = paneSelections[detailPanel]
  const [onlyScopes, setOnlyScopes] = useState<Record<ChartPaneId, MarkerScope | null>>({
    primary: null,
    secondary: null,
    tertiary: null,
    quaternary: null,
  })
  const [fullTradeData, setFullTradeData] = useState<FullTradeData | null>(null)
  const [fullTradeDataStatus, setFullTradeDataStatus] = useState<FullTradeDataStatus>('idle')
  const [fullTradeDataError, setFullTradeDataError] = useState<string | null>(null)
  const [fullTradeDataRetry, setFullTradeDataRetry] = useState(0)
  const fullTradeRequestRef = useRef(createLatestTradeDataRequest())
  const [chartLayoutId, setChartLayoutId] = useState<ChartLayoutId>('single')
  const [activePanel, setActivePanel] = useState<DateJumpPanel>('primary')
  const [chartSyncSettings, setChartSyncSettings] = useState<ChartSyncSettings>(DEFAULT_CHART_SYNC_SETTINGS)
  const [syncSettingsOpen, setSyncSettingsOpen] = useState(false)
  const [syncVisibleRange, setSyncVisibleRange] = useState<SyncVisibleRange | null>(null)
  const [syncCrosshairTime, setSyncCrosshairTime] = useState<number | null>(null)
  const [syncCrosshairSource, setSyncCrosshairSource] = useState<DateJumpPanel | null>(null)
  const [syncTimeRequest, setSyncTimeRequest] = useState<SyncTimeRequest | null>(null)
  const [layoutRatios, setLayoutRatios] = useState<Record<ChartLayoutId, { rows: number[]; columns: number[] }>>(() => Object.fromEntries(
    CHART_LAYOUTS.map((layout) => [layout.id, equalLayoutRatios(layout)]),
  ) as Record<ChartLayoutId, { rows: number[]; columns: number[] }>)
  const layoutRatiosRef = useRef(layoutRatios)
  layoutRatiosRef.current = layoutRatios
  const [sharedDrawingTool, setSharedDrawingTool] = useState<DrawingTool | null>(null)
  const [drawingStores, setDrawingStores] = useState<Record<string, DrawingObject[]>>({})
  const [drawingToolbarStatusByPanel, setDrawingToolbarStatusByPanel] = useState<Record<ChartPaneId, DrawingToolbarStatus>>({
    primary: { count: 0, selected: false },
    secondary: { count: 0, selected: false },
    tertiary: { count: 0, selected: false },
    quaternary: { count: 0, selected: false },
  })
  const [drawingDeleteRequests, setDrawingDeleteRequests] = useState<Record<ChartPaneId, number>>({
    primary: 0,
    secondary: 0,
    tertiary: 0,
    quaternary: 0,
  })
  const viewMode: DatasetMode = 'detail'
  const [drawerOpen, setDrawerOpen] = useState(() => initialParams.get('drawer') !== 'closed')
  const [selectedPaperTradeId, setSelectedPaperTradeId] = useState<number | null>(null)
  const [theme, setTheme] = useState<Theme>(() => {
    const urlTheme = initialParams.get('theme')
    if (urlTheme === 'dark' || urlTheme === 'light') return urlTheme
    const stored = localStorage.getItem('langlang-theme')
    return stored === 'dark' || stored === 'light' ? stored : 'dark'
  })
  const [filtersByDataset, setFiltersByDataset] = useState<Record<TradeDataset, TradeFilters>>({
    all: { ...emptyTradeFilters, symbol: initialDataset === 'all' && !requestedTradeKey ? 'BTC' : 'all' },
    'curated-5pct': { ...emptyTradeFilters },
  })
  const [rememberedTradeByDataset, setRememberedTradeByDataset] = useState<Record<TradeDataset, TradeKey | null>>({
    all: initialDataset === 'all' ? initialTradeKey : null,
    'curated-5pct': initialDataset === 'curated-5pct' ? initialTradeKey : null,
  })
  const [historyIndex, setHistoryIndex] = useState<HistoryIndex | null>(() => historyBootstrap as HistoryIndex)
  const historyIndexRequestRef = useRef<Promise<HistoryIndex> | null>(null)
  const ensureFullHistoryIndex = useCallback(() => {
    if (historyIndex?.version !== 'history-v2-bootstrap') return Promise.resolve(historyIndex)
    if (historyIndexRequestRef.current) return historyIndexRequestRef.current
    const request = fetch(versionHistoryUrl('/data/history-v2/index.json'), { cache: 'force-cache', credentials: 'same-origin' })
      .then((response) => {
        if (!response.ok) throw new Error(`history index ${response.status}`)
        return response.json() as Promise<HistoryIndex>
      })
    historyIndexRequestRef.current = request
    void request.then((next) => {
      if (historyIndexRequestRef.current === request) historyIndexRequestRef.current = null
      setHistoryIndex(next)
    }, () => {
      if (historyIndexRequestRef.current === request) historyIndexRequestRef.current = null
    })
    return request
  }, [historyIndex])
  const viewportCenterRef = useRef(focusAnchor)
  const secondaryViewportCenterRef = useRef(focusAnchor)
  const extraViewportCenterRefs = useRef<Record<'tertiary' | 'quaternary', number>>({ tertiary: focusAnchor, quaternary: focusAnchor })
  const paneSelectionOverrideRef = useRef<Record<ChartPaneId, boolean>>({ primary: false, secondary: false, tertiary: false, quaternary: false })
  const keyboardPanelRef = useRef<DateJumpPanel>('primary')
  const [gotoDateOpen, setGotoDateOpen] = useState(false)
  const [usageGuideOpen, setUsageGuideOpen] = useState(false)
  const [gotoDateInitialTime, setGotoDateInitialTime] = useState(focusAnchor)
  const [gotoDateTarget, setGotoDateTarget] = useState<DateJumpPanel>('primary')
  const [gotoDateRequests, setGotoDateRequests] = useState<DateJumpRequests>({ primary: null, secondary: null, tertiary: null, quaternary: null })
  const gotoDateRequestsRef = useRef<DateJumpRequests>({ primary: null, secondary: null, tertiary: null, quaternary: null })
  const [gotoDateErrors, setGotoDateErrors] = useState<DateJumpErrors>({ primary: null, secondary: null, tertiary: null, quaternary: null })
  const gotoDateRequestIdRef = useRef(0)
  const drawerRef = useRef<HTMLElement>(null)
  const splitLayoutRef = useRef<HTMLDivElement>(null)
  const splitDragRef = useRef<{ pointerId: number; layoutId: ChartLayoutId; splitterId: string } | null>(null)
  const lastVisibleRangeByPanelRef = useRef<Record<DateJumpPanel, SyncVisibleRange | null>>({ primary: null, secondary: null, tertiary: null, quaternary: null })
  const lastCrosshairByPanelRef = useRef<Record<DateJumpPanel, number | null>>({ primary: null, secondary: null, tertiary: null, quaternary: null })
  const authoritativeCrosshairTimeRef = useRef<number | null>(null)
  const syncTimeRequestIdRef = useRef(0)
  const drawerToggleRef = useRef<HTMLButtonElement>(null)
  const previousDrawerOpenRef = useRef(drawerOpen)
  const filters = filtersByDataset[tradeDataset]
  const chartLayout = getChartLayout(chartLayoutId)
  const splitScreen = chartLayoutId !== 'single'
  const chartSyncActionsRef = useRef<Record<ChartPaneId, ChartSyncActions | null>>({ primary: null, secondary: null, tertiary: null, quaternary: null })
  const visibleChartPanesRef = useRef<ChartPaneId[]>(chartLayout.paneIds)
  const pendingCrosshairBroadcastRef = useRef<{ source: DateJumpPanel; time: number | null } | null>(null)
  const pendingVisibleRangeBroadcastRef = useRef<SyncVisibleRange | null>(null)
  const crosshairBroadcastFrameRef = useRef<number | null>(null)
  const visibleRangeBroadcastFrameRef = useRef<number | null>(null)
  const chartSyncSettingsRef = useRef(chartSyncSettings)
  const splitScreenRef = useRef(splitScreen)
  visibleChartPanesRef.current = chartLayout.paneIds
  chartSyncSettingsRef.current = chartSyncSettings
  splitScreenRef.current = splitScreen

  const registerChartSyncActions = useCallback((panel: DateJumpPanel, actions: ChartSyncActions) => {
    chartSyncActionsRef.current[panel] = actions
    return () => {
      if (chartSyncActionsRef.current[panel] === actions) chartSyncActionsRef.current[panel] = null
    }
  }, [])

  useEffect(() => () => {
    if (crosshairBroadcastFrameRef.current !== null) window.cancelAnimationFrame(crosshairBroadcastFrameRef.current)
    if (visibleRangeBroadcastFrameRef.current !== null) window.cancelAnimationFrame(visibleRangeBroadcastFrameRef.current)
  }, [])

  const updatePaneState = useCallback((panel: ChartPaneId, patch: Partial<PaneState>) => {
    setPaneStates((current) => ({ ...current, [panel]: { ...current[panel], ...patch } }))
  }, [])
  const updatePaneVolumeVisible = useCallback((panel: ChartPaneId, visible: boolean) => {
    setPaneVolumeVisible((current) => withPaneVolumeVisibility(current, panel, visible))
  }, [])
  const updatePaneBoolean = useCallback((panel: ChartPaneId, field: 'showMarkers', next: PaneBooleanUpdate) => {
    setPaneStates((current) => {
      const value = typeof next === 'function' ? next(current[panel][field]) : next
      return { ...current, [panel]: { ...current[panel], [field]: value } }
    })
  }, [])
  const updatePaneSelection = useCallback((panel: ChartPaneId, patch: Partial<PaneSelectionState>) => {
    setPaneSelections((current) => ({ ...current, [panel]: { ...current[panel], ...patch } }))
  }, [])
  const clearPaneSelection = useCallback((panel: ChartPaneId) => {
    setPaneSelections((current) => ({
      ...current,
      [panel]: { selectedTradeKey: null, highlightedTradeKey: null, detailSelection: null },
    }))
  }, [])
  const clearAllPaneSelections = useCallback(() => {
    setPaneSelections({
      primary: { selectedTradeKey: null, highlightedTradeKey: null, detailSelection: null },
      secondary: { selectedTradeKey: null, highlightedTradeKey: null, detailSelection: null },
      tertiary: { selectedTradeKey: null, highlightedTradeKey: null, detailSelection: null },
      quaternary: { selectedTradeKey: null, highlightedTradeKey: null, detailSelection: null },
    })
  }, [])
  const updatePaneOnlyScope = useCallback((panel: ChartPaneId, scope: MarkerScope | null) => {
    setOnlyScopes((current) => ({ ...current, [panel]: scope }))
  }, [])
  const followOnlyScopeToTrade = useCallback((panel: ChartPaneId, key: TradeKey) => {
    setOnlyScopes((current) => ({
      ...current,
      [panel]: scopeAfterOrderSelection(current[panel], key),
    }))
  }, [])
  const clearAllOnlyScopes = useCallback(() => {
    setOnlyScopes({ primary: null, secondary: null, tertiary: null, quaternary: null })
  }, [])
  const setActiveTradeKey = useCallback((next: TradeKey | null) => updatePaneState('primary', { tradeKey: next }), [updatePaneState])
  const setTimeframe = useCallback((next: Timeframe) => updatePaneState('primary', { timeframe: next }), [updatePaneState])
  const setFocusAnchor = useCallback((next: number) => updatePaneState('primary', { focusAnchor: next }), [updatePaneState])
  const setSecondarySymbol = useCallback((next: string) => updatePaneState('secondary', { symbol: next }), [updatePaneState])
  const setSecondaryTradeKey = useCallback((next: TradeKey | null) => updatePaneState('secondary', { tradeKey: next }), [updatePaneState])
  const setSecondaryTimeframe = useCallback((next: Timeframe) => updatePaneState('secondary', { timeframe: next }), [updatePaneState])
  const setSecondaryShowMarkers = useCallback((next: PaneBooleanUpdate) => updatePaneBoolean('secondary', 'showMarkers', next), [updatePaneBoolean])
  const setSecondaryFocusAnchor = useCallback((next: number) => updatePaneState('secondary', { focusAnchor: next }), [updatePaneState])

  function paneViewportCenter(panel: DateJumpPanel) {
    if (panel === 'primary') return viewportCenterRef.current
    if (panel === 'secondary') return secondaryViewportCenterRef.current
    return extraViewportCenterRefs.current[panel]
  }

  function setPaneViewportCenter(panel: DateJumpPanel, time: number) {
    if (panel === 'primary') viewportCenterRef.current = time
    else if (panel === 'secondary') secondaryViewportCenterRef.current = time
    else extraViewportCenterRefs.current[panel] = time
  }

  function setPaneFocusAnchor(panel: DateJumpPanel, time: number) {
    if (panel === 'primary') setFocusAnchor(time)
    else if (panel === 'secondary') setSecondaryFocusAnchor(time)
    else updatePaneState(panel, { focusAnchor: time })
    setPaneViewportCenter(panel, time)
  }

  function paneState(panel: DateJumpPanel) {
    return paneStates[panel]
  }

  function setPaneSelectionOverride(panel: DateJumpPanel, value: boolean) {
    paneSelectionOverrideRef.current[panel] = value
  }

  const updateDrawingStore = useCallback((key: string, nextDrawings: DrawingObject[]) => {
    setDrawingStores((current) => current[key] === nextDrawings
      ? current
      : { ...current, [key]: nextDrawings })
  }, [])

  const updateDrawingToolbarStatus = useCallback((panel: DateJumpPanel, status: DrawingToolbarStatus) => {
    setDrawingToolbarStatusByPanel((current) => {
      const previous = current[panel]
      return previous.count === status.count && previous.selected === status.selected
        ? current
        : { ...current, [panel]: status }
    })
  }, [])

  function requestActivePaneDrawingDelete() {
    setDrawingDeleteRequests((current) => ({ ...current, [activePanel]: current[activePanel] + 1 }))
  }

  const handlePanelActivate = useCallback((panel: DateJumpPanel) => {
    if (!chartLayout.paneIds.includes(panel)) return
    keyboardPanelRef.current = panel
    setActivePanel(panel)
  }, [chartLayout.paneIds])

  const handleChartVisibleRangeChange = useCallback((panel: DateJumpPanel, range: SyncVisibleRange) => {
    lastVisibleRangeByPanelRef.current[panel] = range
    if (!splitScreen || !chartSyncSettings.dateRange) return
    pendingVisibleRangeBroadcastRef.current = range
    if (visibleRangeBroadcastFrameRef.current !== null) return
    visibleRangeBroadcastFrameRef.current = window.requestAnimationFrame(() => {
      visibleRangeBroadcastFrameRef.current = null
      const nextRange = pendingVisibleRangeBroadcastRef.current
      pendingVisibleRangeBroadcastRef.current = null
      if (!nextRange || !splitScreenRef.current || !chartSyncSettingsRef.current.dateRange) return
      if (isReplay) setSyncVisibleRange(nextRange)
      for (const targetPanel of visibleChartPanesRef.current) {
        chartSyncActionsRef.current[targetPanel]?.applyVisibleRange(nextRange)
      }
    })
  }, [chartSyncSettings.dateRange, splitScreen, isReplay])

  const handleChartCrosshairMove = useCallback((panel: DateJumpPanel, time: number | null) => {
    lastCrosshairByPanelRef.current[panel] = time
    if (!splitScreen || !chartSyncSettings.crosshair) return
    pendingCrosshairBroadcastRef.current = { source: panel, time }
    if (crosshairBroadcastFrameRef.current !== null) return
    crosshairBroadcastFrameRef.current = window.requestAnimationFrame(() => {
      crosshairBroadcastFrameRef.current = null
      const pending = pendingCrosshairBroadcastRef.current
      pendingCrosshairBroadcastRef.current = null
      if (!pending || !splitScreenRef.current || !chartSyncSettingsRef.current.crosshair) return
      authoritativeCrosshairTimeRef.current = pending.time
      setSyncCrosshairSource(pending.source)
      setSyncCrosshairTime(pending.time)
      for (const targetPanel of visibleChartPanesRef.current) {
        if (targetPanel === pending.source) continue
        chartSyncActionsRef.current[targetPanel]?.applyCrosshairTime(pending.time)
      }
    })
  }, [chartSyncSettings.crosshair, splitScreen])

  const handleChartTimeSelect = useCallback((panel: DateJumpPanel, time: number) => {
    if (!splitScreen || !chartSyncSettings.time || chartSyncSettings.dateRange) return
    syncTimeRequestIdRef.current += 1
    setSyncTimeRequest({ id: syncTimeRequestIdRef.current, source: panel, time })
  }, [chartSyncSettings.time, chartSyncSettings.dateRange, splitScreen])

  function updateLayoutRatiosAtPointer(layoutId: ChartLayoutId, splitterId: string, pointer: number) {
    const layoutElement = splitLayoutRef.current
    const layoutDefinition = getChartLayout(layoutId)
    const splitter = layoutDefinition.splitters.find((item) => item.id === splitterId)
    if (!layoutElement || !splitter) return
    const bounds = layoutElement.getBoundingClientRect()
    const axisSize = splitter.axis === 'rows' ? bounds.height : bounds.width
    const axisStart = splitter.axis === 'rows' ? bounds.top : bounds.left
    const tracks = splitter.axis === 'rows' ? layoutDefinition.rowTracks : layoutDefinition.columnTracks
    const currentRatios = layoutRatiosRef.current[layoutId][splitter.axis]
    const splitterCount = tracks.filter((track) => track === 'splitter').length
    const available = axisSize - splitterCount * 7
    const ratioTotal = currentRatios.reduce((total, ratio) => total + ratio, 0)
    if (available <= 0 || ratioTotal <= 0 || splitter.boundary >= currentRatios.length - 1) return
    const before = currentRatios.slice(0, splitter.boundary + 1).reduce((total, ratio) => total + ratio, 0)
    const currentFirst = currentRatios[splitter.boundary] / ratioTotal * available
    const currentSecond = currentRatios[splitter.boundary + 1] / ratioTotal * available
    const targetWithoutSplitters = pointer - axisStart - splitter.boundary * 7
    const currentBoundary = before / ratioTotal * available
    const delta = targetWithoutSplitters - currentBoundary
    const minTrack = Math.min(120, available / Math.max(2, currentRatios.length * 2))
    const nextFirst = Math.max(minTrack, Math.min(available - minTrack, currentFirst + delta))
    const nextSecond = Math.max(minTrack, Math.min(available - minTrack, currentSecond - delta))
    const nextRatios = [...currentRatios]
    nextRatios[splitter.boundary] = nextFirst / available * ratioTotal
    nextRatios[splitter.boundary + 1] = nextSecond / available * ratioTotal
    setLayoutRatios((current) => ({ ...current, [layoutId]: { ...current[layoutId], [splitter.axis]: nextRatios } }))
  }

  function nudgeLayoutSplitter(layoutId: ChartLayoutId, splitterId: string, delta: number) {
    const layoutDefinition = getChartLayout(layoutId)
    const splitter = layoutDefinition.splitters.find((item) => item.id === splitterId)
    const layoutElement = splitLayoutRef.current
    if (!splitter || !layoutElement) return
    const bounds = layoutElement.getBoundingClientRect()
    const axisSize = splitter.axis === 'rows' ? bounds.height : bounds.width
    const axisStart = splitter.axis === 'rows' ? bounds.top : bounds.left
    const tracks = splitter.axis === 'rows' ? layoutDefinition.rowTracks : layoutDefinition.columnTracks
    const ratios = layoutRatiosRef.current[layoutId][splitter.axis]
    const available = axisSize - tracks.filter((track) => track === 'splitter').length * 7
    const total = ratios.reduce((sum, ratio) => sum + ratio, 0)
    const boundary = ratios.slice(0, splitter.boundary + 1).reduce((sum, ratio) => sum + ratio, 0) / total * available
    updateLayoutRatiosAtPointer(layoutId, splitterId, axisStart + splitter.boundary * 7 + boundary + delta)
  }

  function handleSplitDividerPointerDown(event: ReactPointerEvent<HTMLDivElement | HTMLButtonElement>, layoutId: ChartLayoutId = 'two-horizontal', splitterId = 'rows-1') {
    if (event.button !== 0) return
    event.preventDefault()
    splitDragRef.current = { pointerId: event.pointerId, layoutId, splitterId }
    try { event.currentTarget.setPointerCapture(event.pointerId) } catch { /* browser may not support capture */ }
    const splitter = getChartLayout(layoutId).splitters.find((item) => item.id === splitterId)
    if (splitter) updateLayoutRatiosAtPointer(layoutId, splitterId, splitter.axis === 'rows' ? event.clientY : event.clientX)
  }

  function handleSplitDividerPointerMove(event: ReactPointerEvent<HTMLDivElement | HTMLButtonElement>) {
    const drag = splitDragRef.current
    if (!drag || drag.pointerId !== event.pointerId) return
    event.preventDefault()
    const splitter = getChartLayout(drag.layoutId).splitters.find((item) => item.id === drag.splitterId)
    if (splitter) updateLayoutRatiosAtPointer(drag.layoutId, drag.splitterId, splitter.axis === 'rows' ? event.clientY : event.clientX)
  }

  function handleSplitDividerPointerEnd(event: ReactPointerEvent<HTMLDivElement | HTMLButtonElement>) {
    if (splitDragRef.current?.pointerId !== event.pointerId) return
    splitDragRef.current = null
    try { event.currentTarget.releasePointerCapture(event.pointerId) } catch { /* browser may not support capture */ }
  }

  useEffect(() => {
    const pointerMoveHandler = (event: PointerEvent) => {
      const drag = splitDragRef.current
      if (!drag || drag.pointerId !== event.pointerId) return
      event.preventDefault()
      const splitter = getChartLayout(drag.layoutId).splitters.find((item) => item.id === drag.splitterId)
      if (splitter) updateLayoutRatiosAtPointer(drag.layoutId, drag.splitterId, splitter.axis === 'rows' ? event.clientY : event.clientX)
    }
    const pointerEndHandler = (event: PointerEvent) => {
      if (splitDragRef.current?.pointerId !== event.pointerId) return
      splitDragRef.current = null
    }
    window.addEventListener('pointermove', pointerMoveHandler, true)
    window.addEventListener('pointerup', pointerEndHandler, true)
    window.addEventListener('pointercancel', pointerEndHandler, true)
    return () => {
      window.removeEventListener('pointermove', pointerMoveHandler, true)
      window.removeEventListener('pointerup', pointerEndHandler, true)
      window.removeEventListener('pointercancel', pointerEndHandler, true)
    }
  }, [])

  useEffect(() => {
    if (tradeDataset !== 'all' || fullTradeData) {
      if (tradeDataset !== 'all') fullTradeRequestRef.current.cancel()
      return
    }
    let currentEffect = true
    // StrictMode tears down its first probe effect synchronously. Deferring the
    // start prevents that probe from issuing a duplicate 8 MB request.
    queueMicrotask(() => {
      if (!currentEffect) return
      const ticket = fullTradeRequestRef.current.start()
      setFullTradeDataStatus('loading')
      setFullTradeDataError(null)
      loadFullTradeData({ signal: ticket.signal })
        .then((loaded) => {
          if (!currentEffect || !ticket.isCurrent()) return
          setFullTradeData(loaded)
          setFullTradeDataStatus('ready')
        })
        .catch((error: unknown) => {
          if (!currentEffect || !ticket.isCurrent() || isAbortError(error)) return
          setFullTradeDataStatus('error')
          setFullTradeDataError(error instanceof Error ? error.message : '完整交割单载入失败')
        })
    })
    return () => {
      currentEffect = false
      fullTradeRequestRef.current.cancel()
    }
  }, [fullTradeData, fullTradeDataRetry, tradeDataset])

  const datasetTrades = useMemo(
    () => tradeDataset === 'all'
      ? fullTradeData?.trades ?? []
      : tradesForDataset(curatedTradeData.trades, 'curated-5pct'),
    [fullTradeData, tradeDataset],
  )
  const globalSymbolHeat = useMemo(
    () => fullTradeData
      ? countTradeSymbols(fullTradeData.trades)
      : new Map(heatManifest.symbols.map(({ symbol, tradeCount }) => [symbol, tradeCount])),
    [fullTradeData],
  )
  const symbols = useMemo(
    () => sortSymbolsByTradeHeat(
      [...new Set(datasetTrades.map((trade) => trade.baseSymbol))],
      globalSymbolHeat,
    ),
    [datasetTrades, globalSymbolHeat],
  )
  const years = useMemo(() => [...new Set(datasetTrades.map((trade) => trade.entryTime.slice(0, 4)))].sort(), [datasetTrades])
  const filteredTrades = useMemo(() => filterDatasetTrades(datasetTrades, filters), [datasetTrades, filters])
  const activeTrade = activeTradeKey ? filteredTrades.find((trade) => trade.canonicalKey === activeTradeKey) ?? null : null
  const sidebarActiveKey = paneSelections[activePanel].selectedTradeKey
    ?? (splitScreen && activePanel !== 'primary' && paneStates[activePanel].tradeKey
      ? paneStates[activePanel].tradeKey
      : activeTradeKey)
  const activeIndex = filteredTrades.findIndex((trade) => trade.canonicalKey === sidebarActiveKey)
  const replaySymbols = Object.values(paneStates).map(p => p.symbol).join('|')
  const replayHistoryIndex = useMemo(() => createBinanceHistoryIndex(markets, replaySymbols.split('|'), catalogTime.current), [markets, replaySymbols])
  const sharedHistoryIndex = isReplay ? (markets.length && !navigationBusy ? replayHistoryIndex : null) : historyIndex
  const replayOptions = isReplay ? { cutoff: replay.cutoff, session: replay.session } : undefined
  const replayContext = (panel: ChartPaneId) => ({ baseSymbol: paneStates[panel].symbol, marketStatus: 'available' as const, entryTime: new Date(paneStates[panel].focusAnchor * 1000).toISOString(), exitTime: null })
  const primaryChartTrade = isReplay ? replayContext('primary') : activeTrade
  const { dataset, requestAdjacent, retryFailed, prepareThrough: preparePrimary } = useProgressiveHistory(primaryChartTrade, timeframe, sharedHistoryIndex, viewMode, focusAnchor, replayOptions)
  const resolveAuxTrade = useCallback((panel: ChartPaneId) => {
    const state = paneStates[panel]
    const candidates = datasetTrades.filter((trade) => trade.baseSymbol === state.symbol)
    return candidates.find((trade) => trade.canonicalKey === state.tradeKey)
      ?? candidates.find((trade) => trade.marketStatus === 'available')
      ?? candidates[0]
      ?? null
  }, [datasetTrades, paneStates])
  const secondaryTrade = useMemo(() => resolveAuxTrade('secondary'), [resolveAuxTrade])
  const tertiaryTrade = useMemo(() => resolveAuxTrade('tertiary'), [resolveAuxTrade])
  const quaternaryTrade = useMemo(() => resolveAuxTrade('quaternary'), [resolveAuxTrade])
  const {
    dataset: secondaryDataset,
    requestAdjacent: requestSecondaryAdjacent,
    retryFailed: retrySecondaryFailed,
    prepareThrough: prepareSecondary,
  } = useProgressiveHistory(
    splitScreen ? (isReplay ? replayContext('secondary') : secondaryTrade) : null,
    secondaryTimeframe,
    sharedHistoryIndex,
    viewMode,
    secondaryFocusAnchor,
    replayOptions,
  )
  const {
    dataset: tertiaryDataset,
    requestAdjacent: requestTertiaryAdjacent,
    retryFailed: retryTertiaryFailed,
    prepareThrough: prepareTertiary,
  } = useProgressiveHistory(
    splitScreen && chartLayout.paneIds.includes('tertiary') ? (isReplay ? replayContext('tertiary') : tertiaryTrade) : null,
    paneStates.tertiary.timeframe,
    sharedHistoryIndex,
    viewMode,
    paneStates.tertiary.focusAnchor,
    replayOptions,
  )
  const {
    dataset: quaternaryDataset,
    requestAdjacent: requestQuaternaryAdjacent,
    retryFailed: retryQuaternaryFailed,
    prepareThrough: prepareQuaternary,
  } = useProgressiveHistory(
    splitScreen && chartLayout.paneIds.includes('quaternary') ? (isReplay ? replayContext('quaternary') : quaternaryTrade) : null,
    paneStates.quaternary.timeframe,
    sharedHistoryIndex,
    viewMode,
    paneStates.quaternary.focusAnchor,
    replayOptions,
  )
  const paneTradeById = useMemo<Record<ChartPaneId, MvpTrade | null>>(() => ({
    primary: activeTrade,
    secondary: secondaryTrade,
    tertiary: tertiaryTrade,
    quaternary: quaternaryTrade,
  }), [activeTrade, quaternaryTrade, secondaryTrade, tertiaryTrade])
  const paneDatasetById = useMemo<Record<ChartPaneId, HistoryDataset>>(() => ({
    primary: dataset,
    secondary: secondaryDataset,
    tertiary: tertiaryDataset,
    quaternary: quaternaryDataset,
  }), [dataset, quaternaryDataset, secondaryDataset, tertiaryDataset])
  const paneTimeframeById = useMemo<Record<ChartPaneId, Timeframe>>(() => ({
    primary: timeframe,
    secondary: secondaryTimeframe,
    tertiary: paneStates.tertiary.timeframe,
    quaternary: paneStates.quaternary.timeframe,
  }), [paneStates.quaternary.timeframe, paneStates.tertiary.timeframe, secondaryTimeframe, timeframe])
  const paneFocusAnchorById = useMemo<Record<ChartPaneId, number>>(() => ({
    primary: focusAnchor,
    secondary: secondaryFocusAnchor,
    tertiary: paneStates.tertiary.focusAnchor,
    quaternary: paneStates.quaternary.focusAnchor,
  }), [focusAnchor, paneStates.quaternary.focusAnchor, paneStates.tertiary.focusAnchor, secondaryFocusAnchor])
  const paneShowMarkersById = useMemo<Record<ChartPaneId, boolean>>(() => ({
    primary: showAllMarkers,
    secondary: secondaryShowMarkers,
    tertiary: paneStates.tertiary.showMarkers,
    quaternary: paneStates.quaternary.showMarkers,
  }), [paneStates.quaternary.showMarkers, paneStates.tertiary.showMarkers, secondaryShowMarkers, showAllMarkers])
  const paneSymbolById = useMemo<Record<ChartPaneId, string>>(() => ({
    primary: paneStates.primary.symbol,
    secondary: paneStates.secondary.symbol,
    tertiary: paneStates.tertiary.symbol,
    quaternary: paneStates.quaternary.symbol,
  }), [paneStates.primary.symbol, paneStates.quaternary.symbol, paneStates.secondary.symbol, paneStates.tertiary.symbol])
  useEffect(() => {
    if (historyIndex?.version !== 'history-v2-bootstrap') return
    let cancelled = false
    let retryTimer: number | null = null
    let attempt = 0
    const loadCurrentIndex = () => {
      attempt += 1
      void ensureFullHistoryIndex().catch(() => {
        if (!cancelled && attempt < 3) {
          retryTimer = window.setTimeout(loadCurrentIndex, 1_200 * attempt)
        }
      })
    }
    // The embedded bootstrap is only a startup shell. Always replace it with
    // the current immutable publication index, including when its one symbol
    // happens to match the active pane, and retry transient index failures.
    loadCurrentIndex()
    return () => {
      cancelled = true
      if (retryTimer !== null) window.clearTimeout(retryTimer)
    }
  }, [ensureFullHistoryIndex, historyIndex, paneSymbolById, paneTimeframeById, paneTradeById])
  const chartFilteredTrades = useMemo(
    () => activeTrade ? chartTradesForSymbol(filteredTrades, activeTrade.baseSymbol) : [],
    [activeTrade, filteredTrades],
  )
  const primaryOnlyScope = onlyScopes.primary
  const primaryScopedTradeKeys = useMemo(() => new Set(
    primaryOnlyScope ? primaryOnlyScope.kind === 'trade' ? [primaryOnlyScope.tradeKey] : primaryOnlyScope.tradeKeys : [],
  ), [primaryOnlyScope])
  const scopedChartTrades = useMemo(
    () => primaryOnlyScope
      ? chartFilteredTrades.filter((candidate) => primaryScopedTradeKeys.has(candidate.canonicalKey))
      : chartFilteredTrades,
    [chartFilteredTrades, primaryOnlyScope, primaryScopedTradeKeys],
  )
  const selectedPrimaryChartTrade = useMemo(
    () => paneSelections.primary.selectedTradeKey
      ? chartFilteredTrades.find((candidate) => candidate.canonicalKey === paneSelections.primary.selectedTradeKey) ?? null
      : null,
    [chartFilteredTrades, paneSelections.primary.selectedTradeKey],
  )
  const markerTrades = useMemo(
    () => primaryOnlyScope
      ? scopedChartTrades
      : showAllMarkers
        ? chartFilteredTrades
        : selectedPrimaryChartTrade
          ? [selectedPrimaryChartTrade]
          : activeTrade
            ? [activeTrade]
            : [],
    [activeTrade, chartFilteredTrades, primaryOnlyScope, scopedChartTrades, selectedPrimaryChartTrade, showAllMarkers],
  )
  const markerTargets = useMemo(() => buildMarkerTargets(
    markerTrades,
    dataset.candles,
    dataset.frame?.intervalSeconds ?? timeframeSeconds[timeframe],
    dataset.mode === 'overview' || dataset.approximate === true,
    tradeDataset,
  ), [dataset.approximate, dataset.candles, dataset.frame?.intervalSeconds, dataset.mode, markerTrades, timeframe, tradeDataset])
  const auxMarkerTargetsById = useMemo(() => {
    const result: Record<'secondary' | 'tertiary' | 'quaternary', MarkerTarget[]> = { secondary: [], tertiary: [], quaternary: [] }
    for (const panel of ['secondary', 'tertiary', 'quaternary'] as const) {
      const trade = paneTradeById[panel]
      const panelDataset = paneDatasetById[panel]
      const panelOnlyScope = onlyScopes[panel]
      if (!splitScreen || !chartLayout.paneIds.includes(panel) || !trade) continue
      const candidates = filterDatasetTrades(datasetTrades, { ...filters, symbol: paneSymbolById[panel] })
      const panelScopedTradeKeys = new Set(panelOnlyScope
        ? panelOnlyScope.kind === 'trade' ? [panelOnlyScope.tradeKey] : panelOnlyScope.tradeKeys
        : [])
      const scoped = panelOnlyScope
        ? candidates.filter((candidate) => panelScopedTradeKeys.has(candidate.canonicalKey))
        : paneShowMarkersById[panel]
          ? candidates
          : candidates.filter((candidate) => candidate.canonicalKey === (
            paneSelections[panel].selectedTradeKey
              ? paneSelections[panel].selectedTradeKey
              : trade.canonicalKey
          ))
      result[panel] = buildMarkerTargets(
        scoped,
        panelDataset.candles,
        panelDataset.frame?.intervalSeconds ?? timeframeSeconds[paneTimeframeById[panel]],
        panelDataset.mode === 'overview' || panelDataset.approximate === true,
        tradeDataset,
      )
    }
    return result
  }, [chartLayout.paneIds, datasetTrades, filters, onlyScopes, paneDatasetById, paneSelections, paneShowMarkersById, paneSymbolById, paneTimeframeById, paneTradeById, splitScreen, tradeDataset])
  const secondaryMarkerTargets = auxMarkerTargetsById.secondary
  const tertiaryMarkerTargets = auxMarkerTargetsById.tertiary
  const quaternaryMarkerTargets = auxMarkerTargetsById.quaternary
  const chartLandedTradeCount = landedMarkerTradeCount(markerTargets)
  const detailTrades = useMemo(() => {
    if (!detailSelection) return []
    const keys = detailSelection.kind === 'trade' ? [detailSelection.tradeKey] : detailSelection.tradeKeys
    const byKey = new Map(datasetTrades.map((candidate) => [candidate.canonicalKey, candidate]))
    return keys.flatMap((key) => {
      const candidate = byKey.get(key)
      return candidate ? [candidate] : []
    })
  }, [datasetTrades, detailSelection])
  useEffect(() => {
    document.documentElement.dataset.theme = theme
    localStorage.setItem('langlang-theme', theme)
  }, [theme])

  useEffect(() => {
    if (isReplay || !splitScreen || !symbols.length) return
    for (const panel of chartLayout.paneIds.filter((item) => item !== 'primary')) {
      const state = paneStates[panel]
      if (symbols.includes(state.symbol)) continue
      const fallback = datasetTrades
        .filter((trade) => trade.baseSymbol === symbols[0])
        .find((trade) => trade.marketStatus === 'available')
        ?? datasetTrades.find((trade) => trade.baseSymbol === symbols[0])
      const anchor = paneViewportCenter('primary') || focusAnchor
      updatePaneState(panel, { symbol: symbols[0], tradeKey: fallback?.canonicalKey ?? null, focusAnchor: anchor })
      setPaneViewportCenter(panel, anchor)
    }
  }, [chartLayout.paneIds, datasetTrades, focusAnchor, paneStates, splitScreen, symbols, updatePaneState])

  useEffect(() => {
    if (isReplay || !splitScreen || !chartSyncSettings.symbol || !activeTrade) return
    const anchor = paneViewportCenter('primary') || focusAnchor
    const syncedTrade = datasetTrades
      .filter((trade) => trade.baseSymbol === activeTrade.baseSymbol)
      .find((trade) => trade.marketStatus === 'available')
      ?? datasetTrades.find((trade) => trade.baseSymbol === activeTrade.baseSymbol)
    let nextJumpRequests = gotoDateRequestsRef.current
    for (const panel of chartLayout.paneIds.filter((item) => item !== 'primary')) {
      if (paneSelectionOverrideRef.current[panel]) continue
      const state = paneStatesRef.current[panel]
      if (state.symbol === activeTrade.baseSymbol) continue
      clearPaneSelection(panel)
      updatePaneOnlyScope(panel, null)
      if (nextJumpRequests[panel]) nextJumpRequests = { ...nextJumpRequests, [panel]: null }
      updatePaneState(panel, { symbol: activeTrade.baseSymbol, tradeKey: syncedTrade?.canonicalKey ?? null, focusAnchor: anchor })
      setPaneViewportCenter(panel, anchor)
    }
    if (nextJumpRequests !== gotoDateRequestsRef.current) {
      gotoDateRequestsRef.current = nextJumpRequests
      setGotoDateRequests(nextJumpRequests)
    }
  }, [activeTrade?.baseSymbol, chartLayout.paneIds, chartSyncSettings.symbol, clearPaneSelection, datasetTrades, focusAnchor, splitScreen, updatePaneOnlyScope, updatePaneState])

  useEffect(() => {
    const next = canonicalReplaySearchParams(window.location.search)
    if (activeTradeKey) next.set('trade', activeTradeKey)
    else next.delete('trade')
    next.set('dataset', tradeDataset)
    next.set('tf', timeframe)
    next.set('markers', showAllMarkers && !onlyScopes.primary ? 'all' : 'focused')
    next.set('view', 'focus')
    next.set('theme', theme)
    next.set('drawer', drawerOpen ? 'open' : 'closed')
    window.history.replaceState({}, '', `${window.location.pathname}?${next}`)
  }, [activeTradeKey, drawerOpen, onlyScopes.primary, showAllMarkers, theme, timeframe, tradeDataset, viewMode])

  useEffect(() => {
    if (!drawerOpen) return
    if (activeTradeKey) window.requestAnimationFrame(() => document.querySelector(`[data-trade-key="${activeTradeKey}"]`)?.scrollIntoView({ block: 'nearest' }))
  }, [activeTradeKey, drawerOpen])

  useEffect(() => {
    if (drawerRef.current) drawerRef.current.inert = !drawerOpen
    if (drawerOpen) {
      window.requestAnimationFrame(() => drawerRef.current?.querySelector<HTMLElement>('select, button')?.focus())
    } else if (previousDrawerOpenRef.current) {
      drawerToggleRef.current?.focus()
    }
    previousDrawerOpenRef.current = drawerOpen
  }, [drawerOpen])

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') {
        setDrawerOpen(false)
        return
      }
      if (event.key !== 'Tab' || !drawerOpen || !window.matchMedia('(max-width: 680px)').matches) return
      const focusable = [...(drawerRef.current?.querySelectorAll<HTMLElement>('button:not([disabled]), select:not([disabled]), [tabindex]:not([tabindex="-1"])') ?? [])]
        .filter((element) => !element.inert && element.getClientRects().length > 0)
      if (!focusable.length) return
      const first = focusable[0]
      const last = focusable[focusable.length - 1]
      if (event.shiftKey && document.activeElement === first) {
        event.preventDefault()
        last.focus()
      } else if (!event.shiftKey && document.activeElement === last) {
        event.preventDefault()
        first.focus()
      }
    }
    window.addEventListener('keydown', onKeyDown)
    return () => window.removeEventListener('keydown', onKeyDown)
  }, [drawerOpen])

  function requestSidebarTradeJump(panel: DateJumpPanel, selected: Pick<MvpTrade, 'marketStatus' | 'entryTime' | 'baseSymbol'>) {
    if (selected.marketStatus !== 'available') return
    const time = tradeTimeSeconds(selected.entryTime)
    if (!Number.isFinite(time) || time <= 0) return
    clearGotoDateError(panel)
    setPaneFocusAnchor(panel, time)
    gotoDateRequestIdRef.current += 1
    publishGotoDateRequests({
      ...gotoDateRequestsRef.current,
      [panel]: {
        id: gotoDateRequestIdRef.current,
        time,
        resolvedTime: null,
        symbol: selected.baseSymbol,
        timeframe: paneTimeframeById[panel],
        target: panel,
        source: 'sidebar',
      },
    })
  }

  const selectPrimaryTrade = useCallback((key: TradeKey) => {
    const selected = datasetTrades.find((trade) => trade.canonicalKey === key)
    if (!selected) return
    for (const panel of ['secondary', 'tertiary', 'quaternary'] as const) setPaneSelectionOverride(panel, false)
    setRememberedTradeByDataset((current) => ({ ...current, [tradeDataset]: key }))
    const anchor = tradeTimeSeconds(selected.entryTime)
    updatePaneState('primary', { tradeKey: key, symbol: selected.baseSymbol, focusAnchor: anchor })
    if (viewMode === 'detail') viewportCenterRef.current = anchor
  }, [datasetTrades, tradeDataset, updatePaneState, viewMode])

  const selectTrade = useCallback((key: TradeKey) => {
    const selected = datasetTrades.find((trade) => trade.canonicalKey === key)
    if (!selected) return
    if (splitScreen && activePanel !== 'primary') {
      const anchor = tradeTimeSeconds(selected.entryTime)
      setPaneSelectionOverride(activePanel, true)
      updatePaneState(activePanel, { tradeKey: key, symbol: selected.baseSymbol, focusAnchor: anchor })
      setPaneViewportCenter(activePanel, anchor)
      setDetailPanel(activePanel)
      updatePaneSelection(activePanel, {
        selectedTradeKey: key,
        highlightedTradeKey: key,
        detailSelection: { kind: 'trade', tradeKey: key },
      })
      followOnlyScopeToTrade(activePanel, key)
      return
    }
    selectPrimaryTrade(key)
    setDetailPanel('primary')
    updatePaneSelection('primary', {
      selectedTradeKey: key,
      highlightedTradeKey: key,
      detailSelection: { kind: 'trade', tradeKey: key },
    })
    followOnlyScopeToTrade('primary', key)
  }, [activePanel, datasetTrades, followOnlyScopeToTrade, selectPrimaryTrade, splitScreen, updatePaneSelection, updatePaneState])

  const selectSidebarTrade = useCallback((key: TradeKey) => {
    const selected = datasetTrades.find((trade) => trade.canonicalKey === key)
    if (!selected) return
    if (splitScreen && activePanel !== 'primary') {
      const anchor = tradeTimeSeconds(selected.entryTime)
      setPaneSelectionOverride(activePanel, true)
      updatePaneState(activePanel, { tradeKey: key, symbol: selected.baseSymbol, focusAnchor: anchor })
      setPaneViewportCenter(activePanel, anchor)
      requestSidebarTradeJump(activePanel, selected)
      setDetailPanel(activePanel)
      updatePaneSelection(activePanel, {
        selectedTradeKey: key,
        highlightedTradeKey: key,
        detailSelection: { kind: 'trade', tradeKey: key },
      })
      followOnlyScopeToTrade(activePanel, key)
      return
    }
    selectTrade(key)
    requestSidebarTradeJump('primary', selected)
  }, [activePanel, datasetTrades, followOnlyScopeToTrade, selectTrade, splitScreen, updatePaneSelection, updatePaneState])

  const selectMarkerTrade = useCallback((panel: DateJumpPanel, key: TradeKey) => {
    // Marker clicks resolve the canonical key directly and never replace the
    // replay trade in the other pane. The detail/highlight target is the pane
    // that received the marker click.
    if (!datasetTrades.some((candidate) => candidate.canonicalKey === key)) return
    setDetailPanel(panel)
    updatePaneSelection(panel, {
      selectedTradeKey: key,
      highlightedTradeKey: key,
      detailSelection: { kind: 'trade', tradeKey: key },
    })
    followOnlyScopeToTrade(panel, key)
  }, [datasetTrades, followOnlyScopeToTrade, updatePaneSelection])

  const selectMarkerGroup = useCallback((panel: DateJumpPanel, group: MarkerGroup) => {
    const tradeKeys = group.members.map((member) => member.tradeKey)
    const availableKeys = new Set(datasetTrades.map((candidate) => candidate.canonicalKey))
    const realTradeKeys = tradeKeys.filter((key) => availableKeys.has(key))
    if (!realTradeKeys.length) return
    setDetailPanel(panel)
    updatePaneSelection(panel, {
      selectedTradeKey: null,
      highlightedTradeKey: null,
      detailSelection: { kind: 'group', groupKey: group.key, tradeKeys: realTradeKeys },
    })
    setOnlyScopes((current) => ({
      ...current,
      [panel]: current[panel] ? { kind: 'group', groupKey: group.key, tradeKeys: realTradeKeys } : null,
    }))
  }, [datasetTrades, updatePaneSelection])

  const resolvedActiveTradeRef = useRef<TradeKey | null>(null)
  useEffect(() => {
    if (isReplay) return
    if (!activeTrade) {
      resolvedActiveTradeRef.current = null
      return
    }
    if (resolvedActiveTradeRef.current === activeTrade.canonicalKey) return
    resolvedActiveTradeRef.current = activeTrade.canonicalKey
    const anchor = tradeTimeSeconds(activeTrade.entryTime)
    setFocusAnchor(anchor)
    if (viewMode === 'detail') viewportCenterRef.current = anchor
  }, [activeTrade, viewMode])

  useEffect(() => {
    if (isReplay || (tradeDataset === 'all' && !fullTradeData)) return
    const nextKey = selectionAfterDatasetSwitch(activeTradeKey, filteredTrades, rememberedTradeByDataset[tradeDataset])
    if (nextKey === activeTradeKey) return
    if (nextKey) selectPrimaryTrade(nextKey)
    else setActiveTradeKey(null)
  }, [activeTradeKey, filteredTrades, fullTradeData, rememberedTradeByDataset, selectPrimaryTrade, tradeDataset])

  const publishGotoDateRequests = useCallback((next: DateJumpRequests) => {
    gotoDateRequestsRef.current = next
    setGotoDateRequests(next)
  }, [])

  const clearGotoDateError = useCallback((panel: DateJumpPanel) => {
    setGotoDateErrors((current) => current[panel] === null
      ? current
      : { ...current, [panel]: null })
  }, [])

  const updateViewportCenter = useCallback((time: number) => {
    viewportCenterRef.current = time
    clearGotoDateError('primary')
  }, [clearGotoDateError])

  const updateSecondaryViewportCenter = useCallback((time: number) => {
    secondaryViewportCenterRef.current = time
    clearGotoDateError('secondary')
  }, [clearGotoDateError])

  const closeGotoDate = useCallback(() => {
    setGotoDateOpen(false)
  }, [])

  const openPaneGotoDate = useCallback((panel: DateJumpPanel) => {
    const trade = paneTradeById[panel]
    if (!chartLayout.paneIds.includes(panel) || !trade || !historyIndex) return
    const initialTime = paneViewportCenter(panel)
      || paneFocusAnchorById[panel]
      || tradeTimeSeconds(trade.entryTime)
    setGotoDateTarget(panel)
    setGotoDateInitialTime(initialTime)
    setGotoDateOpen(true)
  }, [chartLayout.paneIds, historyIndex, paneFocusAnchorById, paneTradeById])

  const openGotoDate = useCallback(() => openPaneGotoDate('primary'), [openPaneGotoDate])
  const openSecondaryGotoDate = useCallback(() => openPaneGotoDate('secondary'), [openPaneGotoDate])

  const handleGotoDateSubmit = useCallback((target: number) => {
    const targetTrade = paneTradeById[gotoDateTarget]
    const targetTimeframe = paneTimeframeById[gotoDateTarget]
    if (!targetTrade) return gotoDateTarget === 'primary' ? '当前没有可跳转的标的' : '副图当前没有可跳转的标的'
    const frame = historyIndex?.symbols[targetTrade.baseSymbol]?.timeframes[targetTimeframe]
    const error = historyFrameDateError(frame, targetTimeframe, target)
    if (error) return error
    clearGotoDateError(gotoDateTarget)

    const targetDataset = paneDatasetById[gotoDateTarget]
    const interval = targetDataset.frame?.intervalSeconds ?? timeframeSeconds[targetTimeframe]
    const loaded = targetDataset.candles
    const loadedTarget = loaded.length > 0
      && target >= loaded[0].time
      && target < loaded[loaded.length - 1].time + interval
    if (!loadedTarget) setPaneFocusAnchor(gotoDateTarget, target)
    else setPaneViewportCenter(gotoDateTarget, target)
    gotoDateRequestIdRef.current += 1
    const request: DateJumpRequest = {
      id: gotoDateRequestIdRef.current,
      time: target,
      resolvedTime: null,
      symbol: targetTrade.baseSymbol,
      timeframe: targetTimeframe,
      target: gotoDateTarget,
      source: 'user',
    }
    publishGotoDateRequests({ ...gotoDateRequestsRef.current, [gotoDateTarget]: request })
    return null
  }, [clearGotoDateError, gotoDateTarget, historyIndex, paneDatasetById, paneTimeframeById, paneTradeById, publishGotoDateRequests])

  const handleGotoDateHandled = useCallback((panel: DateJumpPanel, id: number, resolvedTime: number) => {
    const current = gotoDateRequestsRef.current[panel]
    if (!current || current.id !== id || current.resolvedTime !== null) return

    const next: DateJumpRequests = {
      ...gotoDateRequestsRef.current,
      [panel]: { ...current, resolvedTime },
    }
    clearGotoDateError(panel)
    if (current.source === 'user' && splitScreen) {
      const targetPanels = chartLayout.paneIds.filter((targetPanel) => targetPanel !== panel)
      for (const targetPanel of targetPanels) {
        const existingTargetRequest = gotoDateRequestsRef.current[targetPanel]
        const newerTargetRequest = existingTargetRequest && existingTargetRequest.id > current.id
        const targetTrade = paneTradeById[targetPanel]
        const targetTimeframe = paneTimeframeById[targetPanel]
        const targetFrame = targetTrade
          ? historyIndex?.symbols[targetTrade.baseSymbol]?.timeframes[targetTimeframe]
          : null
        const targetError = targetTrade
          ? historyFrameDateError(targetFrame, targetTimeframe, resolvedTime)
          : '目标图表当前没有可用行情数据'
        if (!newerTargetRequest && targetTrade && !targetError) {
          setPaneFocusAnchor(targetPanel, resolvedTime)
          gotoDateRequestIdRef.current += 1
          next[targetPanel] = {
            id: gotoDateRequestIdRef.current,
            time: resolvedTime,
            resolvedTime: null,
            symbol: targetTrade.baseSymbol,
            timeframe: targetTimeframe,
            target: targetPanel,
            source: 'sync',
            parentId: current.id,
          }
        } else if (!newerTargetRequest) {
          setGotoDateErrors((currentErrors) => ({ ...currentErrors, [targetPanel]: targetError ?? '目标图表暂无可用行情数据' }))
          if (existingTargetRequest?.resolvedTime === null) next[targetPanel] = null
        }
      }
      publishGotoDateRequests(next)
      return

      /* Legacy two-pane sync branch retained only as a migration reference.
      const targetPanel: DateJumpPanel = panel === 'primary' ? 'secondary' : 'primary'
      const existingTargetRequest = gotoDateRequestsRef.current[targetPanel]
      const newerTargetRequest = existingTargetRequest && existingTargetRequest.id > current.id
      const targetTrade = targetPanel === 'primary' ? activeTrade : secondaryTrade
      const targetTimeframe = targetPanel === 'primary' ? timeframe : secondaryTimeframe
      const targetFrame = targetTrade
        ? historyIndex?.symbols[targetTrade.baseSymbol]?.timeframes[targetTimeframe]
        : null
      const targetError = targetTrade
        ? historyFrameDateError(targetFrame, targetTimeframe, resolvedTime)
        : targetPanel === 'secondary' ? '副图当前没有可用行情数据' : '当前没有可用行情数据'
      // A sync request is still fail-closed: when the other symbol has no
      // real candle in this time range, leave that chart untouched instead of
      // inventing a candle or snapping to an unrelated neighboring chunk.
      if (!newerTargetRequest && targetTrade && !targetError) {
        if (targetPanel === 'primary') {
          viewportCenterRef.current = resolvedTime
          setFocusAnchor(resolvedTime)
        } else {
          secondaryViewportCenterRef.current = resolvedTime
          setSecondaryFocusAnchor(resolvedTime)
        }
        gotoDateRequestIdRef.current += 1
        next[targetPanel] = {
          id: gotoDateRequestIdRef.current,
          time: resolvedTime,
          resolvedTime: null,
          symbol: targetTrade.baseSymbol,
          timeframe: targetTimeframe,
          target: targetPanel,
          source: 'sync',
          parentId: current.id,
        }
      } else if (!newerTargetRequest) {
        setGotoDateErrors((currentErrors) => ({ ...currentErrors, [targetPanel]: targetError ?? '目标图表暂无可用行情数据' }))
        // Cancel an older unresolved request when the latest user action has
        // no real candle on the other panel; its late load must not win later.
        if (existingTargetRequest?.resolvedTime === null) next[targetPanel] = null
        */
      }
    publishGotoDateRequests(next)
  }, [chartLayout.paneIds, clearGotoDateError, historyIndex, paneTimeframeById, paneTradeById, publishGotoDateRequests, splitScreen])

  const clearGotoDateMarker = useCallback((panel: DateJumpPanel) => {
    if (!gotoDateRequestsRef.current[panel]) return
    publishGotoDateRequests({ ...gotoDateRequestsRef.current, [panel]: null })
  }, [publishGotoDateRequests])

  function selectChartLayout(nextLayoutId: ChartLayoutId) {
    if (isReplay) {
      replay.invalidate()
      const source = paneStates[activePanel]
      setPaneStates(current => Object.fromEntries(Object.entries(current).map(([id, state]) => [id, getChartLayout(nextLayoutId).paneIds.includes(id as ChartPaneId) ? { ...state, ...(chartSyncSettings.symbol ? { symbol: source.symbol } : {}), ...(chartSyncSettings.interval ? { timeframe: source.timeframe } : {}) } : state])) as Record<ChartPaneId, PaneState>)
      setChartLayoutId(nextLayoutId)
      if (chartSyncSettings.dateRange) setSyncVisibleRange(chartSyncActionsRef.current[activePanel]?.getVisibleRange() ?? null)
      if (nextLayoutId === 'single') { setSyncSettingsOpen(false); setSyncVisibleRange(null); setSyncTimeRequest(null) }
      if (!getChartLayout(nextLayoutId).paneIds.includes(activePanel)) { setActivePanel('primary'); keyboardPanelRef.current = 'primary' }
      return
    }
    const nextLayout = getChartLayout(nextLayoutId)
    const sourceTrade = activeTrade
    if (nextLayoutId !== 'single' && !sourceTrade) return
    keyboardPanelRef.current = nextLayout.paneIds.includes(activePanel) ? activePanel : 'primary'
    setActivePanel(keyboardPanelRef.current)
    if (!nextLayout.paneIds.includes(detailPanel)) {
      setDetailPanel('primary')
      updatePaneOnlyScope(detailPanel, null)
    }
    if (nextLayoutId === 'single') {
      setChartLayoutId('single')
      setDetailPanel('primary')
      setSyncSettingsOpen(false)
      setSyncVisibleRange(null)
      setSyncCrosshairTime(null)
      setSyncCrosshairSource(null)
      authoritativeCrosshairTimeRef.current = null
      setSyncTimeRequest(null)
      for (const panel of ['secondary', 'tertiary', 'quaternary'] as const) setPaneSelectionOverride(panel, false)
      publishGotoDateRequests({ primary: gotoDateRequestsRef.current.primary, secondary: null, tertiary: null, quaternary: null })
      return
    }
    const anchor = viewportCenterRef.current || focusAnchor
    setPaneStates((current) => {
      const next = { ...current }
      for (const panel of nextLayout.paneIds) {
        if (panel === 'primary' || next[panel].tradeKey) continue
        next[panel] = {
          ...next[panel],
          symbol: sourceTrade!.baseSymbol,
          tradeKey: sourceTrade!.canonicalKey,
          timeframe,
          focusAnchor: anchor,
          showMarkers: true,
        }
        setPaneViewportCenter(panel, anchor)
        setPaneSelectionOverride(panel, false)
      }
      return next
    })
    setChartLayoutId(nextLayoutId)
    if (chartSyncSettings.dateRange) {
      const nextRange = lastVisibleRangeByPanelRef.current.primary
      setSyncVisibleRange(nextRange)
    }
    if (chartSyncSettings.crosshair) {
      const nextTime = sharedCrosshairForRefresh(authoritativeCrosshairTimeRef.current, lastCrosshairByPanelRef.current.primary)
      setSyncCrosshairSource('primary')
      setSyncCrosshairTime(nextTime)
    }
    const nextRequests = { ...gotoDateRequestsRef.current }
    for (const panel of ['secondary', 'tertiary', 'quaternary'] as const) {
      if (!nextLayout.paneIds.includes(panel)) nextRequests[panel] = null
    }
    publishGotoDateRequests(nextRequests)
  }

  function toggleSplitScreen() {
    selectChartLayout(splitScreen ? 'single' : 'two-horizontal')
  }

  function handleSplitButtonClick() {
    if (!splitScreen) {
      toggleSplitScreen()
      setSyncSettingsOpen(true)
      return
    }
    setSyncSettingsOpen((open) => !open)
  }

  function selectAuxiliarySymbol(panel: Exclude<ChartPaneId, 'primary'>, symbol: string) {
    if (isReplay) { selectReplaySymbol(panel, symbol); return }
    const anchor = paneViewportCenter(panel) || paneViewportCenter('primary') || focusAnchor
    clearGotoDateError(panel)
    const syncSymbols = splitScreen && chartSyncSettings.symbol
    const selectedTrade = datasetTrades
      .filter((trade) => trade.baseSymbol === symbol)
      .find((trade) => trade.marketStatus === 'available')
      ?? datasetTrades.find((trade) => trade.baseSymbol === symbol)
    if (!syncSymbols) setPaneSelectionOverride(panel, true)
    clearPaneSelection(panel)
    updatePaneOnlyScope(panel, null)
    if (gotoDateRequestsRef.current[panel]) {
      publishGotoDateRequests({ ...gotoDateRequestsRef.current, [panel]: null })
    }
    updatePaneState(panel, { symbol, tradeKey: selectedTrade?.canonicalKey ?? null, focusAnchor: anchor })
    setPaneViewportCenter(panel, anchor)
    if (syncSymbols) selectSymbol(symbol)
  }

  function selectSecondarySymbol(symbol: string) {
    selectAuxiliarySymbol('secondary', symbol)
  }

  function selectPaneTimeframe(panel: DateJumpPanel, nextTimeframe: Timeframe) {
    if (isReplay) {
      if (paneTimeframeById[panel] === nextTimeframe) return
      if (replay.autoStep) replay.setStep(REPLAY_FRAME_MINUTES[nextTimeframe])
      replay.invalidate()
      const visible = chartSyncActionsRef.current[panel]?.getVisibleRange()
      const last = paneDatasetById[panel].candles[paneDatasetById[panel].candles.length - 1]
      const anchor = !visible || !last || visible.to >= last.time ? replay.cutoff : Math.min(replay.cutoff, paneViewportCenter(panel) || replay.cutoff)
      const targets = splitScreen && chartSyncSettings.interval ? chartLayout.paneIds : [panel]
      for (const target of targets) updatePaneState(target, { timeframe: nextTimeframe, focusAnchor: anchor })
      if (chartSyncSettings.dateRange && visible) setSyncVisibleRange({ ...visible })
      return
    }
    if (paneTimeframeById[panel] === nextTimeframe) return
    const anchor = paneViewportCenter(panel) || paneFocusAnchorById[panel] || focusAnchor
    clearGotoDateError(panel)

    // A timeframe change rebuilds each pane's resident candle set. Capture the
    // active pane's current absolute time range before that rebuild, then let
    // the ChartPanel apply it after the new series is ready. This is the same
    // range that a small manual drag would broadcast, but it happens at the
    // moment the timeframe changes.
    if (splitScreen) {
      if (chartSyncSettings.dateRange) {
        const sourceRange = chartSyncActionsRef.current[panel]?.getVisibleRange()
          ?? lastVisibleRangeByPanelRef.current[panel]
          ?? visibleChartPanesRef.current
            .map((sourcePanel) => chartSyncActionsRef.current[sourcePanel]?.getVisibleRange() ?? lastVisibleRangeByPanelRef.current[sourcePanel])
            .find((range): range is SyncVisibleRange => range !== null && range !== undefined)
        setSyncVisibleRange(sourceRange ? { ...sourceRange } : null)
      }
      if (chartSyncSettings.crosshair) {
        const nextTime = sharedCrosshairForRefresh(authoritativeCrosshairTimeRef.current, lastCrosshairByPanelRef.current[panel])
        authoritativeCrosshairTimeRef.current = nextTime
        setSyncCrosshairSource(panel)
        setSyncCrosshairTime(nextTime)
      }
    }

    updatePaneState(panel, { timeframe: nextTimeframe, focusAnchor: anchor })
    setPaneViewportCenter(panel, anchor)
    if (splitScreen && chartSyncSettings.interval) {
      for (const targetPanel of chartLayout.paneIds) {
        if (targetPanel === panel) continue
        updatePaneState(targetPanel, { timeframe: nextTimeframe, focusAnchor: anchor })
        setPaneViewportCenter(targetPanel, anchor)
      }
    }
  }

  function selectPrimaryTimeframe(nextTimeframe: Timeframe) {
    selectPaneTimeframe('primary', nextTimeframe)
  }

  function selectSecondaryTimeframe(nextTimeframe: Timeframe) {
    selectPaneTimeframe('secondary', nextTimeframe)
  }

  function selectActiveTimeframe(nextTimeframe: Timeframe) {
    selectPaneTimeframe(activePanel, nextTimeframe)
  }

  function selectAdjacent(offset: number) {
    if (!filteredTrades.length) return
    const current = activeIndex >= 0 ? activeIndex : 0
    const next = filteredTrades[Math.min(filteredTrades.length - 1, Math.max(0, current + offset))]
    if (next) selectTrade(next.canonicalKey)
  }

  function selectSymbol(symbol: string) {
    if (isReplay) { selectReplaySymbol('primary', symbol); return }
    const strictFilters = { ...filters, symbol }
    const strictVisible = filterDatasetTrades(datasetTrades, strictFilters)
    const symbolTrades = datasetTrades.filter((trade) => trade.baseSymbol === symbol)
    // The chart symbol selector should never turn a valid symbol switch into
    // an empty replay merely because the drawer still has a side/year/status
    // filter from the previous symbol. Relax those filters only when needed;
    // normal sidebar filtering remains unchanged.
    const symbolFilters = strictVisible.length || !symbolTrades.length
      ? { symbol }
      : { symbol, side: 'all' as const, year: 'all', status: 'all' as const }
    const nextFilters = { ...filters, ...symbolFilters }
    const selectedTrade = symbolTrades.find((trade) => trade.marketStatus === 'available') ?? symbolTrades[0] ?? null
    const anchor = selectedTrade ? tradeTimeSeconds(selectedTrade.entryTime) : (paneViewportCenter('primary') || focusAnchor)
    setFiltersByDataset((current) => ({ ...current, [tradeDataset]: nextFilters }))
    clearPaneSelection('primary')
    updatePaneOnlyScope('primary', null)
    if (gotoDateRequestsRef.current.primary) {
      publishGotoDateRequests({ ...gotoDateRequestsRef.current, primary: null })
    }
    updatePaneState('primary', { symbol, tradeKey: selectedTrade?.canonicalKey ?? null, focusAnchor: anchor })
    viewportCenterRef.current = anchor
    setRememberedTradeByDataset((current) => ({ ...current, [tradeDataset]: selectedTrade?.canonicalKey ?? null }))
    if (splitScreen && chartSyncSettings.symbol) {
      for (const panel of ['secondary', 'tertiary', 'quaternary'] as const) setPaneSelectionOverride(panel, false)
      for (const panel of chartLayout.paneIds.filter((item) => item !== 'primary')) {
        clearPaneSelection(panel)
        updatePaneOnlyScope(panel, null)
        if (gotoDateRequestsRef.current[panel]) {
          publishGotoDateRequests({ ...gotoDateRequestsRef.current, [panel]: null })
        }
        updatePaneState(panel, { symbol, tradeKey: selectedTrade?.canonicalKey ?? null, focusAnchor: anchor })
        setPaneViewportCenter(panel, anchor)
      }
    }
  }

  function openActiveGotoDate() {
    if (isReplay) { replay.setPlaying(false); setGotoDateInitialTime(replay.cutoff); setGotoDateOpen(true); return }
    openPaneGotoDate(activePanel)
  }

  function toggleActiveMarkers() {
    const selection = paneSelections[activePanel].detailSelection
    const next = toggleAllMarkerMode(paneShowMarkersById[activePanel], selection, onlyScopes[activePanel])
    updatePaneBoolean(activePanel, 'showMarkers', next.showAll)
    updatePaneOnlyScope(activePanel, next.onlyScope)
  }

  function toggleChartSyncSetting(setting: ChartSyncSetting) {
    const enabled = !chartSyncSettings[setting]
    setChartSyncSettings((current) => ({ ...current, [setting]: enabled }))
    if (setting === 'time') {
      if (!enabled) setSyncTimeRequest(null)
      else { syncTimeRequestIdRef.current++; setSyncTimeRequest({ id: syncTimeRequestIdRef.current, source: activePanel, time: paneViewportCenter(activePanel) || replay.cutoff }) }
    }
    if (setting === 'crosshair') {
      const nextTime = enabled
        ? sharedCrosshairForRefresh(authoritativeCrosshairTimeRef.current, lastCrosshairByPanelRef.current[activePanel])
        : null
      authoritativeCrosshairTimeRef.current = nextTime
      setSyncCrosshairSource(enabled ? activePanel : null)
      setSyncCrosshairTime(nextTime)
      if (!enabled) {
        pendingCrosshairBroadcastRef.current = null
        if (crosshairBroadcastFrameRef.current !== null) {
          window.cancelAnimationFrame(crosshairBroadcastFrameRef.current)
          crosshairBroadcastFrameRef.current = null
        }
        for (const panel of visibleChartPanesRef.current) chartSyncActionsRef.current[panel]?.applyCrosshairTime(null)
      }
    }
    if (setting === 'dateRange') {
      const nextRange = enabled ? lastVisibleRangeByPanelRef.current[activePanel] : null
      setSyncVisibleRange(nextRange)
      if (!enabled) {
        pendingVisibleRangeBroadcastRef.current = null
        if (visibleRangeBroadcastFrameRef.current !== null) {
          window.cancelAnimationFrame(visibleRangeBroadcastFrameRef.current)
          visibleRangeBroadcastFrameRef.current = null
        }
      }
    }
    if (!enabled || !splitScreen) return
    if (isReplay && (setting === 'symbol' || setting === 'interval')) {
      replay.invalidate()
      const source = paneStates[activePanel]
      for (const target of chartLayout.paneIds) updatePaneState(target, { ...(setting === 'symbol' ? { symbol: source.symbol } : { timeframe: source.timeframe }), focusAnchor: replay.cutoff })
      return
    }
    if (setting === 'symbol') {
      const sourceSymbol = paneTradeById[activePanel]?.baseSymbol ?? paneStates[activePanel].symbol
      if (!sourceSymbol) return
      for (const panel of ['secondary', 'tertiary', 'quaternary'] as const) setPaneSelectionOverride(panel, false)
      const syncedTrade = datasetTrades
        .filter((trade) => trade.baseSymbol === sourceSymbol)
        .find((trade) => trade.marketStatus === 'available')
        ?? datasetTrades.find((trade) => trade.baseSymbol === sourceSymbol)
      const anchor = paneViewportCenter(activePanel) || focusAnchor
      for (const panel of chartLayout.paneIds) {
        if (panel === 'primary') continue
        clearPaneSelection(panel)
        updatePaneOnlyScope(panel, null)
        if (gotoDateRequestsRef.current[panel]) {
          publishGotoDateRequests({ ...gotoDateRequestsRef.current, [panel]: null })
        }
        updatePaneState(panel, { symbol: sourceSymbol, tradeKey: syncedTrade?.canonicalKey ?? null, focusAnchor: anchor })
        setPaneViewportCenter(panel, anchor)
      }
      if (activePanel !== 'primary' && filters.symbol !== sourceSymbol) updateFilters({ symbol: sourceSymbol })
    }
    if (setting === 'interval') {
      const sourceTimeframe = paneTimeframeById[activePanel]
      const anchor = paneViewportCenter(activePanel) || focusAnchor
      for (const panel of chartLayout.paneIds) {
        updatePaneState(panel, { timeframe: sourceTimeframe, focusAnchor: anchor })
        setPaneViewportCenter(panel, anchor)
      }
    }
  }

  function resetFilters() {
    applyFilters({ ...emptyTradeFilters })
  }

  function updateFilters(patch: Partial<TradeFilters>) {
    applyFilters({ ...filters, ...patch })
  }

  function applyFilters(nextFilters: TradeFilters) {
    const nextVisible = filterDatasetTrades(datasetTrades, nextFilters)
    const nextKey = selectionAfterDatasetSwitch(activeTradeKey, nextVisible, rememberedTradeByDataset[tradeDataset])
    setFiltersByDataset((current) => ({ ...current, [tradeDataset]: nextFilters }))
    clearAllPaneSelections()
    clearAllOnlyScopes()
    setActiveTradeKey(nextKey)
    setRememberedTradeByDataset((current) => ({ ...current, [tradeDataset]: nextKey }))
    const selected = nextKey ? nextVisible.find((trade) => trade.canonicalKey === nextKey) : null
    if (selected) {
      const anchor = tradeTimeSeconds(selected.entryTime)
      setFocusAnchor(anchor)
      viewportCenterRef.current = anchor
    }
  }

  function switchDataset(nextDataset: TradeDataset) {
    if (nextDataset === tradeDataset) return
    const nextTrades = nextDataset === 'all'
      ? fullTradeData?.trades ?? []
      : tradesForDataset(curatedTradeData.trades, 'curated-5pct')
    const nextVisible = filterDatasetTrades(nextTrades, filtersByDataset[nextDataset])
    const nextKey = nextDataset === 'all' && !fullTradeData
      ? activeTradeKey ?? rememberedTradeByDataset.all
      : selectionAfterDatasetSwitch(activeTradeKey, nextVisible, rememberedTradeByDataset[nextDataset])
    setRememberedTradeByDataset((current) => ({ ...current, [tradeDataset]: activeTradeKey, [nextDataset]: nextKey }))
    clearAllPaneSelections()
    clearAllOnlyScopes()
    setTradeDataset(nextDataset)
    const selected = nextTrades.find((trade) => trade.canonicalKey === nextKey)
      ?? curatedTradeData.trades.find((trade) => trade.canonicalKey === nextKey)
    setActiveTradeKey(nextKey)
    if (selected) {
      const anchor = tradeTimeSeconds(selected.entryTime)
      setFocusAnchor(anchor)
      viewportCenterRef.current = anchor
    }
  }

  function retryFullTradeData() {
    setFullTradeDataError(null)
    setFullTradeDataRetry((value) => value + 1)
  }

  function closeDetail() {
    // Closing the card is intentionally independent from the marker scope.
    clearPaneSelection(detailPanel)
  }

  function enterOnlySelection(panel: DateJumpPanel) {
    const selection = paneSelections[panel].detailSelection
    const scope = scopeForSelection(selection)
    if (!scope) return
    updatePaneBoolean(panel, 'showMarkers', false)
    updatePaneOnlyScope(panel, scope)
  }

  function exitOnlySelection(panel: DateJumpPanel) {
    updatePaneOnlyScope(panel, null)
    updatePaneBoolean(panel, 'showMarkers', true)
  }

  function selectDetailTrade(key: TradeKey) {
    const allowedKeys = detailSelection?.kind === 'group'
      ? detailSelection.tradeKeys
      : detailSelection?.kind === 'trade'
        ? [detailSelection.tradeKey]
        : []
    if (!allowedKeys.includes(key)) return
    if (!datasetTrades.some((item) => item.canonicalKey === key)) return
    if (detailPanel !== 'primary') updatePaneState(detailPanel, { tradeKey: key })
    updatePaneSelection(detailPanel, {
      selectedTradeKey: key,
      highlightedTradeKey: key,
      detailSelection: { kind: 'trade', tradeKey: key },
    })
    followOnlyScopeToTrade(detailPanel, key)
  }

  const fullTradesPending = tradeDataset === 'all' && !fullTradeData && fullTradeDataStatus !== 'error'
  const fullTradesFailed = tradeDataset === 'all' && !fullTradeData && fullTradeDataStatus === 'error'
  const noActiveTradeMessage = fullTradesPending
    ? '正在载入全部交割单…'
    : fullTradesFailed
      ? '全部交割单载入失败'
      : '无匹配交易'
  const replayPrices: Record<string, number> = {}
  for (const panel of chartLayout.paneIds) {
    const last = paneDatasetById[panel].candles[paneDatasetById[panel].candles.length - 1]
    if (isReplay && last?.replaySourceEnd === replay.cutoff) replayPrices[paneStates[panel].symbol] = last.close
  }
  const replayReady = isReplay && !navigationBusy && markets.length > 0 && chartLayout.paneIds.every(panel => {
    const data = paneDatasetById[panel]
    return data.status === 'ready' && !data.error && data.candles[data.candles.length - 1]?.replaySourceEnd === replay.cutoff
  })
  const paper = usePaperTrading(markets, replay.cutoff, replayPrices, replayReady && !replay.busy && !replay.selecting)
  const [showReplayMarkers, setShowReplayMarkers] = useState(true)
  useEffect(() => { paper.cancelPreview() }, [workMode, activePanel, paneStates[activePanel].symbol, replay.session])
  // Re-establish the active pane's view after a replay navigation or a new
  // pane's data arrives. Never reuse a range from the previous replay date.
  useEffect(() => {
    if (!replayReady || !splitScreen) return
    const frame = window.requestAnimationFrame(() => {
      const range = chartSyncActionsRef.current[activePanel]?.getVisibleRange()
      if (!range) return
      if (chartSyncSettings.dateRange) setSyncVisibleRange({ ...range })
      else if (chartSyncSettings.time) {
        syncTimeRequestIdRef.current++
        setSyncTimeRequest({ id: syncTimeRequestIdRef.current, source: activePanel, time: (range.from + range.to) / 2 })
      }
    })
    return () => window.cancelAnimationFrame(frame)
  }, [replayReady, replay.session, chartLayoutId, chartSyncSettings.dateRange, chartSyncSettings.time])
  const replaySteps = STEPS
  const prepareByPanel = { primary: preparePrimary, secondary: prepareSecondary, tertiary: prepareTertiary, quaternary: prepareQuaternary }
  replay.environment.current = {
    ready: replayReady,
    step: replay.step,
    prepare: async (from, to) => {
      const prepared = await Promise.all(chartLayout.paneIds.map(async panel => [paneStates[panel].symbol, await prepareByPanel[panel](from, to)] as const))
      const rows = Object.fromEntries(prepared)
      return preparePaperReplay(paper.account, rows, from, to)
    },
    onAdvance: paper.applyAdvance,
  }
  function resetReplay(time: number) {
    setSyncVisibleRange(null); setSyncTimeRequest(null)
    setSelectedPaperTradeId(null)
    for (const panel of chartLayout.paneIds) clearPaneSelection(panel)
    publishGotoDateRequests({ primary: null, secondary: null, tertiary: null, quaternary: null })
    replay.reset(time); paper.reset(); setSharedDrawingTool(null)
    setPaneStates(current => Object.fromEntries(Object.entries(current).map(([panel, state]) => [panel, { ...state, focusAnchor: time }])) as Record<ChartPaneId, PaneState>)
  }
  async function resolveReplayNavigation(target: number | 'latest', symbols: string[]) {
    const rows = await loadSymbols()
    const requested = [...new Set(symbols.map(symbol => resolveReplayContract(rows, symbol)))]
    const bounds = await Promise.all(requested.map(async symbol => ({ symbol, ...await loadReplayBounds(symbol) })))
    const first = bounds.reduce((a, b) => a.first > b.first ? a : b)
    const latest = Math.min(...bounds.map(b => b.latest))
    const at = target === 'latest' ? latest : Math.max(first.first + 60, Math.min(target, latest))
    return { at, rows: rows.map(m => { const bound = bounds.find(b => b.symbol === m.symbol); return bound ? { ...m, onboardDate: bound.first * 1000 } : m }), first: target !== 'latest' && target <= first.first ? { symbol: first.symbol, time: first.first } : null }
  }
  function commitReplayNavigation(result: Awaited<ReturnType<typeof resolveReplayNavigation>>) {
    catalogTime.current = Date.now(); setMarkets(result.rows); setHistoryStart(result.first); setCatalogError(null)
    setPaneStates(current => Object.fromEntries(Object.entries(current).map(([panel, state]) => [panel, { ...state, symbol: resolveReplayContract(result.rows, state.symbol) }])) as Record<ChartPaneId, PaneState>)
  }
  async function selectReplaySymbol(panel: ChartPaneId, symbol: string) {
    const epoch = ++navigationEpoch.current
    paper.cancelPreview(); replay.invalidate(); setNavigationBusy(true)
    try {
      const targets = splitScreen && chartSyncSettings.symbol ? chartLayout.paneIds : [panel]
      const result = await resolveReplayNavigation('latest', chartLayout.paneIds.map(id => targets.includes(id) ? symbol : paneStates[id].symbol))
      if (epoch !== navigationEpoch.current) return
      await paper.settleTo(replay.cutoff, result.at, () => epoch === navigationEpoch.current)
      if (epoch !== navigationEpoch.current) return
      commitReplayNavigation(result); setSyncVisibleRange(null); setSyncTimeRequest(null); replay.reset(result.at)
      setPaneStates(current => Object.fromEntries(Object.entries(current).map(([id, state]) => [id, { ...state, symbol: targets.includes(id as ChartPaneId) ? symbol : state.symbol, focusAnchor: result.at }])) as Record<ChartPaneId, PaneState>)
    } catch (error) { if (epoch === navigationEpoch.current) setCatalogError((error as Error).message) }
    finally { if (epoch === navigationEpoch.current) setNavigationBusy(false) }
  }
  async function gotoReplayDate(target: number) {
    try {
      const result = await resolveReplayNavigation(target, chartLayout.paneIds.map(panel => paneStates[panel].symbol))
      commitReplayNavigation(result); resetReplay(result.at); return null
    } catch (error) { return (error as Error).message }
  }
  function switchWorkMode(next: 'trades' | 'replay') {
    if (next === workMode) return
    paper.cancelPreview(); replay.invalidate(); setSyncVisibleRange(null); setSyncTimeRequest(null); setSharedDrawingTool(null)
    publishGotoDateRequests({ primary: null, secondary: null, tertiary: null, quaternary: null })
    if (next === 'replay') {
      tradePaneSnapshot.current = paneStates
      const at = Math.floor(Date.now() / 60000) * 60
      setNavigationBusy(true); setHistoryStart(null)
      replay.reset(at); replay.setOpen(true); paper.reset(); setDrawerOpen(true)
      const firstEntry = !hasEnteredReplay.current
      hasEnteredReplay.current = true
      setPaneStates(current => Object.fromEntries(Object.entries(current).map(([panel, state]) => [panel, { ...state, ...(firstEntry ? { timeframe: '1d' } : {}), symbol: 'BTCUSDT', focusAnchor: at }])) as Record<ChartPaneId, PaneState>)
      if (replay.autoStep) replay.setStep(firstEntry ? 1440 : REPLAY_FRAME_MINUTES[paneStates[activePanel].timeframe])
    } else if (tradePaneSnapshot.current) setPaneStates(tradePaneSnapshot.current)
    setWorkMode(next)
  }
  const drawingSymbol = (symbol: string) => isReplay && symbol.endsWith('USDT') ? symbol.slice(0, -4) : symbol
  const chartSymbols = isReplay ? markets.map(m => m.symbol) : symbols
  function reviewPaperTrade(symbol: string, positionId: number, openedAt: number, closedId: number | null = null) {
    setShowReplayMarkers(true); paper.cancelPreview()
    replay.setPlaying(false)
    replay.setSelecting(false)
    setSelectedPaperTradeId(closedId)
    const key = `full:${1000000000 + positionId}` as TradeKey
    updatePaneState(activePanel, { symbol })
    updatePaneSelection(activePanel, { selectedTradeKey: key, highlightedTradeKey: key, detailSelection: { kind: 'trade', tradeKey: key } })
    // Paper entries occur at an exclusive replay boundary. Select the candle
    // that supplied that quote and reuse the existing sidebar jump/halo path.
    const interval = timeframeSeconds[paneStates[activePanel].timeframe]
    const entryCandle = Math.floor((openedAt / 1000 - 0.001) / interval) * interval
    requestSidebarTradeJump(activePanel, { baseSymbol: symbol, marketStatus: 'available', entryTime: new Date(entryCandle * 1000).toLocaleString('sv-SE', { timeZone: 'Asia/Shanghai', hour12: false }) })
  }
  const paperMarkerTargets = (panel: ChartPaneId): MarkerTarget[] => {
    if (!showReplayMarkers) return []
    const data = paneDatasetById[panel].candles
    const interval = timeframeSeconds[paneStates[panel].timeframe]
    const times = new Set(data.map(c => c.time))
    return paper.account.fills.filter(fill => fill.symbol === paneStates[panel].symbol && fill.time <= replay.cutoff * 1000).flatMap(fill => {
      const time = Math.floor((fill.time / 1000 - 0.001) / interval) * interval
      if (!times.has(time)) return []
      const side = fill.side === 1 ? '多' as const : '空' as const
      const action = markerAction({ kind: fill.kind, side })
      return [{ tradeKey: `full:${1000000000 + fill.positionId}` as TradeKey, displayId: `模拟${fill.positionId}`, eventTime: new Date(fill.time).toISOString(), time, kind: fill.kind, side, action, label: markerActionLabel(action) }]
    })
  }
  const replayPanelProps = (panel: ChartPaneId) => ({
    replayPaper: isReplay ? paper : undefined,
    replayTradingReady: replayReady && !replay.busy && !replay.selecting,
    onReplayProtectionEdit: () => { replay.setPlaying(false); paper.cancelPreview() },
    replayCutoff: isReplay ? replay.cutoff : undefined,
    onReplaySelect: isReplay && replay.selecting ? (time: number) => resetReplay(time) : undefined,
    onCancelReplaySelect: () => replay.setSelecting(false),
    onSearchSymbol: isReplay ? () => { setSearchPanel(panel); replay.setPlaying(false) } : undefined,
    replayTickSize: isReplay ? Number(markets.find(m => m.symbol === paneStates[panel].symbol)?.filters?.find(f => f.filterType === 'PRICE_FILTER')?.tickSize || 0.01) : undefined,
  })
  const primaryDrawingStoreKey = `primary:${drawingSymbol(paneStates.primary.symbol)}`
  const secondaryDrawingStoreKey = `secondary:${secondarySymbol}`
  const activeTimeframe = splitScreen ? paneTimeframeById[activePanel] : timeframe
  const activeOnlyScope = onlyScopes[activePanel]
  const activeMarkersVisible = paneShowMarkersById[activePanel] && !activeOnlyScope
  const activePaneHasSelection = paneSelections[activePanel].detailSelection !== null
  const primarySelectedTradeKey = paneSelections.primary.selectedTradeKey
  const secondarySelectedTradeKey = paneSelections.secondary.selectedTradeKey
  const primarySelectedGroupKey = paneSelections.primary.detailSelection?.kind === 'group' ? paneSelections.primary.detailSelection.groupKey : null
  const secondarySelectedGroupKey = paneSelections.secondary.detailSelection?.kind === 'group' ? paneSelections.secondary.detailSelection.groupKey : null
  const primaryHighlightedTradeKey = paneSelections.primary.highlightedTradeKey
  const secondaryHighlightedTradeKey = paneSelections.secondary.highlightedTradeKey
  const primaryChartContent = primaryChartTrade ? <ChartPanel
    {...replayPanelProps('primary')}
    key="primary"
    panel="primary"
    isActive={!splitScreen || activePanel === 'primary'}
    onActivate={handlePanelActivate}
    keyboardPanelRef={keyboardPanelRef}
    dateDialogOpen={gotoDateOpen}
    trade={primaryChartTrade}
    symbols={chartSymbols}
    onSelectSymbol={selectSymbol}
    timeframe={timeframe}
    theme={theme}
    dataset={dataset}
    drawingStoreKey={primaryDrawingStoreKey}
    storedDrawings={drawingStores[primaryDrawingStoreKey] ?? []}
    onDrawingsChange={updateDrawingStore}
    markerTargets={isReplay ? paperMarkerTargets('primary') : markerTargets}
    focusAnchor={focusAnchor}
    jumpRequest={gotoDateRequests.primary}
    jumpDateError={gotoDateErrors.primary}
    onJumpHandled={handleGotoDateHandled}
    onClearJumpMarker={() => clearGotoDateMarker('primary')}
    selectedTradeKey={primarySelectedTradeKey}
    selectedGroupKey={primarySelectedGroupKey}
    highlightedTradeKey={primaryHighlightedTradeKey}
    allMarkersMode={showAllMarkers && !onlyScopes.primary}
    onSelectTrade={(key) => { if (!isReplay) selectMarkerTrade('primary', key) }}
    onSelectGroup={(group) => { if (!isReplay) selectMarkerGroup('primary', group) }}
    onNeedAdjacent={requestAdjacent}
    onViewportCenter={updateViewportCenter}
    onRetry={retryFailed}
    syncCrosshairTime={syncCrosshairTime}
    syncCrosshairSource={syncCrosshairSource}
    syncVisibleRange={syncVisibleRange}
    syncTimeRequest={syncTimeRequest}
    onCrosshairMove={handleChartCrosshairMove}
     onVisibleRangeChange={handleChartVisibleRangeChange}
     onTimeSelect={handleChartTimeSelect}
     onSyncActionsReady={registerChartSyncActions}
     showDrawingToolbar
     volumeVisible={paneVolumeVisible.primary}
     onVolumeVisibleChange={(visible) => updatePaneVolumeVisible('primary', visible)}
     volumeToolbarVisible={paneVolumeVisible[activePanel]}
     onVolumeToolbarVisibleChange={(visible) => updatePaneVolumeVisible(activePanel, visible)}
     drawingDeleteRequest={drawingDeleteRequests.primary}
     drawingToolbarStatus={drawingToolbarStatusByPanel[activePanel]}
     onDrawingDeleteRequest={requestActivePaneDrawingDelete}
     onDrawingToolbarStatusChange={updateDrawingToolbarStatus}
     sharedDrawingTool={sharedDrawingTool}
     onDrawingToolChange={setSharedDrawingTool}
  /> : <div className="chart-empty"><strong>{fullTradesPending ? '正在载入全部交割单…' : fullTradesFailed ? '全部交割单载入失败，请在交易列表中重试' : '当前筛选没有可显示的交易'}</strong></div>
  const detailCard = !isReplay && detailSelection && detailTrades.length > 0 && <TradeDetailCard
    selection={detailSelection}
    trades={detailTrades}
    dataset={tradeDataset}
    onClose={closeDetail}
    onOnly={() => enterOnlySelection(detailPanel)}
    onSelectTrade={selectDetailTrade}
  />
  const primaryDetailCard = detailPanel === 'primary' ? detailCard : null
  const renderAuxiliaryChart = (panel: Exclude<ChartPaneId, 'primary'>) => {
    const trade = isReplay ? replayContext(panel) : paneTradeById[panel]
    if (!trade) return <div className="chart-empty"><strong>当前窗格没有可显示的交易</strong></div>
    const state = paneStates[panel]
    const drawingStoreKey = `${panel}:${drawingSymbol(state.symbol)}`
    const requestAdjacentForPanel = panel === 'secondary'
      ? requestSecondaryAdjacent
      : panel === 'tertiary'
        ? requestTertiaryAdjacent
        : requestQuaternaryAdjacent
    const retryForPanel = panel === 'secondary'
      ? retrySecondaryFailed
      : panel === 'tertiary'
        ? retryTertiaryFailed
        : retryQuaternaryFailed
    const viewportUpdateForPanel = (time: number) => {
      setPaneViewportCenter(panel, time)
      clearGotoDateError(panel)
    }
    return <ChartPanel
      key={panel}
      {...replayPanelProps(panel)}
      panel={panel}
      isActive={activePanel === panel}
      onActivate={handlePanelActivate}
      keyboardPanelRef={keyboardPanelRef}
      dateDialogOpen={gotoDateOpen}
      trade={trade}
      symbols={chartSymbols}
      onSelectSymbol={(symbol) => selectAuxiliarySymbol(panel, symbol)}
      timeframe={state.timeframe}
      theme={theme}
      dataset={paneDatasetById[panel]}
      drawingStoreKey={drawingStoreKey}
      storedDrawings={drawingStores[drawingStoreKey] ?? []}
      onDrawingsChange={updateDrawingStore}
      markerTargets={isReplay ? paperMarkerTargets(panel) : panel === 'secondary' ? secondaryMarkerTargets : panel === 'tertiary' ? tertiaryMarkerTargets : quaternaryMarkerTargets}
      focusAnchor={state.focusAnchor}
      jumpRequest={gotoDateRequests[panel]}
      jumpDateError={gotoDateErrors[panel]}
      onJumpHandled={handleGotoDateHandled}
      onClearJumpMarker={() => clearGotoDateMarker(panel)}
      selectedTradeKey={paneSelections[panel].selectedTradeKey}
      selectedGroupKey={paneSelections[panel].detailSelection?.kind === 'group' ? paneSelections[panel].detailSelection.groupKey : null}
      highlightedTradeKey={paneSelections[panel].highlightedTradeKey}
      allMarkersMode={paneShowMarkersById[panel] && !onlyScopes[panel]}
      onSelectTrade={(key) => { if (!isReplay) selectMarkerTrade(panel, key) }}
      onSelectGroup={(group) => { if (!isReplay) selectMarkerGroup(panel, group) }}
      onNeedAdjacent={requestAdjacentForPanel}
      onViewportCenter={viewportUpdateForPanel}
      onRetry={retryForPanel}
      syncCrosshairTime={syncCrosshairTime}
      syncCrosshairSource={syncCrosshairSource}
      syncVisibleRange={syncVisibleRange}
      syncTimeRequest={syncTimeRequest}
      onCrosshairMove={handleChartCrosshairMove}
      onVisibleRangeChange={handleChartVisibleRangeChange}
      onTimeSelect={handleChartTimeSelect}
      onSyncActionsReady={registerChartSyncActions}
      showDrawingToolbar={false}
      volumeVisible={paneVolumeVisible[panel]}
      onVolumeVisibleChange={(visible) => updatePaneVolumeVisible(panel, visible)}
      drawingDeleteRequest={drawingDeleteRequests[panel]}
      onDrawingToolbarStatusChange={updateDrawingToolbarStatus}
      sharedDrawingTool={sharedDrawingTool}
      onDrawingToolChange={setSharedDrawingTool}
    />
  }
  const splitPrimaryRatio = layoutRatios['two-horizontal'].rows[0]
  const setSplitPrimaryRatio = (next: number | ((current: number) => number)) => {
    setLayoutRatios((current) => {
      const value = typeof next === 'function' ? next(current['two-horizontal'].rows[0]) : next
      return { ...current, 'two-horizontal': { ...current['two-horizontal'], rows: [value, 100 - value] } }
    })
  }
  const secondaryDetailCard = detailPanel === 'secondary' ? detailCard : null
  const chartLayoutContent = <div
    ref={splitLayoutRef}
    className={`split-layout chart-layout-${chartLayoutId}`}
    style={{
      gridTemplateColumns: gridTrackTemplate(chartLayout.columnTracks, layoutRatios[chartLayoutId].columns),
      gridTemplateRows: gridTrackTemplate(chartLayout.rowTracks, layoutRatios[chartLayoutId].rows),
    }}
  >
    {chartLayout.placements.map((placement) => <div
      className={`split-pane split-pane-${placement.pane} ${activePanel === placement.pane ? 'is-active' : ''}`}
      style={{ gridColumn: placement.gridColumn, gridRow: placement.gridRow }}
      key={placement.pane}
    >
      <div className="chart-canvas-shell">
        {placement.pane === 'primary' ? primaryChartContent : renderAuxiliaryChart(placement.pane)}
        {detailPanel === placement.pane ? detailCard : null}
      </div>
    </div>)}
    {chartLayout.splitters.map((splitter) => <button
      className={`split-divider ${splitter.orientation}`}
      style={{ gridColumn: splitter.gridColumn, gridRow: splitter.gridRow }}
      type="button"
      role="separator"
      tabIndex={0}
      aria-orientation={splitter.orientation}
      aria-valuemin={10}
      aria-valuemax={90}
      aria-valuenow={Math.round(layoutRatios[chartLayoutId][splitter.axis][splitter.boundary] ?? 50)}
      aria-label="调整图表大小"
      onPointerDown={(event) => handleSplitDividerPointerDown(event, chartLayoutId, splitter.id)}
      onPointerMove={handleSplitDividerPointerMove}
      onPointerUp={handleSplitDividerPointerEnd}
      onPointerCancel={handleSplitDividerPointerEnd}
      onDoubleClick={() => setLayoutRatios((current) => ({ ...current, [chartLayoutId]: equalLayoutRatios(chartLayout) }))}
      onKeyDown={(event) => {
        const negative = splitter.orientation === 'horizontal' ? event.key === 'ArrowUp' : event.key === 'ArrowLeft'
        const positive = splitter.orientation === 'horizontal' ? event.key === 'ArrowDown' : event.key === 'ArrowRight'
        if (negative || positive) {
          event.preventDefault()
          nudgeLayoutSplitter(chartLayoutId, splitter.id, negative ? -24 : 24)
        }
        if (event.key === 'Home') {
          event.preventDefault()
          setLayoutRatios((current) => ({ ...current, [chartLayoutId]: equalLayoutRatios(chartLayout) }))
        }
      }}
      key={splitter.id}
    ><span className="split-divider-grip" aria-hidden="true" /></button>)}
  </div>

  return (
    <div className={`app-shell ${isReplay ? 'bar-replay-mode' : ''} ${drawerOpen ? 'is-drawer-open' : ''}`} data-work-mode={workMode}>
      <header className="topbar">
        <div className="top-left">
          <button ref={drawerToggleRef} className="drawer-toggle" onClick={() => setDrawerOpen((open) => !open)} aria-expanded={drawerOpen} aria-controls="trade-drawer" aria-label={drawerOpen ? '收起交易列表' : '打开交易列表'}>{drawerOpen ? '×' : '☰'}</button>
          <img className="brand-mark" src={langlangWave} alt="浪浪海浪标志" />
          <span className="brand-title">浪浪复盘</span>
        </div>
        <div className="top-actions">
          <button className={`bar-replay-entry ${isReplay ? 'active' : ''}`} onClick={() => switchWorkMode(isReplay ? 'trades' : 'replay')} aria-label={isReplay ? '退出K线回放' : '进入K线回放'} title="K线回放">K线回放</button>
          {REBATE_BENEFITS_ENABLED && <RebateBenefitsButton />}
          <a
            className="social-link"
            href="https://x.com/yzl_bloom"
            target="_blank"
            rel="noopener noreferrer"
            aria-label="打开 X 个人主页"
            title="打开 X 个人主页"
          >
            <XProfileIcon />
          </a>
          <SupportAuthorButton />
          <button className="nav-button" disabled={isReplay || !activeTrade} onClick={() => selectAdjacent(-1)} aria-label="上一笔交易">‹</button>
          <button className="nav-button" disabled={isReplay || !activeTrade} onClick={() => selectAdjacent(1)} aria-label="下一笔交易">›</button>
          {splitScreen && <span className="active-panel-indicator">{activePanel === 'primary' ? '主图控制' : '副图控制'}</span>}
          <div className="tf-switcher" role="tablist" aria-label="K线周期">
            {(isReplay ? REPLAY_TIMEFRAMES : timeframes).map((tf) => <button key={tf} className={activeTimeframe === tf ? 'active' : ''} onClick={() => selectActiveTimeframe(tf)} role="tab" aria-selected={activeTimeframe === tf}>{timeframeNames[tf]}</button>)}
          </div>
          <button
            className="goto-date-button"
            disabled={!paneTradeById[activePanel] || !historyIndex}
            onClick={openActiveGotoDate}
            aria-label="前往日期"
            title="前往日期"
          >
            <GoToDateIcon />
          </button>
          <button hidden={isReplay} disabled={!paneTradeById[activePanel]} className={`marker-toggle ${activeMarkersVisible ? 'active' : ''}`} onClick={toggleActiveMarkers} aria-pressed={activeMarkersVisible} aria-label={activeOnlyScope ? '显示全部交易标记并退出仅看此单' : activeMarkersVisible ? '切换为仅显示当前交易标记' : '显示当前图表全部交易标记'}>全标记</button>
          {!isReplay && (activePaneHasSelection || activeOnlyScope) && <button className={`view-toggle ${activeOnlyScope ? 'primary' : ''}`} onClick={() => activeOnlyScope ? exitOnlySelection(activePanel) : enterOnlySelection(activePanel)} aria-label={activeOnlyScope ? '返回全部交易' : '仅看此单'}>{activeOnlyScope ? '返回全部' : '仅看此单'}</button>}
          <button className={`split-toggle ${splitScreen || syncSettingsOpen ? 'active' : ''}`} disabled={!activeTrade} onClick={handleSplitButtonClick} aria-expanded={syncSettingsOpen} aria-pressed={splitScreen} aria-label="打开分屏布局与同步设置" title="分屏布局与同步设置">
            <span className="split-icon" aria-hidden="true"><span /><span /></span>
          </button>
          <button className="icon-button" onClick={() => setTheme(theme === 'dark' ? 'light' : 'dark')} aria-label="切换深浅主题">{theme === 'dark' ? '☀' : '◐'}</button>
          <button
            type="button"
            className="usage-guide-button"
            onClick={() => setUsageGuideOpen(true)}
            aria-label="使用教程"
            title="使用教程"
          >
            <UsageGuideIcon />
          </button>
        </div>
      </header>

      {syncSettingsOpen && splitScreen && <ChartSyncPopover replayMode={isReplay} layoutId={chartLayoutId} settings={chartSyncSettings} onToggle={toggleChartSyncSetting} onSelectLayout={selectChartLayout} onClose={() => setSyncSettingsOpen(false)} />}
      {gotoDateOpen && activeTrade && <GoToDateDialog initialTime={gotoDateInitialTime} onClose={closeGotoDate} onSubmit={isReplay ? gotoReplayDate : handleGotoDateSubmit} />}
      {usageGuideOpen && <UsageGuideDialog onClose={() => setUsageGuideOpen(false)} />}

      {drawerOpen && <button className="drawer-backdrop" aria-label="关闭交易列表" onClick={() => setDrawerOpen(false)} />}
      <aside ref={drawerRef} id="trade-drawer" className={`sidebar-drawer ${drawerOpen ? 'open' : ''}`} aria-label={isReplay ? '模拟交易面板' : '交割单列表'} aria-hidden={!drawerOpen}>
        <div className="drawer-head"><div><span className="eyebrow">REPLAY</span><select aria-label="功能模式" value={workMode} onChange={e => switchWorkMode(e.target.value as 'trades' | 'replay')}><option value="trades">浪浪交割单复盘</option><option value="replay">K线回放</option></select></div><div className="drawer-count">{isReplay ? '模拟' : fullTradesPending ? `…/${FULL_TRADE_COUNT.toLocaleString()}` : `${filteredTrades.length}/${datasetTrades.length}`}</div></div>
        {isReplay ? <><label className="replay-markers-switch"><span>交易标记</span><input type="checkbox" role="switch" aria-label="显示回放交易标记" checked={showReplayMarkers} onChange={e => setShowReplayMarkers(e.target.checked)} /></label><ReplayOrderPanel onEditStart={() => { replay.setPlaying(false); paper.cancelPreview() }} market={markets.find(m => m.symbol === paneStates[activePanel].symbol)} ready={replayReady && !replay.busy && !replay.selecting} paper={paper} onSearch={() => setSearchPanel(activePanel)} renderClosedTrade={(trade, index) => <TradeRow key={trade.id} trade={paperTradeAdapter(trade)} dataset="all" selected={selectedPaperTradeId === trade.id} onSelect={() => reviewPaperTrade(trade.symbol, trade.positionId, trade.openedAt, trade.id)} quoteAsset={trade.asset} recordLabel={`模拟 #${paper.account.closed.length - index}`} showExit={selectedPaperTradeId === trade.id} />} /></> : <>
        <div className="dataset-switch" role="tablist" aria-label="交割单数据集">
          {(['all', 'curated-5pct'] as const).map((mode) => (
            <button key={mode} role="tab" aria-selected={tradeDataset === mode} className={tradeDataset === mode ? 'active' : ''} onClick={() => switchDataset(mode)}>
              <span>{datasetLabels[mode]}</span><small>{(mode === 'all' ? FULL_TRADE_COUNT : CURATED_TRADE_COUNT).toLocaleString()}</small>
            </button>
          ))}
        </div>
        {fullTradesPending || fullTradesFailed ? (
          <div className={`trade-data-state ${fullTradesFailed ? 'error' : 'loading'}`} aria-live="polite" aria-busy={fullTradesPending}>
            <strong>{fullTradesFailed ? '全部交割单载入失败' : '正在载入全部交割单'}</strong>
            <span>{fullTradesFailed ? fullTradeDataError : '精选首屏保持轻量；完整数据仅在这里按需载入。'}</span>
            {fullTradesFailed && <button onClick={retryFullTradeData}>重试</button>}
          </div>
        ) : <>
          <div className="filters">
            <label><span>标的</span><select value={filters.symbol} onChange={(event) => updateFilters({ symbol: event.target.value })}><option value="all">全部</option>{symbols.map((symbol) => <option key={symbol} value={symbol}>{symbol}</option>)}</select></label>
            <div className="filter-row">
              <label><span>方向</span><select value={filters.side} onChange={(event) => updateFilters({ side: event.target.value as TradeFilters['side'] })}><option value="all">多空</option><option value="多">只看多</option><option value="空">只看空</option></select></label>
              <label><span>年份</span><select value={filters.year} onChange={(event) => updateFilters({ year: event.target.value })}><option value="all">全部</option>{years.map((year) => <option key={year} value={year}>{year}</option>)}</select></label>
            </div>
            <label><span>行情</span><select value={filters.status} onChange={(event) => updateFilters({ status: event.target.value as TradeFilters['status'] })}><option value="all">全部</option><option value="available">可绘制</option><option value="unavailable">行情不可用</option></select></label>
            <button className="reset-button" onClick={resetFilters}>重置筛选</button>
          </div>
          <VirtualTradeList trades={filteredTrades} activeKey={sidebarActiveKey} dataset={tradeDataset} onSelect={selectSidebarTrade} onReset={resetFilters} />
        </>}
        </>}
      </aside>
      {searchPanel && <ReplaySymbolSearch markets={markets} onSelect={symbol => selectReplaySymbol(searchPanel, symbol)} onClose={() => setSearchPanel(null)} />}

      <main className="replay-main">
        <section className="chart-card">
          {chartLayoutContent}
          {isReplay && historyStart && <div className="replay-history-start" role="status">历史起点 · {historyStart.symbol} · {new Date(historyStart.time * 1000).toLocaleString('zh-CN', { hour12: false })}</div>}
          {isReplay && (catalogError || replay.error) && <div className="bar-replay-error" role="alert">{catalogError || replay.error}{catalogError && <button onClick={() => setCatalogRetry(n => n + 1)}>重试合约列表</button>}</div>}

        </section>
        {isReplay && <ReplayAnalysisPanel paper={paper} cutoff={replay.cutoff} activeSymbol={paneStates[activePanel].symbol} onReview={trade => reviewPaperTrade(trade.symbol, trade.id, trade.entryTime)} replayControls={<BarReplayControls replay={replay} ready={replayReady && !replay.selecting} steps={replaySteps} />} />}
      </main>
    </div>
  )
}

const TRADE_ROW_HEIGHT = 116

function VirtualTradeList({
  trades,
  activeKey,
  dataset,
  onSelect,
  onReset,
}: {
  trades: MvpTrade[]
  activeKey: TradeKey | null
  dataset: TradeDataset
  onSelect: (key: TradeKey) => void
  onReset: () => void
}) {
  const listRef = useRef<HTMLDivElement>(null)
  const [viewport, setViewport] = useState({ scrollTop: 0, height: 600 })
  const windowed = virtualWindow(trades.length, viewport.scrollTop, viewport.height, TRADE_ROW_HEIGHT)
  const visible = trades.slice(windowed.start, windowed.end)

  useEffect(() => {
    const list = listRef.current
    if (!list) return
    const observer = new ResizeObserver(() => setViewport((current) => ({ ...current, height: list.clientHeight })))
    observer.observe(list)
    setViewport((current) => ({ ...current, height: list.clientHeight }))
    return () => observer.disconnect()
  }, [])

  useEffect(() => {
    const list = listRef.current
    const index = trades.findIndex((trade) => trade.canonicalKey === activeKey)
    if (!list || index < 0) return
    const nextTop = scrollTopForIndex(list.scrollTop, list.clientHeight, index, TRADE_ROW_HEIGHT)
    if (nextTop !== list.scrollTop) {
      list.scrollTop = nextTop
      setViewport({ scrollTop: nextTop, height: list.clientHeight })
    }
  }, [activeKey, trades])

  return (
    <div
      ref={listRef}
      className="trade-list"
      aria-label="交易列表"
      data-rendered-trade-count={visible.length}
      onScroll={(event) => setViewport({ scrollTop: event.currentTarget.scrollTop, height: event.currentTarget.clientHeight })}
    >
      {trades.length ? (
        <div style={{ paddingTop: windowed.paddingTop, paddingBottom: windowed.paddingBottom }}>
          {visible.map((trade) => <TradeRow key={trade.canonicalKey} trade={trade} dataset={dataset} selected={trade.canonicalKey === activeKey} onSelect={() => onSelect(trade.canonicalKey)} />)}
        </div>
      ) : <div className="list-empty">没有符合条件的交易<br /><button onClick={onReset}>清除筛选</button></div>}
    </div>
  )
}

function TradeRow({ trade, dataset, selected, onSelect, quoteAsset = 'USDT', recordLabel, showExit = false }: { trade: TradeRowData; dataset: TradeDataset; selected: boolean; onSelect: () => void; quoteAsset?: string; recordLabel?: string; showExit?: boolean }) {
  return (
    <button className={`trade-row ${selected ? 'selected' : ''}`} data-trade-key={trade.canonicalKey} data-trade-source={recordLabel ? 'paper' : 'history'} onClick={onSelect} aria-current={selected ? 'true' : undefined}>
      <div className="row-head"><span className={`side-badge ${trade.side === '多' ? 'long' : 'short'}`}>{trade.side}</span><span className="row-symbol">{trade.baseSymbol}{quoteAsset}</span><span className="row-leverage">{trade.leverage}x</span><span className={`row-pnl ${trade.pnlUsdt < 0 ? 'loss' : ''}`}>{formatSignedUsd(trade.pnlUsdt)} <small>{quoteAsset}</small></span><span className="trade-id">{recordLabel ?? displayTradeId(trade, dataset)}</span></div>
      <div className="row-date"><span>{formatSidebarDate(trade.entryTime)}</span><span className="row-return">{formatPercent(trade.leveragedReturn)}</span></div>
      <div className="row-prices"><span>进场均价 <b>{formatPrice(trade.entryPrice)}</b></span><span className="price-arrow">→</span><span>离场均价 <b>{formatPrice(trade.exitPrice)}</b></span></div>
      <div className="row-meta"><span>总手续费 <b>{formatUsd(trade.feeUsd === null ? null : Math.abs(trade.feeUsd), 4)}</b></span><span>最大持仓 <b>{formatUsd(trade.maxPositionValueUsd, 2)} {quoteAsset}</b></span>{trade.marketStatus === 'unavailable' && <span className="unavailable-text">行情不可用</span>}</div>
      {showExit && <><div className="row-date"><span>平仓 {formatSidebarDate(trade.exitTime)}</span></div><div className="row-meta"><span>保证金 <b>{formatUsd(trade.maxMarginUsd)} {quoteAsset}</b></span>{trade.feeUsd === null && <span>手续费未计入模拟</span>}</div></>}
    </button>
  )
}

function TradeDetailCard({
  selection,
  trades,
  dataset,
  onClose,
  onOnly,
  onSelectTrade,
}: {
  selection: DetailSelection
  trades: MvpTrade[]
  dataset: TradeDataset
  onClose: () => void
  onOnly: () => void
  onSelectTrade: (key: TradeKey) => void
}) {
  if (!trades.length) return null
  const isGroup = selection.kind === 'group'
  const totalPnl = trades.reduce((total, trade) => total + trade.pnlUsdt, 0)
  const primary = trades[0]
  const direction = markerActionLabel(markerAction({ kind: 'entry', side: primary.side }))

  return (
    <aside className="trade-detail-card" data-detail-kind={isGroup ? 'group' : 'trade'} role="dialog" aria-label={isGroup ? '交易组详情' : '交易详情'}>
      <div className="detail-card-head">
        <div className={`detail-profit ${totalPnl < 0 ? 'loss' : 'gain'}`}>
          <span>净盈亏</span><strong>{formatSignedUsd(totalPnl)}</strong>
        </div>
        <span className="detail-count">{trades.length} 笔</span>
        <button className="detail-only" onClick={onOnly} title="仅看此单" aria-label="仅看此单">↗</button>
        <button className="detail-close" onClick={onClose} title="关闭详情" aria-label="关闭详情">×</button>
      </div>
      {isGroup ? (
        <>
          <div className="detail-group-heading"><strong>交易组</strong><span>同一根K线 · 按真实交易顺序</span></div>
          <div className="detail-list" role="list" aria-label="交易组内交易列表">
            {trades.map((trade) => (
              <button key={trade.canonicalKey} className="detail-trade-row" onClick={() => onSelectTrade(trade.canonicalKey)} role="listitem">
                <span className="detail-row-main"><strong>{displayTradeId(trade, dataset)}</strong><small>{trade.baseSymbol}USDT · {trade.side === '多' ? '多' : '空'} · {formatDuration(trade.durationMinutes)}</small></span>
                <span className={`detail-row-pnl ${trade.pnlUsdt < 0 ? 'loss' : 'gain'}`}>{formatSignedUsd(trade.pnlUsdt)}</span>
              </button>
            ))}
          </div>
        </>
      ) : (
        <>
          <div className="detail-single-heading"><strong>{displayTradeId(primary, dataset)}</strong><span>{direction} · {primary.baseSymbol}USDT</span></div>
          <div className="detail-grid">
            <div className="detail-field"><span>开仓时间</span><strong>{formatSidebarDate(primary.entryTime)}</strong></div>
            <div className="detail-field"><span>平仓时间</span><strong>{primary.exitTime ? formatSidebarDate(primary.exitTime) : '—'}</strong></div>
            <div className="detail-field"><span>开仓价格</span><strong>{formatPrice(primary.entryPrice)}</strong></div>
            <div className="detail-field"><span>平仓价格</span><strong>{formatPrice(primary.exitPrice)}</strong></div>
            <div className="detail-field"><span>收益率</span><strong>{formatPercent(primary.leveragedReturn)}</strong></div>
            <div className="detail-field"><span>持仓时间</span><strong>{formatDuration(primary.durationMinutes)}</strong></div>
            <div className="detail-field"><span>手续费</span><strong>{formatUsd(primary.feeUsd === null ? null : Math.abs(primary.feeUsd), 4)}</strong></div>
            <div className="detail-field"><span>最大持仓</span><strong>{primary.maxPositionValueUsd === null ? '—' : `${formatUsd(primary.maxPositionValueUsd, 2)} USDT`}</strong></div>
          </div>
        </>
      )}
    </aside>
  )
}

export default App
