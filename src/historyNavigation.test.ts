import { describe, expect, it } from 'vitest'
import {
  buildMarkerTargets,
  chartTradesForSymbol,
  chooseAdjacentDirection,
  chunkForTime,
  computeJumpMarkerLayout,
  computeJumpMarkerTop,
  containingCandleIndex,
  drawingTimeBracket,
  adjustedPriceScaleRange,
  failedChunkMessage,
  formatChartTime,
  formatJumpMarkerDateTime,
  formatSidebarDate,
  hasUnloadedHistoryEdge,
  historyFrameDateError,
  initialChunkIndexes,
  initialVisibleLogicalRange,
  landedMarkerTradeCount,
  lowerBound,
  nearestCandleIndex,
  parseGotoDateTime,
  preferredTradeIdForSymbol,
  prioritizedAdjacentChunkIndexes,
  reconciledTradeId,
  resolvedHistoryDatasetStatus,
  trimResidentChunkIndexes,
  visibleRangeCenterIsWithinCandles,
} from './App'
import type { Time } from 'lightweight-charts'
import type { Candle, HistoryFrame, MvpTrade } from './types'

const candles: Candle[] = [
  { time: 100, open: 1, high: 2, low: 1, close: 2, volume: 1 },
  { time: 160, open: 2, high: 3, low: 2, close: 3, volume: 1 },
  { time: 280, open: 3, high: 4, low: 3, close: 4, volume: 1 },
]

describe('progressive history navigation helpers', () => {
  it('narrows the price range on wheel-up and widens it on wheel-down', () => {
    const range = { from: 100, to: 200 }
    const zoomedIn = adjustedPriceScaleRange(range, -1)
    const zoomedOut = adjustedPriceScaleRange(range, 1)
    expect(zoomedIn.to - zoomedIn.from).toBeCloseTo(84)
    expect(zoomedOut.to - zoomedOut.from).toBeCloseTo(119)
    expect(zoomedIn.from + zoomedIn.to).toBeCloseTo(300)
    expect(zoomedOut.from + zoomedOut.to).toBeCloseTo(300)
  })

  it('uses logarithmic insertion semantics without snapping across a real gap', () => {
    expect(lowerBound(candles, 160)).toBe(1)
    expect(lowerBound(candles, 200)).toBe(2)
    expect(containingCandleIndex(candles, 170, 60, false)).toBe(1)
    expect(containingCandleIndex(candles, 230, 60, false)).toBe(-1)
  })

  it('maps an in-between drawing timestamp using real candle times', () => {
    expect(drawingTimeBracket(candles, 220)).toEqual({ from: 1, to: 2, ratio: 0.5 })
    expect(drawingTimeBracket(candles, 160)).toEqual({ from: 1, to: 1, ratio: 0 })
    expect(drawingTimeBracket(candles, 90)).toBeNull()
  })

  it('maps an event into an overview bucket only inside its declared source range', () => {
    const overview: Candle[] = [
      { time: 100, fromTime: 100, toTime: 220, inputCount: 3, open: 1, high: 4, low: 1, close: 3, volume: 3 },
      { time: 400, fromTime: 400, toTime: 460, inputCount: 2, open: 3, high: 5, low: 3, close: 5, volume: 2 },
    ]
    expect(containingCandleIndex(overview, 180, 60, true)).toBe(0)
    expect(containingCandleIndex(overview, 320, 60, true)).toBe(-1)
  })

  it('finds the requested precise chunk and clamps only for navigation', () => {
    const frame: HistoryFrame = {
      file: null,
      count: 6,
      chunks: [
        { index: 0, file: '/0.json', count: 3, start: '1970-01-01T00:01:40Z', end: '1970-01-01T00:03:40Z', byteLength: 1, sha256: 'a' },
        { index: 1, file: '/1.json', count: 3, start: '1970-01-01T00:06:40Z', end: '1970-01-01T00:08:40Z', byteLength: 1, sha256: 'b' },
      ],
    }
    expect(chunkForTime(frame, 120)).toBe(0)
    expect(chunkForTime(frame, 430)).toBe(1)
    expect(chunkForTime(frame, 10_000)).toBe(1)
  })

  it('detects only a real unloaded chunk beyond the resident edge', () => {
    const frame: HistoryFrame = {
      file: null,
      count: 6,
      chunks: [
        { index: 0, file: '/0.json', count: 3, start: '1970-01-01T00:01:40Z', end: '1970-01-01T00:03:40Z', byteLength: 1, sha256: 'a' },
        { index: 1, file: '/1.json', count: 3, start: '1970-01-01T00:06:40Z', end: '1970-01-01T00:08:40Z', byteLength: 1, sha256: 'b' },
      ],
    }
    const firstResident = { candles: [{ ...candles[0], time: 120 }], frame }
    const lastResident = { candles: [{ ...candles[0], time: 430 }], frame }
    expect(hasUnloadedHistoryEdge(firstResident, 'older')).toBe(false)
    expect(hasUnloadedHistoryEdge(firstResident, 'newer')).toBe(true)
    expect(hasUnloadedHistoryEdge(lastResident, 'older')).toBe(true)
    expect(hasUnloadedHistoryEdge(lastResident, 'newer')).toBe(false)
  })

  it('rejects dates outside the real frame and declared no-data gaps', () => {
    const frame: HistoryFrame = {
      file: null,
      count: 10,
      intervalSeconds: 60,
      chunks: [
        { index: 0, file: '/0.json', count: 10, start: '1970-01-01T00:01:40Z', end: '1970-01-01T00:10:40Z', byteLength: 1, sha256: 'a' },
      ],
      gaps: [{ from: 300, to: 359, missingBars: 1 }],
    }
    expect(historyFrameDateError(frame, '1m', 90)).toBe('该日期暂无行情数据')
    expect(historyFrameDateError(frame, '1m', 330)).toBe('该日期暂无行情数据')
    expect(historyFrameDateError(frame, '1m', 360)).toBeNull()
  })

  it('includes the chunks containing the focus candle and both trade event times', () => {
    const frame: HistoryFrame = {
      file: null,
      count: 9,
      chunks: [
        { index: 0, file: '/0.json', count: 3, start: '1970-01-01T00:01:40Z', end: '1970-01-01T00:03:40Z', byteLength: 1, sha256: 'a' },
        { index: 1, file: '/1.json', count: 3, start: '1970-01-01T00:06:40Z', end: '1970-01-01T00:08:40Z', byteLength: 1, sha256: 'b' },
        { index: 2, file: '/2.json', count: 3, start: '1970-01-01T00:11:40Z', end: '1970-01-01T00:13:40Z', byteLength: 1, sha256: 'c' },
      ],
    }
    expect(initialChunkIndexes(frame, 130, ['1970-01-01 08:07:00', '1970-01-01 08:12:00'])).toEqual([0, 1, 2])
    expect(initialChunkIndexes(frame, 130, [null, null])).toEqual([0])
  })

  it('renders complete Chinese calendar dates instead of ambiguous dotted labels', () => {
    const timestamp = Date.UTC(2022, 4, 27, 11, 27) / 1000
    expect(formatChartTime(timestamp as Time)).toBe('2022年05月27日 19:27')
    expect(formatSidebarDate('2022-05-27 19:27:31')).toBe('2022年05月27日 19:27:31')
  })

  it('formats the jump marker in the market timezone with a stable weekday and 24-hour time', () => {
    const timestamp = parseGotoDateTime('2026-08-20', '00:00')
    expect(timestamp).toBe(1787155200)
    expect(formatJumpMarkerDateTime(timestamp ?? NaN)).toEqual({ date: '周四 2026-08-20', time: '00:00' })
  })

  it('keeps the final nearest candle time as the marker anchor and clamps only the label body', () => {
    const requestedTime = 190
    const resolvedTime = candles[nearestCandleIndex(candles, requestedTime)].time
    expect(resolvedTime).toBe(160)
    expect(computeJumpMarkerLayout(4, 600, 150)).toEqual({ anchorX: 4, labelLeft: 6 })
    expect(computeJumpMarkerLayout(300, 600, 150)).toEqual({ anchorX: 300, labelLeft: 225 })
    expect(computeJumpMarkerLayout(596, 600, 150)).toEqual({ anchorX: 596, labelLeft: 444 })
    expect(computeJumpMarkerLayout(-1, 600, 150)).toBeNull()
    expect(computeJumpMarkerLayout(601, 600, 150)).toBeNull()
    expect(computeJumpMarkerTop(300, 50)).toBe(243)
    expect(computeJumpMarkerTop(20, 50)).toBe(8)
    expect(computeJumpMarkerTop(Number.NaN, 50)).toBeNull()
  })

  it('keeps the seven resident chunks contiguous across alternating edge loads', () => {
    const older = trimResidentChunkIndexes([9, 10, 11, 12, 13, 14, 15, 16], 'older')
    expect(older).toEqual([9, 10, 11, 12, 13, 14, 15])
    expect(trimResidentChunkIndexes([...older, 16], 'newer')).toEqual([10, 11, 12, 13, 14, 15, 16])
  })

  it('retries failed chunks inside the resident range before extending an edge', () => {
    expect(prioritizedAdjacentChunkIndexes([4, 6, 7], [5], 'newer', 12)).toEqual([5])
    expect(prioritizedAdjacentChunkIndexes([4, 6, 7], [5], 'older', 12)).toEqual([5])
  })

  it('uses the requested edge after internal failures are recovered', () => {
    expect(prioritizedAdjacentChunkIndexes([4, 5, 6], [], 'older', 12)).toEqual([3])
    expect(prioritizedAdjacentChunkIndexes([4, 5, 6], [], 'newer', 12)).toEqual([7])
  })

  it('prioritizes bounded failed indexes when the initial window loaded nothing', () => {
    expect(prioritizedAdjacentChunkIndexes([], [7, -1, 2, 5, 13], 'newer', 12)).toEqual([2, 5, 7])
  })

  it('retains unresolved chunk errors until that specific chunk succeeds', () => {
    const failures = new Map([[4, 'HTTP 500'], [6, '根数不一致']])
    expect(failedChunkMessage(failures, true)).toContain('分块 4：HTTP 500')
    expect(failedChunkMessage(failures, true)).toContain('分块 6：根数不一致')
    failures.delete(4)
    expect(failedChunkMessage(failures, false)).not.toContain('分块 4')
    expect(failedChunkMessage(failures, false)).toContain('分块 6')
    failures.delete(6)
    expect(failedChunkMessage(failures, false)).toBeNull()
  })

  it('keeps a real overview visible when the exact chunk fails', () => {
    expect(resolvedHistoryDatasetStatus([], candles)).toBe('ready')
    expect(resolvedHistoryDatasetStatus(candles, null)).toBe('ready')
    expect(resolvedHistoryDatasetStatus([], null)).toBe('error')
  })

  it('prefetches only the closest edge when both edges are near', () => {
    expect(chooseAdjacentDirection(20, 30)).toBe('older')
    expect(chooseAdjacentDirection(40, 10)).toBe('newer')
    expect(chooseAdjacentDirection(4_000, 5_000)).toBeNull()
  })

  it('leaves a small logical gap before the first resident candle on initial focus', () => {
    expect(initialVisibleLogicalRange(1_000, 0, 360)).toEqual({ from: -32, to: 360 })
    expect(initialVisibleLogicalRange(1_000, 500, 360)).toEqual({ from: 140, to: 860 })
  })

  it('does not preserve an overview viewport after an exact chunk replaces it', () => {
    expect(visibleRangeCenterIsWithinCandles({ from: 140 as Time, to: 180 as Time }, candles, 60)).toBe(true)
    expect(visibleRangeCenterIsWithinCandles({ from: 1_000 as Time, to: 1_100 as Time }, candles, 60)).toBe(false)
    expect(visibleRangeCenterIsWithinCandles(null, candles, 60)).toBe(false)
  })

  it('prefers a drawable trade when changing symbols', () => {
    const trades = [
      { id: 1, baseSymbol: 'AAA', marketStatus: 'unavailable' as const },
      { id: 2, baseSymbol: 'AAA', marketStatus: 'available' as const },
      { id: 3, baseSymbol: 'BBB', marketStatus: 'unavailable' as const },
    ]
    expect(preferredTradeIdForSymbol(trades, 'AAA')).toBe(2)
    expect(preferredTradeIdForSymbol(trades, 'BBB')).toBe(3)
    expect(preferredTradeIdForSymbol(trades, 'CCC')).toBeNull()
  })

  it('selects the first visible trade only when a filter excludes the active one', () => {
    expect(reconciledTradeId(2, [{ id: 2 }, { id: 3 }])).toBe(2)
    expect(reconciledTradeId(2, [{ id: 4 }, { id: 5 }])).toBe(4)
    expect(reconciledTradeId(2, [])).toBeNull()
  })

  it('uses only the current filtered trades for the active chart symbol', () => {
    const alreadyFiltered = [
      { id: 1, baseSymbol: 'BTC' },
      { id: 3, baseSymbol: 'ETH' },
      { id: 4, baseSymbol: 'BTC' },
    ] as unknown as MvpTrade[]
    expect(chartTradesForSymbol(alreadyFiltered, 'BTC').map((trade) => trade.id)).toEqual([1, 4])
  })

  it('counts only trades whose markers actually land in the loaded candle range', () => {
    const relationship = (id: number) => ({
      trade_id: id,
      relationship: 'ordinary_neighbor' as const,
      chain_number: null,
      entry_label: '多',
      exit_label: '平',
      paired_trade_id: id,
      click_target_id: id,
      market_status: 'available' as const,
      candle_relationship: 'available' as const,
    })
    const trades = [
      {
        canonicalKey: 'full:1',
        sourceRowId: 1,
        curated5PctId: 1,
        id: 1,
        baseSymbol: 'BTC',
        marketStatus: 'available',
        entryTime: '1970-01-01 08:01:50',
        exitTime: '1970-01-01 08:02:50',
        side: '多',
        relationship: relationship(1),
      },
      {
        canonicalKey: 'full:2',
        sourceRowId: 2,
        curated5PctId: 2,
        id: 2,
        baseSymbol: 'BTC',
        marketStatus: 'available',
        entryTime: '1970-01-01 09:00:00',
        exitTime: '1970-01-01 09:01:00',
        side: '空',
        relationship: relationship(2),
      },
      {
        canonicalKey: 'full:3',
        sourceRowId: 3,
        curated5PctId: 3,
        id: 3,
        baseSymbol: 'BTC',
        marketStatus: 'unavailable',
        entryTime: '1970-01-01 08:01:50',
        exitTime: '1970-01-01 08:02:50',
        side: '多',
        relationship: { ...relationship(3), market_status: 'unavailable', candle_relationship: null },
      },
    ] as unknown as MvpTrade[]

    const targets = buildMarkerTargets(trades, candles, 60, false)
    expect(targets.map((target) => `${target.tradeKey}:${target.kind}`)).toEqual(['full:1:entry', 'full:1:exit'])
    expect(targets.map((target) => target.eventTime)).toEqual(['1970-01-01 08:01:50', '1970-01-01 08:02:50'])
    expect(landedMarkerTradeCount(targets)).toBe(1)
  })
})
