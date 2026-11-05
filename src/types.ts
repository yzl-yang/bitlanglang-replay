export type Side = '多' | '空'
export type MarketStatus = 'available' | 'unavailable'
export type Timeframe = '1m' | '5m' | '15m' | '1h' | '4h' | '12h' | '1d'
export type TradeKey = `full:${number}`
export type TradeDataset = 'all' | 'curated-5pct'

export interface Candle {
  time: number
  open: number
  high: number
  low: number
  close: number
  volume: number
  fromTime?: number
  toTime?: number
  inputCount?: number
  /** Exclusive end of the last known minute when Bar Replay is enabled. */
  replaySourceEnd?: number
  replayComplete?: boolean
}

export interface Relationship {
  trade_id: number
  relationship: 'ordinary_neighbor' | 'scale_in_chain'
  chain_number: number | null
  entry_label: string
  exit_label: string
  paired_trade_id: number
  click_target_id: number
  market_status: MarketStatus
  candle_relationship: 'available' | null
}

export interface MvpTrade {
  /** Stable identity shared by every dataset, URL and chart marker. */
  canonicalKey: TradeKey
  /** Row id from the full, time-sorted worksheet. */
  id: number
  sourceRowId: number
  sourceSheetRow?: number
  chronologicalIndex?: number
  /** Display order in the hand-curated 5% set; null means it is not a member. */
  curated5PctId: number | null
  symbol: string
  baseSymbol: string
  side: Side
  leverage: number
  entryPrice: number
  exitPrice: number
  leveragedReturn: number
  pnlUsdt: number
  feeUsd: number | null
  turnoverUsd: number | null
  maxPositionQuantity: number | null
  maxPositionValueUsd: number | null
  maxMarginUsd: number | null
  entryTime: string
  exitTime: string | null
  durationMinutes: number | null
  actualMove: number
  qualityFlags: string[]
  marketStatus: MarketStatus
  marketSource: string | null
  marketSymbol: string | null
  screenTag?: string
  relationship: Relationship
  curatedRelationship?: Relationship | null
  sourceNote?: string | null
  note?: string | null
  referenceTime?: string | null
  referenceMonth?: string | null
  rawEntryTime?: string | number
  rawExitTime?: string | number
  dataScopeStatus?: 'curated_history_validated' | 'not_assessed'
  marketStatusReason?: string | null
  candles?: Partial<Record<Timeframe, Candle[]>>
}

export interface MvpData {
  version: string
  filters?: string[]
  tradeIds: number[]
  symbols?: string[]
  symbolHistory?: Record<string, { start: string; end: string }>
  trades: MvpTrade[]
}

export interface FullTradeData {
  version: string
  tradeCount?: number
  curated5PctCount?: number
  tradeIds?: number[]
  filters?: string[]
  source?: Record<string, unknown>
  datasetManifest?: Record<string, unknown>
  trades: MvpTrade[]
}

export interface HistoryFrame {
  provider?: { kind: 'binance-usdm'; symbol: string }
  status?: MarketStatus
  file: string | null
  legacyFile?: string
  count: number
  start?: string
  end?: string
  requestedStart?: string
  source?: string
  marketSymbol?: string
  storageVersion?: number
  intervalSeconds?: number
  chunkSize?: number
  priceFactor?: number
  chunks?: HistoryChunk[]
  overview?: HistoryOverview
  gaps?: Array<{ from: number; to: number; missingBars: number }>
  remainingGaps?: number
  leadingGap?: boolean
  trailingGap?: boolean
}

export interface HistoryChunk {
  index: number
  file: string
  count: number
  start: string
  end: string
  byteLength: number
  sha256: string
}

export interface HistoryOverview {
  file: string
  count: number
  exact: boolean
  sourceTimeframe: Timeframe
  aggregation: 'contiguous-ohlcv-v1'
  maxInputBars: number
  start: string
  end: string
  byteLength: number
  sha256: string
}

export interface HistorySymbol {
  source: string
  marketSymbol: string
  requestedStart: string
  requestedEnd: string
  listingTime: string | null
  timeframes: Partial<Record<Timeframe, HistoryFrame>>
  errors: Array<{ timeframe: string; start: number; end: number; url: string; error: string }>
}

export interface HistoryIndex {
  version: string
  generatedAt?: string
  symbolCount?: number
  timeframes: string[]
  symbols: Record<string, HistorySymbol>
}
