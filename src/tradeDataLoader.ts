import curatedSource from './data/trades-150.json'
import type { FullTradeData, MvpTrade } from './types'

// Kept literal so the 26 KB audit manifest is not bundled into the first
// screen. fullDataset.test.ts binds these values to the source manifest.
export const FULL_TRADE_COUNT = 4_808
export const CURATED_TRADE_COUNT = 150

// A static URL dependency makes Vite emit the large JSON as a separate asset.
// It is not parsed or embedded in the application's initial JavaScript chunk.
export const FULL_TRADES_ASSET_URL = new URL('./data/trades-all.assessed.json', import.meta.url).href

const curatedFullSourceRowIds = [
  34, 44, 47, 62, 70, 71, 84, 89, 104, 192, 280, 287, 317, 348, 362,
  481, 662, 718, 866, 874, 1026, 1179, 1281, 1468, 1470, 1471, 1481, 1491, 1510, 1524,
  1528, 1540, 1627, 1659, 1894, 2051, 2118, 2139, 2187, 2227, 2242, 2314, 2317, 2333, 2341,
  2408, 2492, 2551, 2624, 2636, 2681, 2682, 2684, 2700, 2705, 2722, 2727, 2759, 2801, 2803,
  2819, 2865, 2877, 2936, 2944, 2990, 3014, 3068, 3070, 3074, 3081, 3097, 3103, 3117, 3118,
  3127, 3141, 3161, 3174, 3188, 3198, 3228, 3237, 3359, 3390, 3489, 3490, 3491, 3494, 3564,
  3565, 3676, 3682, 3696, 3697, 3706, 3709, 3716, 3740, 3742, 3744, 3755, 3758, 3765, 3783,
  3792, 3799, 3831, 3850, 3865, 3874, 3884, 3894, 3911, 3912, 3928, 3937, 3955, 4018, 4020,
  4021, 4047, 4053, 4089, 4168, 4172, 4250, 4262, 4264, 4269, 4328, 4430, 4516, 4525, 4558,
  4569, 4651, 4694, 4707, 4712, 4736, 4739, 4751, 4774, 4775, 4784, 4786, 4796, 4799, 4800,
] as const

interface CountedTradeData extends FullTradeData {
  tradeCount: number
  curated5PctCount: number
}

export interface FullTradeDataContract {
  tradeCount: number
  curated5PctCount: number
}

const productionContract: FullTradeDataContract = {
  tradeCount: FULL_TRADE_COUNT,
  curated5PctCount: CURATED_TRADE_COUNT,
}

function createCuratedTradeData(): CountedTradeData {
  const source = curatedSource as unknown as FullTradeData
  if (source.trades.length !== curatedFullSourceRowIds.length || source.trades.length !== CURATED_TRADE_COUNT) {
    throw new Error('精选交割单与完整数据映射数量不一致')
  }
  const trades = source.trades.map((trade, index) => {
    const sourceRowId = curatedFullSourceRowIds[index]
    const curated5PctId = index + 1
    return {
      ...trade,
      id: sourceRowId,
      sourceRowId,
      canonicalKey: `full:${sourceRowId}`,
      curated5PctId,
      curatedRelationship: trade.relationship,
    } as MvpTrade
  })
  return {
    version: 'trades-curated-bootstrap-v1',
    tradeCount: FULL_TRADE_COUNT,
    curated5PctCount: CURATED_TRADE_COUNT,
    filters: source.filters,
    tradeIds: trades.map((trade) => trade.sourceRowId),
    trades,
  }
}

/** Small synchronous bootstrap used by the default 5% view. */
export const curatedTradeData = createCuratedTradeData()

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

export function parseFullTradeData(
  value: unknown,
  expected: FullTradeDataContract = productionContract,
): CountedTradeData {
  if (!isObject(value) || value.version !== 'trades-all-v1' || !Array.isArray(value.trades)) {
    throw new Error('完整交割单格式无效')
  }
  if (
    value.tradeCount !== expected.tradeCount
    || value.curated5PctCount !== expected.curated5PctCount
    || value.trades.length !== expected.tradeCount
  ) {
    throw new Error('完整交割单数量与运行时合同不一致')
  }

  const canonicalKeys = new Set<string>()
  const curatedIds = new Set<number>()
  for (const rawTrade of value.trades) {
    if (!isObject(rawTrade)) throw new Error('完整交割单包含无效记录')
    const sourceRowId = rawTrade.sourceRowId
    const canonicalKey = rawTrade.canonicalKey
    if (
      !Number.isInteger(sourceRowId)
      || Number(sourceRowId) < 1
      || canonicalKey !== `full:${sourceRowId}`
      || canonicalKeys.has(String(canonicalKey))
    ) {
      throw new Error('完整交割单 canonicalKey/sourceRowId 合同无效')
    }
    canonicalKeys.add(String(canonicalKey))
    const curatedId = rawTrade.curated5PctId
    if (curatedId !== null) {
      if (!Number.isInteger(curatedId) || Number(curatedId) < 1 || curatedIds.has(Number(curatedId))) {
        throw new Error('完整交割单精选映射无效')
      }
      curatedIds.add(Number(curatedId))
    }
  }
  if (curatedIds.size !== expected.curated5PctCount) throw new Error('完整交割单精选映射数量不一致')
  return value as unknown as CountedTradeData
}

type JsonResponse = Pick<Response, 'ok' | 'status' | 'json'>
export type TradeDataFetch = (input: RequestInfo | URL, init?: RequestInit) => Promise<JsonResponse>

export async function loadFullTradeData({
  signal,
  fetchImpl = fetch,
  url = FULL_TRADES_ASSET_URL,
  expected = productionContract,
}: {
  signal?: AbortSignal
  fetchImpl?: TradeDataFetch
  url?: string
  expected?: FullTradeDataContract
} = {}): Promise<CountedTradeData> {
  const response = await fetchImpl(url, { signal, cache: 'force-cache', credentials: 'same-origin' })
  if (!response.ok) throw new Error(`完整交割单请求失败（HTTP ${response.status}）`)
  return parseFullTradeData(await response.json(), expected)
}

export function isAbortError(error: unknown) {
  return isObject(error) && error.name === 'AbortError'
}

export interface LatestTradeDataTicket {
  signal: AbortSignal
  isCurrent: () => boolean
}

/** Abort the previous request and make late resolutions observably stale. */
export function createLatestTradeDataRequest() {
  let generation = 0
  let controller: AbortController | null = null
  return {
    start(): LatestTradeDataTicket {
      controller?.abort()
      const localController = new AbortController()
      const localGeneration = ++generation
      controller = localController
      return {
        signal: localController.signal,
        isCurrent: () => generation === localGeneration && !localController.signal.aborted,
      }
    },
    cancel() {
      generation += 1
      controller?.abort()
      controller = null
    },
  }
}

export type FullTradeDataLoadState =
  | { status: 'idle'; data: null; error: null }
  | { status: 'loading'; data: null; error: null }
  | { status: 'ready'; data: CountedTradeData; error: null }
  | { status: 'error'; data: null; error: string }

/**
 * Stateful one-shot loader shared by UI attempts. Successful data stays in
 * memory across dataset switches; leaving the full view only aborts an active
 * request. Request generations stop late promises from overwriting a retry.
 */
export function createFullTradeDataStore(
  load: (signal: AbortSignal) => Promise<CountedTradeData> = (signal) => loadFullTradeData({ signal }),
) {
  let state: FullTradeDataLoadState = { status: 'idle', data: null, error: null }
  const latest = createLatestTradeDataRequest()
  const listeners = new Set<(value: FullTradeDataLoadState) => void>()
  const publish = (next: FullTradeDataLoadState) => {
    state = next
    listeners.forEach((listener) => listener(state))
  }
  return {
    getState: () => state,
    subscribe(listener: (value: FullTradeDataLoadState) => void) {
      listeners.add(listener)
      return () => listeners.delete(listener)
    },
    load() {
      if (state.status === 'ready') return Promise.resolve(state.data)
      const ticket = latest.start()
      publish({ status: 'loading', data: null, error: null })
      return load(ticket.signal).then(
        (data) => {
          if (ticket.isCurrent()) publish({ status: 'ready', data, error: null })
          return data
        },
        (error: unknown) => {
          if (ticket.isCurrent() && !isAbortError(error)) {
            publish({
              status: 'error',
              data: null,
              error: error instanceof Error ? error.message : '完整交割单载入失败',
            })
          }
          throw error
        },
      )
    },
    cancel() {
      latest.cancel()
      if (state.status === 'loading') publish({ status: 'idle', data: null, error: null })
    },
  }
}
