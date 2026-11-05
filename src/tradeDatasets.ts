import type { MvpTrade, TradeDataset, TradeKey } from './types'

export const datasetLabels: Record<TradeDataset, string> = {
  all: '全部交割单',
  'curated-5pct': '5%波动以上精选',
}

export interface TradeFilters {
  symbol: string
  side: 'all' | MvpTrade['side']
  year: string
  status: 'all' | MvpTrade['marketStatus']
}

export const emptyTradeFilters: TradeFilters = {
  symbol: 'all',
  side: 'all',
  year: 'all',
  status: 'all',
}

export function canonicalTradeKey(sourceRowId: number): TradeKey {
  if (!Number.isInteger(sourceRowId) || sourceRowId < 1) throw new Error(`Invalid full trade id: ${sourceRowId}`)
  return `full:${sourceRowId}`
}

export function isTradeKey(value: string | null | undefined): value is TradeKey {
  return typeof value === 'string' && /^full:[1-9]\d*$/.test(value)
}

export function tradesForDataset(trades: MvpTrade[], dataset: TradeDataset) {
  const members = dataset === 'all' ? trades : trades.filter((trade) => trade.curated5PctId !== null)
  if (!members.every((trade) => Number.isInteger(trade.chronologicalIndex))) return members
  return [...members].sort((a, b) => (a.chronologicalIndex ?? 0) - (b.chronologicalIndex ?? 0))
}

/**
 * New URLs carry a canonical full:<id> key. A bare number is an old URL and
 * deliberately resolves through curated5PctId, never through the full row id.
 */
export function tradeKeyFromUrl(value: string | null, trades: MvpTrade[]): TradeKey | null {
  if (!value) return null
  if (isTradeKey(value)) return trades.some((trade) => trade.canonicalKey === value) ? value : null
  if (!/^[1-9]\d*$/.test(value)) return null
  const curatedId = Number(value)
  return trades.find((trade) => trade.curated5PctId === curatedId)?.canonicalKey ?? null
}

export function datasetFromUrl(value: string | null, legacyScreen: string | null): TradeDataset {
  if (value === 'all' || value === 'curated-5pct') return value
  return legacyScreen === 'all' ? 'all' : 'curated-5pct'
}

export function filterDatasetTrades(trades: MvpTrade[], filters: TradeFilters) {
  return trades.filter((trade) => (
    (filters.symbol === 'all' || trade.baseSymbol === filters.symbol) &&
    (filters.side === 'all' || trade.side === filters.side) &&
    (filters.year === 'all' || trade.entryTime.startsWith(filters.year)) &&
    (filters.status === 'all' || trade.marketStatus === filters.status)
  ))
}

export function reconcileTradeKey(activeKey: TradeKey | null, visibleTrades: Pick<MvpTrade, 'canonicalKey'>[]) {
  if (!visibleTrades.length) return null
  if (activeKey && visibleTrades.some((trade) => trade.canonicalKey === activeKey)) return activeKey
  return visibleTrades[0].canonicalKey
}

export function canonicalReplaySearchParams(value: string | URLSearchParams) {
  const next = new URLSearchParams(value)
  next.delete('screen')
  next.delete('neighbors')
  return next
}

export function selectionAfterDatasetSwitch(
  activeKey: TradeKey | null,
  nextTrades: Pick<MvpTrade, 'canonicalKey'>[],
  rememberedKey: TradeKey | null,
) {
  if (activeKey && nextTrades.some((trade) => trade.canonicalKey === activeKey)) return activeKey
  if (rememberedKey && nextTrades.some((trade) => trade.canonicalKey === rememberedKey)) return rememberedKey
  return nextTrades[0]?.canonicalKey ?? null
}

export function displayTradeId(trade: Pick<MvpTrade, 'sourceRowId' | 'curated5PctId'>, dataset: TradeDataset) {
  return dataset === 'curated-5pct' && trade.curated5PctId !== null
    ? `精选 #${trade.curated5PctId}`
    : `#${trade.sourceRowId}`
}

export function relationshipForDataset(trade: MvpTrade, dataset: TradeDataset) {
  return dataset === 'curated-5pct' && trade.curatedRelationship ? trade.curatedRelationship : trade.relationship
}
