import { describe, expect, it } from 'vitest'
import {
  canonicalReplaySearchParams,
  canonicalTradeKey,
  datasetFromUrl,
  filterDatasetTrades,
  reconcileTradeKey,
  relationshipForDataset,
  selectionAfterDatasetSwitch,
  tradeKeyFromUrl,
  tradesForDataset,
} from './tradeDatasets'
import type { MvpTrade } from './types'

const stub = (sourceRowId: number, curated5PctId: number | null, baseSymbol = 'BTC', side: '多' | '空' = '多') => ({
  canonicalKey: canonicalTradeKey(sourceRowId),
  id: sourceRowId,
  sourceRowId,
  curated5PctId,
  baseSymbol,
  symbol: `${baseSymbol}-USDT-SWAP`,
  side,
  entryTime: '2024-01-02 03:04:00',
  marketStatus: 'available',
}) as MvpTrade

describe('trade dataset identity', () => {
  const trades = [stub(34, 1), stub(44, 2, 'ETH', '空'), stub(45, null)]

  it('uses one canonical identity across datasets', () => {
    expect(canonicalTradeKey(34)).toBe('full:34')
    expect(tradesForDataset(trades, 'all').map((trade) => trade.canonicalKey)).toEqual(['full:34', 'full:44', 'full:45'])
    expect(tradesForDataset(trades, 'curated-5pct').map((trade) => trade.canonicalKey)).toEqual(['full:34', 'full:44'])
  })

  it('honors the parsed chronological index without changing full ids', () => {
    const late = { ...stub(1873, null), chronologicalIndex: 2 }
    const early = { ...stub(2000, null), chronologicalIndex: 1 }
    expect(tradesForDataset([late, early], 'all').map((trade) => trade.canonicalKey)).toEqual(['full:2000', 'full:1873'])
  })

  it('maps old numeric URLs through curated ids and never full ids', () => {
    expect(tradeKeyFromUrl('1', trades)).toBe('full:34')
    expect(tradeKeyFromUrl('34', trades)).toBeNull()
    expect(tradeKeyFromUrl('full:44', trades)).toBe('full:44')
  })

  it('keeps legacy screen=all links meaningful', () => {
    expect(datasetFromUrl(null, null)).toBe('curated-5pct')
    expect(datasetFromUrl(null, 'all')).toBe('all')
    expect(datasetFromUrl('curated-5pct', 'all')).toBe('curated-5pct')
  })

  it('limits filtering and selection to the active dataset', () => {
    const curated = tradesForDataset(trades, 'curated-5pct')
    const visible = filterDatasetTrades(curated, { symbol: 'ETH', side: 'all', year: 'all', status: 'all' })
    expect(visible.map((trade) => trade.canonicalKey)).toEqual(['full:44'])
    expect(reconcileTradeKey('full:34', visible)).toBe('full:44')
    expect(reconcileTradeKey('full:34', [])).toBeNull()
  })

  it('removes legacy navigation parameters from canonical URLs', () => {
    const params = canonicalReplaySearchParams('?screen=all&neighbors=all&trade=34&keep=yes')
    expect(params.get('screen')).toBeNull()
    expect(params.get('neighbors')).toBeNull()
    expect(params.get('trade')).toBe('34')
    expect(params.get('keep')).toBe('yes')
  })

  it('preserves a common selection, then dataset memory, then the first member', () => {
    const curated = tradesForDataset(trades, 'curated-5pct')
    expect(selectionAfterDatasetSwitch('full:34', curated, null)).toBe('full:34')
    expect(selectionAfterDatasetSwitch('full:45', curated, 'full:44')).toBe('full:44')
    expect(selectionAfterDatasetSwitch('full:45', curated, null)).toBe('full:34')
    expect(selectionAfterDatasetSwitch('full:45', [], 'full:44')).toBeNull()
  })

  it('uses the fixed full-list relationship while preserving curated labels', () => {
    const row = stub(34, 1)
    row.relationship = { entry_label: '多②' } as MvpTrade['relationship']
    row.curatedRelationship = { entry_label: '多' } as MvpTrade['relationship']
    expect(relationshipForDataset(row, 'all').entry_label).toBe('多②')
    expect(relationshipForDataset(row, 'curated-5pct').entry_label).toBe('多')
  })
})
