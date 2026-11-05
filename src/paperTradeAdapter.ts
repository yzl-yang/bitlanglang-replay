import type { MvpTrade } from './types'
import type { PaperClosedTrade } from './usePaperTrading'

/** The fields consumed by the shared TradeRow, without inventing worksheet metadata. */
export type TradeRowData = Pick<MvpTrade, 'canonicalKey' | 'sourceRowId' | 'curated5PctId' | 'baseSymbol' | 'side' | 'leverage' | 'entryPrice' | 'exitPrice' | 'leveragedReturn' | 'pnlUsdt' | 'feeUsd' | 'maxPositionValueUsd' | 'maxMarginUsd' | 'entryTime' | 'exitTime' | 'marketStatus'>
const localTime = (time: number) => new Date(time).toLocaleString('sv-SE', { timeZone: 'Asia/Shanghai', hour12: false })
export function paperTradeAdapter(trade: PaperClosedTrade): TradeRowData {
  return {
    canonicalKey: `full:${1000000000 + trade.positionId}`, sourceRowId: trade.positionId, curated5PctId: null,
    baseSymbol: trade.symbol.endsWith(trade.asset) ? trade.symbol.slice(0, -trade.asset.length) : trade.symbol,
    side: trade.side === 1 ? '多' : '空', leverage: Math.round(trade.quantity * trade.entry / trade.margin),
    entryPrice: trade.entry, exitPrice: trade.exit, leveragedReturn: trade.realizedPnl / trade.margin,
    pnlUsdt: trade.realizedPnl, feeUsd: trade.fee, maxPositionValueUsd: trade.quantity * trade.entry, maxMarginUsd: trade.margin,
    entryTime: localTime(trade.openedAt), exitTime: localTime(trade.closedAt), marketStatus: 'available',
  }
}
