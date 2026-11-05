import type { MvpTrade, Relationship, Side } from './types'

const circled: Record<number, string> = {
  1: '①', 2: '②', 3: '③', 4: '④', 5: '⑤', 6: '⑥', 7: '⑦', 8: '⑧', 9: '⑨', 10: '⑩',
  11: '⑪', 12: '⑫', 13: '⑬', 14: '⑭', 15: '⑮', 16: '⑯', 17: '⑰', 18: '⑱', 19: '⑲', 20: '⑳',
}

export type RelationshipInput = Pick<MvpTrade, 'id' | 'symbol' | 'side' | 'entryTime' | 'exitTime' | 'marketStatus'>

function label(side: Side, index: number, opening: boolean) {
  const number = circled[index] ?? String(index)
  return `${opening ? side : '平'}${number}`
}

function sameGroup(a: RelationshipInput, b: RelationshipInput) {
  return a.symbol === b.symbol && a.side === b.side
}

export function buildRelationshipMap(trades: RelationshipInput[]): Record<number, Relationship> {
  const map: Record<number, Relationship> = {}
  const chains: RelationshipInput[][] = []
  let i = 0

  while (i < trades.length - 1) {
    const first = trades[i]
    const group = [first]
    let maxExit = first.exitTime ? Date.parse(first.exitTime) : Number.NEGATIVE_INFINITY
    let j = i + 1
    while (j < trades.length) {
      const next = trades[j]
      if (!sameGroup(first, next) || Date.parse(next.entryTime) > maxExit) break
      group.push(next)
      if (next.exitTime) maxExit = Math.max(maxExit, Date.parse(next.exitTime))
      j += 1
    }
    if (group.length > 1) {
      chains.push(group)
      i = j
    } else {
      i += 1
    }
  }

  const chainMembership = new Map<number, { chain: number; position: number }>()
  chains.forEach((chain, chainIndex) => chain.forEach((trade, position) => {
    chainMembership.set(trade.id, { chain: chainIndex + 1, position: position + 1 })
  }))

  trades.forEach((trade) => {
    const member = chainMembership.get(trade.id)
    const relationship = member ? 'scale_in_chain' : 'ordinary_neighbor'
    map[trade.id] = {
      trade_id: trade.id,
      relationship,
      chain_number: member?.chain ?? null,
      entry_label: member ? label(trade.side, member.position, true) : trade.side,
      exit_label: member ? label(trade.side, member.position, false) : '平',
      paired_trade_id: trade.id,
      click_target_id: trade.id,
      market_status: trade.marketStatus,
      candle_relationship: trade.marketStatus === 'available' ? 'available' : null,
    }
  })
  return map
}

export { label }
