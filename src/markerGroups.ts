import type { MvpTrade, TradeKey } from './types'

export interface MarkerTarget {
  tradeKey: TradeKey
  displayId: string
  eventTime: string
  time: number
  kind: 'entry' | 'exit'
  label: string
  side: MvpTrade['side']
  action: MarkerAction
}

export type MarkerAction = 'openLong' | 'closeLong' | 'openShort' | 'closeShort'

export function markerAction(target: Pick<MarkerTarget, 'kind' | 'side'>): MarkerAction {
  if (target.kind === 'entry') return target.side === '多' ? 'openLong' : 'openShort'
  return target.side === '多' ? 'closeLong' : 'closeShort'
}

export function markerActionLabel(action: MarkerAction) {
  return {
    openLong: '开多',
    closeLong: '平多',
    openShort: '开空',
    closeShort: '平空',
  }[action]
}

// The chart marker plugin resolves these positions from the current candle's
// high/low and keeps the horizontal coordinate on the candle time. This gives
// us a small screen-space gap without pinning the marker to an intra-candle
// trade price.
export type MarkerPosition = 'aboveBar' | 'belowBar'

export interface MarkerGroup {
  key: string
  time: number
  position: MarkerPosition
  members: MarkerTarget[]
}

export function markerPosition(target: Pick<MarkerTarget, 'kind' | 'side'>): MarkerPosition {
  if (target.kind === 'entry') return target.side === '多' ? 'belowBar' : 'aboveBar'
  return target.side === '多' ? 'aboveBar' : 'belowBar'
}

export function aggregateMarkerTargets(targets: MarkerTarget[]): MarkerGroup[] {
  const groups = new Map<string, MarkerGroup>()
  for (const target of targets) {
    const position = markerPosition(target)
    // Keep different semantic actions separate even when they land on the
    // same candle and side of the bar. This preserves direction colors and
    // lets every aggregate label map to one unambiguous action.
    const key = `${target.time}|${position}|${target.action}`
    const group = groups.get(key)
    if (group) group.members.push(target)
    else groups.set(key, { key, time: target.time, position, members: [target] })
  }
  return [...groups.values()].map((group) => ({
    ...group,
    members: [...group.members].sort((a, b) => Number(a.tradeKey.slice(5)) - Number(b.tradeKey.slice(5)) || a.kind.localeCompare(b.kind)),
  })).sort((a, b) => a.time - b.time || a.position.localeCompare(b.position))
}

export function markerGroupLabel(group: MarkerGroup) {
  if (group.members.length === 1) return markerActionLabel(group.members[0].action)
  const counts: Record<MarkerAction, number> = { openLong: 0, closeLong: 0, openShort: 0, closeShort: 0 }
  group.members.forEach((member) => { counts[member.action] += 1 })
  return (['openLong', 'closeLong', 'openShort', 'closeShort'] as const)
    .filter((action) => counts[action])
    .map((action) => `${markerActionLabel(action)}×${counts[action]}`)
    .join('·')
}

export function markerGroupHasTrade(group: MarkerGroup, tradeKey: TradeKey) {
  return group.members.some((member) => member.tradeKey === tradeKey)
}

export function markerGroupIsSelected(
  group: MarkerGroup,
  selectedTradeKey: TradeKey | null,
  selectedGroupKey: string | null,
) {
  return group.key === selectedGroupKey
    || (selectedTradeKey !== null && markerGroupHasTrade(group, selectedTradeKey))
}

export function markerObjectId(group: MarkerGroup, _groupIndex?: number) {
  const member = group.members[0]
  return group.members.length === 1
    ? `trade:${member.tradeKey}:${member.kind}`
    : `marker-group:${encodeURIComponent(group.key)}`
}
