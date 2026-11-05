import type { TradeKey } from './types'

export type InteractionSelection =
  | { kind: 'trade'; tradeKey: TradeKey }
  | { kind: 'group'; groupKey: string; tradeKeys: TradeKey[] }

export type InteractionScope = InteractionSelection

export function scopeForSelection(selection: InteractionSelection | null): InteractionScope | null {
  if (!selection) return null
  return selection.kind === 'trade'
    ? { kind: 'trade', tradeKey: selection.tradeKey }
    : { kind: 'group', groupKey: selection.groupKey, tradeKeys: [...selection.tradeKeys] }
}

export function toggleAllMarkerMode(
  showAll: boolean,
  selection: InteractionSelection | null,
  onlyScope: InteractionScope | null,
) {
  if (onlyScope) return { showAll: true, onlyScope: null }
  if (showAll && selection) return { showAll: false, onlyScope: scopeForSelection(selection) }
  return { showAll: !showAll, onlyScope: null }
}

export function scopeAfterOrderSelection(current: InteractionScope | null, tradeKey: TradeKey) {
  return current ? { kind: 'trade' as const, tradeKey } : null
}

export function chartClickIntent(hoveredObjectId: unknown): 'focus' | 'marker' {
  return typeof hoveredObjectId === 'string' ? 'marker' : 'focus'
}

export function jumpLocatorShouldRender(source: 'user' | 'sidebar' | 'sync', resolvedTime: number | null) {
  return source !== 'sidebar' && resolvedTime !== null
}

export function sharedCrosshairForRefresh(sharedTime: number | null, paneTime: number | null) {
  return sharedTime ?? paneTime
}
