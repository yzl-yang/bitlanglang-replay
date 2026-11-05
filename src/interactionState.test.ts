import { describe, expect, it } from 'vitest'
import { chartClickIntent, jumpLocatorShouldRender, scopeAfterOrderSelection, scopeForSelection, sharedCrosshairForRefresh, toggleAllMarkerMode } from './interactionState'

describe('order marker display modes', () => {
  it('turns an active all-marker mode into only-this-order when an order is selected', () => {
    expect(toggleAllMarkerMode(true, { kind: 'trade', tradeKey: 'full:42' }, null)).toEqual({
      showAll: false,
      onlyScope: { kind: 'trade', tradeKey: 'full:42' },
    })
  })

  it('turns only-this-order back into all markers without losing the selection', () => {
    expect(toggleAllMarkerMode(false, { kind: 'trade', tradeKey: 'full:42' }, { kind: 'trade', tradeKey: 'full:42' })).toEqual({
      showAll: true,
      onlyScope: null,
    })
  })

  it('preserves group membership and follows a new sidebar order while only mode is active', () => {
    expect(scopeForSelection({ kind: 'group', groupKey: 'g', tradeKeys: ['full:1', 'full:2'] })).toEqual({
      kind: 'group', groupKey: 'g', tradeKeys: ['full:1', 'full:2'],
    })
    expect(scopeAfterOrderSelection({ kind: 'trade', tradeKey: 'full:1' }, 'full:9')).toEqual({
      kind: 'trade', tradeKey: 'full:9',
    })
  })

  it('keeps both marker and plain chart clicks stationary and sidebar jumps free of date labels', () => {
    expect(chartClickIntent('trade:full:42:entry')).toBe('marker')
    expect(chartClickIntent(undefined)).toBe('focus')
    expect(jumpLocatorShouldRender('sidebar', 1_720_000_000)).toBe(false)
    expect(jumpLocatorShouldRender('user', 1_720_000_000)).toBe(true)
  })

  it('keeps the shared crosshair time when the newly active pane has no local mouse record', () => {
    expect(sharedCrosshairForRefresh(1_720_000_000, null)).toBe(1_720_000_000)
    expect(sharedCrosshairForRefresh(null, 1_710_000_000)).toBe(1_710_000_000)
  })
})
