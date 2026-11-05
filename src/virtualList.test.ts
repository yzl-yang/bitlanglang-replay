import { describe, expect, it } from 'vitest'
import { scrollTopForIndex, virtualWindow } from './virtualList'

describe('large trade list virtualization', () => {
  it('keeps the rendered window bounded for all 4,808 records', () => {
    for (const scrollTop of [0, 1_000, 120_000, 540_000]) {
      const result = virtualWindow(4_808, scrollTop, 700, 116)
      expect(result.end - result.start).toBeLessThanOrEqual(60)
      expect(result.paddingTop + result.paddingBottom + (result.end - result.start) * 116).toBe(4_808 * 116)
    }
  })

  it('scrolls only when the selected row is outside the viewport', () => {
    expect(scrollTopForIndex(1_160, 580, 12, 116)).toBe(1_160)
    expect(scrollTopForIndex(1_160, 580, 2, 116)).toBe(232)
    expect(scrollTopForIndex(1_160, 580, 20, 116)).toBe(1_856)
  })
})
