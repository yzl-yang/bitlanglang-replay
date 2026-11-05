import { describe, expect, it } from 'vitest'
import { buildRelationshipMap } from './relationship'

const trade = (id: number, symbol: string, side: '多' | '空', entry: string, exit: string, marketStatus: 'available' | 'unavailable' = 'available') => ({
  id, symbol, side, entryTime: `2024-01-01 ${entry}:00`, exitTime: `2024-01-01 ${exit}:00`, marketStatus,
})

describe('trade relationship contract', () => {
  it('numbers only active overlapping same-side chains', () => {
    const map = buildRelationshipMap([
      trade(1, 'AAA', '多', '10:00', '14:00'),
      trade(2, 'AAA', '多', '11:00', '12:00'),
      trade(3, 'AAA', '多', '12:30', '13:00'),
    ])
    expect(map[1].entry_label).toBe('多①')
    expect(map[2].entry_label).toBe('多②')
    expect(map[3].entry_label).toBe('多③')
  })

  it('does not number a new trade after the prior position is closed', () => {
    const map = buildRelationshipMap([
      trade(1, 'AAA', '多', '10:00', '10:30'),
      trade(2, 'AAA', '多', '11:00', '12:00'),
    ])
    expect(map[1].entry_label).toBe('多')
    expect(map[2].entry_label).toBe('多')
    expect(map[1].relationship).toBe('ordinary_neighbor')
  })

  it('does not join opposite sides or different symbols', () => {
    const map = buildRelationshipMap([
      trade(1, 'AAA', '多', '10:00', '12:00'),
      trade(2, 'AAA', '空', '11:00', '13:00'),
      trade(3, 'BBB', '多', '11:30', '13:30'),
    ])
    expect(Object.values(map).every((item) => item.relationship === 'ordinary_neighbor')).toBe(true)
  })

  it('keeps unavailable records selectable without candle relationship', () => {
    const map = buildRelationshipMap([trade(1, 'AAA', '多', '10:00', '11:00', 'unavailable')])
    expect(map[1].market_status).toBe('unavailable')
    expect(map[1].candle_relationship).toBeNull()
  })

  it('uses ordinary digits after 20', () => {
    const rows = Array.from({ length: 21 }, (_, index) => trade(index + 1, 'AAA', '多', '10:00', '23:59'))
    const map = buildRelationshipMap(rows)
    expect(map[20].entry_label).toBe('多⑳')
    expect(map[21].entry_label).toBe('多21')
  })
})
