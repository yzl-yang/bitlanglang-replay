import { describe, expect, it } from 'vitest'
import { aggregateMarkerTargets, markerAction, markerGroupHasTrade, markerGroupIsSelected, markerGroupLabel, markerObjectId } from './markerGroups'
import type { MarkerTarget } from './markerGroups'

const target = (tradeKey: `full:${number}`, time: number, kind: 'entry' | 'exit', side: '多' | '空', label: string): MarkerTarget => ({
  tradeKey, displayId: `#${tradeKey.slice(5)}`, eventTime: '2024-01-01 08:00:00', time, kind, side, label, action: markerAction({ kind, side }),
})

describe('overlapping chart marker groups', () => {
  it('groups only events that would overlap at the same candle and position', () => {
    const groups = aggregateMarkerTargets([
      target('full:1', 100, 'entry', '多', '多'),
      target('full:2', 100, 'entry', '多', '多'),
      target('full:3', 100, 'exit', '多', '平'),
      target('full:4', 160, 'entry', '空', '空'),
    ])
    expect(groups).toHaveLength(3)
    expect(groups.find((group) => group.key === '100|belowBar|openLong')?.members).toHaveLength(2)
    expect(groups.flatMap((group) => group.members)).toHaveLength(4)
  })

  it('keeps every member selectable and summarizes without the redundant open word', () => {
    const [group] = aggregateMarkerTargets([
      target('full:34', 100, 'entry', '多', '多①'),
      target('full:44', 100, 'entry', '多', '多②'),
    ])
    expect(markerGroupLabel(group)).toBe('开多×2')
    expect(markerGroupHasTrade(group, 'full:44')).toBe(true)
    expect(markerObjectId(group, 7)).toBe('marker-group:100%7CbelowBar%7CopenLong')
    const [single] = aggregateMarkerTargets([target('full:34', 100, 'entry', '多', '多')])
    expect(markerObjectId(single, 0)).toBe('trade:full:34:entry')
  })

  it('keeps semantic actions separate at the same candle', () => {
    const groups = aggregateMarkerTargets([
      target('full:1', 100, 'entry', '多', '开多'),
      target('full:2', 100, 'exit', '空', '平空'),
    ])
    expect(groups).toHaveLength(2)
    expect(groups.map((group) => markerGroupLabel(group))).toEqual(['开多', '平空'])
  })

  it('highlights both a direct order and its aggregate marker without crossing groups', () => {
    const groups = aggregateMarkerTargets([
      target('full:1', 100, 'entry', '多', '开多'),
      target('full:2', 100, 'entry', '多', '开多'),
      target('full:3', 160, 'entry', '空', '开空'),
    ])
    expect(markerGroupIsSelected(groups[0], 'full:2', null)).toBe(true)
    expect(markerGroupIsSelected(groups[1], 'full:2', null)).toBe(false)
    expect(markerGroupIsSelected(groups[1], null, groups[1].key)).toBe(true)
  })
})
