import { describe, expect, it } from 'vitest'
import { CHART_LAYOUTS, equalLayoutRatios, getChartLayout, gridTrackTemplate, paneTrackCount } from './chartLayouts'

describe('chart layouts', () => {
  it('contains only the layouts currently exposed in the picker', () => {
    expect(CHART_LAYOUTS.map((layout) => layout.id)).toEqual([
      'single',
      'two-vertical',
      'two-horizontal',
      'three-horizontal',
      'three-top-split',
      'three-bottom-split',
      'four-grid',
    ])
  })

  it('assigns every pane exactly once and keeps splitters inside the grid', () => {
    for (const layout of CHART_LAYOUTS) {
      expect(new Set(layout.paneIds).size).toBe(layout.paneIds.length)
      expect(layout.placements.map((placement) => placement.pane).sort()).toEqual([...layout.paneIds].sort())
      for (const splitter of layout.splitters) {
        expect(splitter.gridColumn).toBeTruthy()
        expect(splitter.gridRow).toBeTruthy()
        expect(splitter.boundary).toBeGreaterThanOrEqual(0)
        expect(splitter.boundary).toBeLessThan(paneTrackCount(layout, splitter.axis) - 1)
      }
    }
  })

  it('builds equal ratios and CSS grid tracks for each layout', () => {
    const layout = getChartLayout('four-grid')
    const ratios = equalLayoutRatios(layout)
    expect(ratios).toEqual({ rows: [50, 50], columns: [50, 50] })
    expect(gridTrackTemplate(layout.rowTracks, ratios.rows)).toBe('minmax(120px, 50fr) 7px minmax(120px, 50fr)')
    expect(gridTrackTemplate(layout.columnTracks, ratios.columns)).toBe('minmax(120px, 50fr) 7px minmax(120px, 50fr)')
  })

  it('uses equal-cell preview grids instead of stretching one pane in the icon', () => {
    expect(CHART_LAYOUTS.map(({ id, previewColumns, previewRows }) => ({ id, previewColumns, previewRows }))).toEqual([
      { id: 'single', previewColumns: 1, previewRows: 1 },
      { id: 'two-vertical', previewColumns: 2, previewRows: 1 },
      { id: 'two-horizontal', previewColumns: 1, previewRows: 2 },
      { id: 'three-horizontal', previewColumns: 1, previewRows: 3 },
      { id: 'three-top-split', previewColumns: 2, previewRows: 2 },
      { id: 'three-bottom-split', previewColumns: 2, previewRows: 2 },
      { id: 'four-grid', previewColumns: 2, previewRows: 2 },
    ])
  })
})
