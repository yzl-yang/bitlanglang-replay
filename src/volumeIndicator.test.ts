import { describe, expect, it } from 'vitest'
import { CANDLE_SERIES_VISUAL_OPTIONS, VOLUME_SERIES_OPTIONS, buildVolumeSeriesData, chartPaneSeparatorOptions, withPaneVolumeVisibility } from './App'
import type { Candle } from './types'

function candle(time: number, open: number, close: number, volume: number): Candle {
  return { time, open, high: Math.max(open, close), low: Math.min(open, close), close, volume }
}

describe('buildVolumeSeriesData', () => {
  it('keeps one volume datum per candle and colors it by candle direction', () => {
    const data = buildVolumeSeriesData([
      candle(100, 10, 12, 30),
      candle(160, 12, 9, 45),
    ])

    expect(data).toEqual([
      { time: 100, value: 30, color: '#2fc693' },
      { time: 160, value: 45, color: '#ef6674' },
    ])
  })

  it('leaves missing or invalid volume as an empty time slot', () => {
    const data = buildVolumeSeriesData([
      candle(100, 10, 12, 30),
      { ...candle(160, 12, 9, 0), volume: Number.NaN },
      { ...candle(220, 9, 10, 0), volume: null as never },
      candle(280, 10, 11, 60),
    ])

    expect(data).toEqual([
      { time: 100, value: 30, color: '#2fc693' },
      { time: 160 },
      { time: 220 },
      { time: 280, value: 60, color: '#2fc693' },
    ])
  })
})

describe('volume pane visual and scale options', () => {
  it('uses the pane right axis and hides both meaningless last-value lines', () => {
    expect(VOLUME_SERIES_OPTIONS.priceScaleId).toBe('right')
    expect(VOLUME_SERIES_OPTIONS.priceLineVisible).toBe(false)
    expect(CANDLE_SERIES_VISUAL_OPTIONS.priceLineVisible).toBe(false)
  })

  it('keeps a subtle draggable separator in both themes', () => {
    for (const theme of ['dark', 'light'] as const) {
      const options = chartPaneSeparatorOptions(theme)
      expect(options.enableResize).toBe(true)
      expect(options.separatorColor).not.toBe('transparent')
      expect(options.separatorHoverColor).not.toBe(options.separatorColor)
    }
  })

  it('changes only the active pane visibility state', () => {
    const current = { primary: true, secondary: false, tertiary: true, quaternary: false }
    expect(withPaneVolumeVisibility(current, 'secondary', true)).toEqual({
      primary: true,
      secondary: true,
      tertiary: true,
      quaternary: false,
    })
    expect(withPaneVolumeVisibility(current, 'secondary', false)).toBe(current)
  })
})
