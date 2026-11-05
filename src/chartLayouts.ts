export type ChartPaneId = 'primary' | 'secondary' | 'tertiary' | 'quaternary'

export type ChartLayoutId =
  | 'single'
  | 'two-vertical'
  | 'two-horizontal'
  | 'three-horizontal'
  | 'three-top-split'
  | 'three-bottom-split'
  | 'four-grid'

export type LayoutAxis = 'rows' | 'columns'
export type LayoutSplitterOrientation = 'horizontal' | 'vertical'

export interface LayoutPlacement {
  pane: ChartPaneId
  gridColumn: string
  gridRow: string
}

export interface LayoutSplitter {
  id: string
  axis: LayoutAxis
  boundary: number
  orientation: LayoutSplitterOrientation
  gridColumn: string
  gridRow: string
}

export interface ChartLayoutDefinition {
  id: ChartLayoutId
  group: 1 | 2 | 3 | 4
  label: string
  paneIds: ChartPaneId[]
  rowTracks: Array<'pane' | 'splitter'>
  columnTracks: Array<'pane' | 'splitter'>
  placements: LayoutPlacement[]
  splitters: LayoutSplitter[]
  previewColumns: number
  previewRows: number
  iconCells: Array<{ gridColumn: string; gridRow: string }>
}

const pane = (gridColumn: string, gridRow: string) => ({ gridColumn, gridRow })

export const CHART_LAYOUTS: ChartLayoutDefinition[] = [
  {
    id: 'single',
    group: 1,
    label: '单屏',
    paneIds: ['primary'],
    rowTracks: ['pane'],
    columnTracks: ['pane'],
    placements: [{ pane: 'primary', ...pane('1', '1') }],
    splitters: [],
    previewColumns: 1,
    previewRows: 1,
    iconCells: [pane('1', '1')],
  },
  {
    id: 'two-vertical',
    group: 2,
    label: '左右双窗',
    paneIds: ['primary', 'secondary'],
    rowTracks: ['pane'],
    columnTracks: ['pane', 'splitter', 'pane'],
    placements: [
      { pane: 'primary', ...pane('1', '1') },
      { pane: 'secondary', ...pane('3', '1') },
    ],
    splitters: [{ id: 'columns-1', axis: 'columns', boundary: 0, orientation: 'vertical', gridColumn: '2', gridRow: '1' }],
    previewColumns: 2,
    previewRows: 1,
    iconCells: [pane('1', '1'), pane('2', '1')],
  },
  {
    id: 'two-horizontal',
    group: 2,
    label: '上下双窗',
    paneIds: ['primary', 'secondary'],
    rowTracks: ['pane', 'splitter', 'pane'],
    columnTracks: ['pane'],
    placements: [
      { pane: 'primary', ...pane('1', '1') },
      { pane: 'secondary', ...pane('1', '3') },
    ],
    splitters: [{ id: 'rows-1', axis: 'rows', boundary: 0, orientation: 'horizontal', gridColumn: '1', gridRow: '2' }],
    previewColumns: 1,
    previewRows: 2,
    iconCells: [pane('1', '1'), pane('1', '2')],
  },
  {
    id: 'three-horizontal',
    group: 3,
    label: '三窗横向',
    paneIds: ['primary', 'secondary', 'tertiary'],
    rowTracks: ['pane', 'splitter', 'pane', 'splitter', 'pane'],
    columnTracks: ['pane'],
    placements: [
      { pane: 'primary', ...pane('1', '1') },
      { pane: 'secondary', ...pane('1', '3') },
      { pane: 'tertiary', ...pane('1', '5') },
    ],
    splitters: [
      { id: 'rows-1', axis: 'rows', boundary: 0, orientation: 'horizontal', gridColumn: '1', gridRow: '2' },
      { id: 'rows-2', axis: 'rows', boundary: 1, orientation: 'horizontal', gridColumn: '1', gridRow: '4' },
    ],
    previewColumns: 1,
    previewRows: 3,
    iconCells: [pane('1', '1'), pane('1', '2'), pane('1', '3')],
  },
  {
    id: 'three-top-split',
    group: 3,
    label: '上二下单',
    paneIds: ['primary', 'secondary', 'tertiary'],
    rowTracks: ['pane', 'splitter', 'pane'],
    columnTracks: ['pane', 'splitter', 'pane'],
    placements: [
      { pane: 'primary', ...pane('1', '1') },
      { pane: 'secondary', ...pane('3', '1') },
      { pane: 'tertiary', ...pane('1 / 4', '3') },
    ],
    splitters: [
      { id: 'columns-1', axis: 'columns', boundary: 0, orientation: 'vertical', gridColumn: '2', gridRow: '1' },
      { id: 'rows-1', axis: 'rows', boundary: 0, orientation: 'horizontal', gridColumn: '1 / 4', gridRow: '2' },
    ],
    previewColumns: 2,
    previewRows: 2,
    iconCells: [pane('1', '1'), pane('2', '1'), pane('1 / 3', '2')],
  },
  {
    id: 'three-bottom-split',
    group: 3,
    label: '上一下二',
    paneIds: ['primary', 'secondary', 'tertiary'],
    rowTracks: ['pane', 'splitter', 'pane'],
    columnTracks: ['pane', 'splitter', 'pane'],
    placements: [
      { pane: 'primary', ...pane('1 / 4', '1') },
      { pane: 'secondary', ...pane('1', '3') },
      { pane: 'tertiary', ...pane('3', '3') },
    ],
    splitters: [
      { id: 'rows-1', axis: 'rows', boundary: 0, orientation: 'horizontal', gridColumn: '1 / 4', gridRow: '2' },
      { id: 'columns-1', axis: 'columns', boundary: 0, orientation: 'vertical', gridColumn: '2', gridRow: '3' },
    ],
    previewColumns: 2,
    previewRows: 2,
    iconCells: [pane('1 / 3', '1'), pane('1', '2'), pane('2', '2')],
  },
  {
    id: 'four-grid',
    group: 4,
    label: '四窗网格',
    paneIds: ['primary', 'secondary', 'tertiary', 'quaternary'],
    rowTracks: ['pane', 'splitter', 'pane'],
    columnTracks: ['pane', 'splitter', 'pane'],
    placements: [
      { pane: 'primary', ...pane('1', '1') },
      { pane: 'secondary', ...pane('3', '1') },
      { pane: 'tertiary', ...pane('1', '3') },
      { pane: 'quaternary', ...pane('3', '3') },
    ],
    splitters: [
      { id: 'columns-1', axis: 'columns', boundary: 0, orientation: 'vertical', gridColumn: '2', gridRow: '1 / 4' },
      { id: 'rows-1', axis: 'rows', boundary: 0, orientation: 'horizontal', gridColumn: '1 / 4', gridRow: '2' },
    ],
    previewColumns: 2,
    previewRows: 2,
    iconCells: [pane('1', '1'), pane('2', '1'), pane('1', '2'), pane('2', '2')],
  },
]

export const CHART_LAYOUT_GROUPS = [1, 2, 3, 4].map((group) => ({
  group,
  layouts: CHART_LAYOUTS.filter((layout) => layout.group === group),
}))

export function getChartLayout(id: ChartLayoutId) {
  return CHART_LAYOUTS.find((layout) => layout.id === id) ?? CHART_LAYOUTS[0]
}

export function paneTrackCount(layout: ChartLayoutDefinition, axis: LayoutAxis) {
  return (axis === 'rows' ? layout.rowTracks : layout.columnTracks).filter((track) => track === 'pane').length
}

export function equalLayoutRatios(layout: ChartLayoutDefinition) {
  return {
    rows: Array.from({ length: paneTrackCount(layout, 'rows') }, () => 100 / paneTrackCount(layout, 'rows')),
    columns: Array.from({ length: paneTrackCount(layout, 'columns') }, () => 100 / paneTrackCount(layout, 'columns')),
  }
}

export function gridTrackTemplate(tracks: Array<'pane' | 'splitter'>, ratios: number[]) {
  let paneIndex = 0
  return tracks.map((track) => {
    if (track === 'splitter') return '7px'
    const ratio = Math.max(0.05, ratios[paneIndex] ?? 1)
    paneIndex += 1
    return `minmax(120px, ${ratio}fr)`
  }).join(' ')
}
