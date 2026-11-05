export interface VirtualWindow {
  start: number
  end: number
  paddingTop: number
  paddingBottom: number
}

export function virtualWindow(
  itemCount: number,
  scrollTop: number,
  viewportHeight: number,
  rowHeight: number,
  overscan = 5,
  maximum = 60,
): VirtualWindow {
  if (itemCount <= 0) return { start: 0, end: 0, paddingTop: 0, paddingBottom: 0 }
  const safeHeight = Math.max(1, rowHeight)
  const boundedMaximum = Math.max(1, Math.floor(maximum))
  const firstVisible = Math.max(0, Math.floor(Math.max(0, scrollTop) / safeHeight))
  const visibleCount = Math.max(1, Math.ceil(Math.max(0, viewportHeight) / safeHeight) + 1)
  const wanted = Math.min(boundedMaximum, visibleCount + Math.max(0, overscan) * 2)
  let start = Math.max(0, firstVisible - overscan)
  let end = Math.min(itemCount, start + wanted)
  start = Math.max(0, end - wanted)
  return {
    start,
    end,
    paddingTop: start * safeHeight,
    paddingBottom: (itemCount - end) * safeHeight,
  }
}

export function scrollTopForIndex(
  currentScrollTop: number,
  viewportHeight: number,
  index: number,
  rowHeight: number,
) {
  const top = index * rowHeight
  const bottom = top + rowHeight
  if (top < currentScrollTop) return top
  if (bottom > currentScrollTop + viewportHeight) return Math.max(0, bottom - viewportHeight)
  return currentScrollTop
}
