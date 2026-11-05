/** Map the entire viewport, including intentional empty space, without adding candles. */
export function replayTimeAtLogical(rows: readonly { time: number }[], logical: number, interval: number) {
  const last = rows.length - 1
  if (logical <= 0) return rows[0].time + logical * interval
  if (logical >= last) return rows[last].time + (logical - last) * interval
  const index = Math.floor(logical)
  return rows[index].time + (logical - index) * (rows[index + 1].time - rows[index].time)
}
export function replayLogicalAtTime(rows: readonly { time: number }[], time: number, interval: number) {
  const last = rows.length - 1
  if (time <= rows[0].time) return (time - rows[0].time) / interval
  if (time >= rows[last].time) return last + (time - rows[last].time) / interval
  let lo = 0, hi = last
  while (lo < hi) { const mid = Math.floor((lo + hi) / 2); if (rows[mid].time < time) lo = mid + 1; else hi = mid }
  return lo - 1 + (time - rows[lo - 1].time) / (rows[lo].time - rows[lo - 1].time)
}
