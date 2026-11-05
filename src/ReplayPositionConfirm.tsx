import { useEffect, useRef, useState } from 'react'
import { createPortal } from 'react-dom'

export function ReplayPositionConfirm({ title, detail, valid = true, onConfirm, onCancel }: {
  title: string; detail?: string; valid?: boolean; onConfirm: (percent: number) => void; onCancel: () => void
}) {
  const [percent, setPercent] = useState(100)
  const dialog = useRef<HTMLDialogElement>(null)
  useEffect(() => {
    const previous = document.activeElement as HTMLElement | null
    dialog.current?.showModal()
    return () => { previous?.focus() }
  }, [])
  return createPortal(<dialog ref={dialog} className="replay-position-confirm" aria-label={title} onKeyDown={e => { e.stopPropagation(); if (e.key === 'Escape') { e.preventDefault(); onCancel() } }} onCancel={e => { e.preventDefault(); onCancel() }}>
    <form onSubmit={e => { e.preventDefault(); if (valid) onConfirm(percent) }}>
      <strong>{title}</strong>{detail && <p>{detail}</p>}
      <label>仓位比例 <output>{percent}%</output><input autoFocus aria-label="确认仓位比例" type="range" min="1" max="100" step="1" value={percent} onChange={e => setPercent(Number(e.target.value))} /></label>
      <div className="replay-confirm-percent">{[25, 50, 75, 100].map(n => <button type="button" key={n} onClick={() => setPercent(n)}>{n}%</button>)}</div>
      {!valid && <p className="loss">当前价格方向不符或行情尚未就绪</p>}
      <footer><button type="button" onClick={onCancel}>放弃</button><button className="replay-protection-confirm" disabled={!valid} type="submit">确认</button></footer>
    </form>
  </dialog>, document.body)
}
