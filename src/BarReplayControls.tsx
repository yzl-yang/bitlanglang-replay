import { useEffect, useRef, useState } from 'react'
import { SPEEDS, frameLabel } from './replayEngine'
import type { BarReplayController } from './useBarReplay'

export function BarReplayControls({ replay, ready, steps }: { replay: BarReplayController; ready: boolean; steps: readonly number[] }) {
  const [menu, setMenu] = useState<'speed' | 'step' | null>(null)
  const [position, setPosition] = useState({ left: 0, bottom: 0, maxHeight: 0 })
  const controls = useRef<HTMLDivElement>(null)
  const trigger = useRef<HTMLButtonElement | null>(null)
  const label = (n: number) => n === 1440 ? '1日' : frameLabel(n)
  function toggleMenu(kind: 'speed' | 'step', button: HTMLButtonElement) {
    const rect = button.getBoundingClientRect()
    trigger.current = button
    setPosition({ left: Math.max(8, Math.min(rect.left, window.innerWidth - 258)), bottom: window.innerHeight - rect.top + 8, maxHeight: Math.max(100, rect.top - 16) })
    setMenu(current => current === kind ? null : kind)
  }
  useEffect(() => {
    if (!menu) return
    const outside = (event: PointerEvent) => {
      const target = event.target as Element
      if (!controls.current?.contains(target) || !target.closest('.bar-replay-menu, button[aria-haspopup="menu"]')) setMenu(null)
    }
    const escape = (event: KeyboardEvent) => { if (event.key === 'Escape') { event.stopPropagation(); setMenu(null); trigger.current?.focus() } }
    const close = () => setMenu(null)
    document.addEventListener('pointerdown', outside)
    document.addEventListener('keydown', escape, true)
    window.addEventListener('resize', close)
    controls.current?.querySelector<HTMLButtonElement>('[role="menuitemradio"][aria-checked="true"]')?.focus()
    return () => { document.removeEventListener('pointerdown', outside); document.removeEventListener('keydown', escape, true); window.removeEventListener('resize', close) }
  }, [menu])
  return <div ref={controls} className="bar-replay-controls" role="toolbar" aria-label="K线回放控制器">
    <button className={replay.selecting ? 'active' : ''} onClick={() => { replay.setPlaying(false); replay.setSelecting(!replay.selecting) }}>↤ 选择K线</button>
    <span className="bar-replay-divider" />
    <button className="bar-replay-play" aria-label={replay.playing ? '暂停回放' : '播放回放'} disabled={!replay.playing && (!ready || replay.busy)} onClick={() => replay.setPlaying(!replay.playing)}>{replay.playing ? 'Ⅱ' : '▶'}</button>
    <button aria-label="单步前进" disabled={!ready || replay.busy} onClick={() => { replay.setPlaying(false); void replay.advance() }}>▸|</button>
    <button aria-label="回放速度" aria-haspopup="menu" aria-expanded={menu === 'speed'} onClick={e => toggleMenu('speed', e.currentTarget)}>{replay.speed}x <span className="bar-replay-chevron">⌄</span></button>
    <span className="bar-replay-divider" />
    <button aria-label="回放更新周期" aria-haspopup="menu" aria-expanded={menu === 'step'} onClick={e => toggleMenu('step', e.currentTarget)}>{label(replay.step)} <span className="bar-replay-chevron">⌄</span></button>
    {menu && <div className="bar-replay-menu" style={position} role="menu" aria-label={menu === 'speed' ? '回放速度选项' : '更新周期选项'} onKeyDown={event => {
      const items = Array.from(event.currentTarget.querySelectorAll<HTMLButtonElement>('button'))
      const index = items.indexOf(document.activeElement as HTMLButtonElement)
      if (['ArrowDown', 'ArrowUp', 'Home', 'End'].includes(event.key)) {
        event.preventDefault()
        items[event.key === 'Home' ? 0 : event.key === 'End' ? items.length - 1 : (index + (event.key === 'ArrowDown' ? 1 : -1) + items.length) % items.length]?.focus()
      }
    }}>
      <div className="bar-replay-menu-title">{menu === 'speed' ? '回放速度' : '更新周期'}</div>
      <div className="bar-replay-menu-options">{(menu === 'speed' ? SPEEDS : steps).map(n => <button key={n} role="menuitemradio" aria-checked={n === (menu === 'speed' ? replay.speed : replay.step)} onClick={() => {
        if (menu === 'speed') replay.setSpeed(n)
        else { replay.invalidate(); replay.setStep(n) }
        setMenu(null); trigger.current?.focus()
      }}><span>{menu === 'speed' ? `${n}x` : label(n)}</span>{menu === 'speed' && <span>每1秒更新{n}次</span>}</button>)}</div>
      {menu === 'step' && <div className="bar-replay-menu-footer"><span>自动选择周期</span><button role="switch" aria-label="自动选择周期" aria-checked={replay.autoStep} onClick={() => replay.setAutoStep(!replay.autoStep)}><span /></button></div>}
    </div>}
    <span className="bar-replay-status">{replay.busy ? '同步加载…' : replay.playing ? '播放中' : '已暂停'}</span>
  </div>
}
