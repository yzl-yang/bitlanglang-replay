// @vitest-environment jsdom
import React, { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { useBarReplay, type BarReplayController, type PreparedMinutes } from './useBarReplay'

let root: Root, host: HTMLDivElement, replay: BarReplayController
function Harness() { replay = useBarReplay(true); return <output>{replay.cutoff}</output> }
beforeEach(async () => {
  Object.assign(globalThis, { IS_REACT_ACT_ENVIRONMENT: true })
  host = document.createElement('div'); document.body.append(host); root = createRoot(host)
  await act(async () => { root.render(<Harness />) })
  await act(async () => { replay.reset(Date.UTC(2025, 3, 1) / 1000) })
})
afterEach(async () => { await act(async () => root.unmount()); host.remove() })

describe('shared replay clock transactions', () => {
  it('starts at 10x with daily updates and automatic period selection enabled', async () => {
    expect(replay.speed).toBe(10)
    expect(replay.step).toBe(1440)
    expect(replay.autoStep).toBe(true)
    vi.useFakeTimers()
    try {
      const before = replay.cutoff, commit = vi.fn()
      replay.environment.current = { ready: true, step: replay.step, prepare: async () => ({}), onAdvance: commit }
      await act(async () => replay.setPlaying(true))
      await act(async () => { await vi.advanceTimersByTimeAsync(99) })
      expect(commit).not.toHaveBeenCalled()
      await act(async () => { await vi.advanceTimersByTimeAsync(1) })
      expect(replay.cutoff).toBe(before + 86400)
      expect(commit).toHaveBeenCalledTimes(1)
    } finally { vi.useRealTimers() }
  })
  it('leaves a full playback interval after a delayed step instead of showing a burst', async () => {
    vi.useFakeTimers()
    try {
      let release!: (rows: PreparedMinutes) => void
      const commit = vi.fn(), prepare = vi.fn<() => Promise<PreparedMinutes>>()
        .mockImplementationOnce(() => new Promise(resolve => { release = resolve }))
        .mockResolvedValue({})
      replay.environment.current = { ready: true, step: 1440, prepare, onAdvance: commit }
      await act(async () => { replay.setSpeed(1); replay.setPlaying(true) })
      await act(async () => { await vi.advanceTimersByTimeAsync(1900) })
      await act(async () => { release({}) })
      expect(commit).toHaveBeenCalledTimes(1)
      await act(async () => { await vi.advanceTimersByTimeAsync(999) })
      expect(commit).toHaveBeenCalledTimes(1)
      await act(async () => { await vi.advanceTimersByTimeAsync(1) })
      expect(commit).toHaveBeenCalledTimes(2)
    } finally { vi.useRealTimers() }
  })
  it.each([5, 15, 30, 60, 240, 720, 1440])('finishes the partial %s-minute step before advancing whole periods, manually and at 1x', async step => {
    vi.useFakeTimers()
    try {
      const start = Date.UTC(2025, 3, 1) / 1000, width = step * 60
      const prepare = vi.fn(async () => ({})), commit = vi.fn()
      replay.environment.current = { ready: true, step, prepare, onAdvance: commit }
      await act(async () => { replay.reset(start + 60) })
      await act(async () => { await replay.advance() })
      expect(replay.cutoff).toBe(start + width)
      expect(prepare).toHaveBeenLastCalledWith(start + 60, start + width)
      await act(async () => { await replay.advance() })
      expect(replay.cutoff).toBe(start + 2 * width)
      await act(async () => { replay.reset(start + Math.floor(step / 2) * 60); replay.setSpeed(1); replay.setPlaying(true) })
      await act(async () => { await vi.advanceTimersByTimeAsync(1000) })
      expect(replay.cutoff).toBe(start + width)
      await act(async () => { await vi.advanceTimersByTimeAsync(1000) })
      expect(replay.cutoff).toBe(start + 2 * width)
      expect(commit).toHaveBeenCalledTimes(4)
    } finally { vi.useRealTimers() }
  })
  it('resumes automatic playback after a temporarily unready pane without another click', async () => {
    vi.useFakeTimers()
    try {
      const before = replay.cutoff, commit = vi.fn()
      replay.environment.current = { ready: false, step: 240, prepare: async () => ({}), onAdvance: commit }
      await act(async () => { replay.reset(before - 864000); replay.setSpeed(20); replay.setPlaying(true) })
      await act(async () => { await vi.advanceTimersByTimeAsync(100) })
      expect(commit).not.toHaveBeenCalled()
      replay.environment.current.ready = true
      for (let i = 0; i < 10; i++) await act(async () => { await vi.advanceTimersByTimeAsync(50) })
      expect(commit).toHaveBeenCalledTimes(10)
      expect(replay.cutoff).toBe(before - 864000 + 10 * 240 * 60)
    } finally { vi.useRealTimers() }
  })
  it('keeps the clock and paper account unchanged when any pane fails coverage', async () => {
    const before = replay.cutoff, commit = vi.fn()
    replay.environment.current = { ready: true, step: 5, prepare: async () => { throw new Error('缺少分钟行情') }, onAdvance: commit }
    await act(async () => { await replay.advance() })
    expect(replay.cutoff).toBe(before)
    expect(commit).not.toHaveBeenCalled()
    expect(replay.error).toBe('缺少分钟行情')
    expect(replay.playing).toBe(false)
  })
  it('ignores an old pending advance after selecting a new replay date', async () => {
    let release!: (value: PreparedMinutes) => void
    const commit = vi.fn(), before = replay.cutoff
    replay.environment.current = { ready: true, step: 5, prepare: () => new Promise(resolve => { release = resolve }), onAdvance: commit }
    let pending!: Promise<void>
    await act(async () => { pending = replay.advance() })
    await act(async () => { replay.reset(before - 3600) })
    await act(async () => { release({}); await pending })
    expect(replay.cutoff).toBe(before - 3600)
    expect(commit).not.toHaveBeenCalled()
    expect(replay.busy).toBe(false)
  })
  it('serializes rapid step clicks into one all-pane commit', async () => {
    let release!: (value: PreparedMinutes) => void
    const commit = vi.fn(), prepare = vi.fn(() => new Promise<PreparedMinutes>(resolve => { release = resolve })), before = replay.cutoff
    replay.environment.current = { ready: true, step: 5, prepare, onAdvance: commit }
    let pending!: Promise<void>
    await act(async () => { pending = replay.advance(); await replay.advance() })
    expect(prepare).toHaveBeenCalledTimes(1)
    await act(async () => { release({}); await pending })
    expect(commit).toHaveBeenCalledTimes(1)
    expect(replay.cutoff).toBe(before + 300)
  })
})
