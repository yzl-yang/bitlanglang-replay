import { useCallback, useEffect, useRef, useState } from 'react'
import { nextReplayCutoff, type MinuteBar } from './replayEngine'

/** Valuation-only native bars are proven not to touch an order; never execute them as minutes. */
export type PreparedReplayBar = MinuteBar & { valuationEnd?: number }
export type PreparedMinutes = Record<string, PreparedReplayBar[]>
export interface ReplayEnvironment {
  ready: boolean
  step: number
  prepare: (from: number, to: number) => Promise<PreparedMinutes>
  onAdvance: (rows: PreparedMinutes, to: number) => void
}

/** One clock for the existing chart workspace. It owns no chart, layout, symbol or drawing state. */
export function useBarReplay(enabled: boolean) {
  const initial = Math.floor((Date.now() - 86_400_000) / 60_000) * 60
  const [cutoff, setCutoff] = useState(initial)
  const [session, setSession] = useState(0)
  const [playing, setPlaying] = useState(false)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [speed, setSpeed] = useState(10)
  const [step, setStep] = useState(1440)
  const [autoStep, setAutoStep] = useState(true)
  const [open, setOpen] = useState(false)
  const [selecting, setSelecting] = useState(false)
  const epoch = useRef(0)
  const busyRef = useRef(false)
  const currentTime = useRef(cutoff)
  currentTime.current = cutoff
  const environment = useRef<ReplayEnvironment>({ ready: false, step: 1440, prepare: async () => ({}), onAdvance: () => undefined })
  const invalidate = useCallback(() => {
    epoch.current++; busyRef.current = false; setBusy(false); setPlaying(false); setError(null)
  }, [])
  const reset = useCallback((time: number) => {
    invalidate(); setCutoff(Math.floor(time / 60) * 60); setSession(n => n + 1); setSelecting(false)
  }, [invalidate])
  useEffect(() => { if (!enabled) { invalidate(); setSelecting(false) } }, [enabled, invalidate])
  useEffect(() => () => { epoch.current++ }, [])
  const advance = useCallback(async () => {
    const env = environment.current
    if (!enabled || !env.ready || busyRef.current) return
    const from = currentTime.current, to = nextReplayCutoff(from, env.step)
    if (to > Math.floor(Date.now() / 60_000) * 60) { setPlaying(false); setError('已到达当前可用历史末尾'); return }
    const token = epoch.current
    busyRef.current = true; setBusy(true); setError(null)
    try {
      const rows = await env.prepare(from, to)
      if (token !== epoch.current || currentTime.current !== from) return
      env.onAdvance(rows, to)
      currentTime.current = to; setCutoff(to)
    } catch (e) {
      if (token === epoch.current) { setError((e as Error).message); setPlaying(false) }
    } finally {
      if (token === epoch.current) { busyRef.current = false; setBusy(false) }
    }
  }, [enabled])
  useEffect(() => {
    if (!enabled || !playing) return
    // Re-arm after completion: a slow fetch must not be followed immediately
    // by a queued tick. Unready panes still get another readiness check.
    let active = true
    let timer: ReturnType<typeof setTimeout>
    const tick = async () => {
      await advance()
      if (active) timer = setTimeout(() => void tick(), 1000 / speed)
    }
    timer = setTimeout(() => void tick(), 1000 / speed)
    return () => { active = false; clearTimeout(timer) }
  }, [enabled, playing, speed, advance])
  return { cutoff, session, playing, setPlaying, busy, error, speed, setSpeed, step, setStep, autoStep, setAutoStep, open, setOpen, selecting, setSelecting, invalidate, reset, advance, environment }
}
export type BarReplayController = ReturnType<typeof useBarReplay>
