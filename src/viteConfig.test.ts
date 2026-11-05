import { describe, expect, it, vi } from 'vitest'
import { requireAssessedTradeAsset } from '../vite.config'

describe('production assessed trade asset gate', () => {
  it('fails the build when the independently published assessed asset is absent', async () => {
    const plugin = requireAssessedTradeAsset()
    expect(typeof plugin).toBe('object')
    if (typeof plugin !== 'object' || plugin === null) throw new Error('plugin fixture is invalid')
    const configResolved = plugin.configResolved
    const buildStart = plugin.buildStart
    if (typeof configResolved !== 'function' || typeof buildStart !== 'function') {
      throw new Error('plugin hooks are unavailable')
    }
    await configResolved.call({} as never, { root: 'E:\\fixture' } as never)
    const resolve = vi.fn().mockResolvedValue(null)
    const fail = vi.fn((message: string) => { throw new Error(message) })
    await expect(buildStart.call({ resolve, error: fail } as never, {} as never)).rejects.toThrow(
      'Missing assessed frontend trade asset',
    )
    expect(resolve).toHaveBeenCalledWith(
      'E:/fixture/src/data/trades-all.assessed.json',
      undefined,
      { skipSelf: true },
    )
  })

  it('permits the build only when Vite resolves the assessed file locally', async () => {
    const plugin = requireAssessedTradeAsset()
    if (typeof plugin !== 'object' || plugin === null) throw new Error('plugin fixture is invalid')
    const configResolved = plugin.configResolved
    const buildStart = plugin.buildStart
    if (typeof configResolved !== 'function' || typeof buildStart !== 'function') {
      throw new Error('plugin hooks are unavailable')
    }
    await configResolved.call({} as never, { root: 'E:\\fixture' } as never)
    await expect(buildStart.call({
      resolve: vi.fn().mockResolvedValue({ id: 'E:/fixture/src/data/trades-all.assessed.json', external: false }),
      error: vi.fn(),
    } as never, {} as never)).resolves.toBeUndefined()
  })
})
