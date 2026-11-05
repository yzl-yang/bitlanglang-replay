import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const projectRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const sourcePath = path.join(projectRoot, 'src', 'data', 'trades-all.assessed.json')
const outputPath = path.join(projectRoot, 'src', 'data', 'symbol-heat-ranking.json')
const source = JSON.parse(fs.readFileSync(sourcePath, 'utf8'))

if (!Array.isArray(source.trades) || source.trades.length === 0) {
  throw new Error('trades-all.assessed.json does not contain any trades')
}

const counts = new Map()
for (const trade of source.trades) {
  if (typeof trade.baseSymbol !== 'string' || trade.baseSymbol.length === 0) {
    throw new Error(`Invalid baseSymbol in trade ${trade.canonicalKey ?? '<unknown>'}`)
  }
  counts.set(trade.baseSymbol, (counts.get(trade.baseSymbol) ?? 0) + 1)
}

const collator = new Intl.Collator('en', { numeric: true, sensitivity: 'base' })
const coreRank = new Map([['BTC', 0], ['ETH', 1]])
const symbols = [...counts]
  .sort((left, right) => {
    const leftCoreRank = coreRank.get(left[0]) ?? 2
    const rightCoreRank = coreRank.get(right[0]) ?? 2
    return leftCoreRank - rightCoreRank
      || right[1] - left[1]
      || collator.compare(left[0], right[0])
  })
  .map(([symbol, tradeCount]) => ({ symbol, tradeCount }))

const manifest = {
  schemaVersion: 'symbol-heat-ranking-v1',
  source: 'trades-all.assessed.json',
  tradeCount: source.trades.length,
  symbols,
}
fs.writeFileSync(outputPath, `${JSON.stringify(manifest, null, 2)}\n`, 'utf8')
console.log(`Wrote ${symbols.length} symbols from ${source.trades.length} trades to ${path.relative(projectRoot, outputPath)}`)
