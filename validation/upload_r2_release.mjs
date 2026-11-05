import { appendFile, readFile, readdir, stat } from 'node:fs/promises'
import { createReadStream } from 'node:fs'
import { basename, dirname, join, relative, resolve } from 'node:path'

const args = new Map()
for (let index = 2; index < process.argv.length; index += 1) {
  const value = process.argv[index]
  if (!value.startsWith('--')) continue
  const key = value.slice(2)
  const next = process.argv[index + 1]
  args.set(key, next && !next.startsWith('--') ? next : true)
  if (next && !next.startsWith('--')) index += 1
}

const releaseRoot = resolve(String(args.get('root') || '.'))
const accountId = String(args.get('account') || 'dcf4683a184b0ecd32bd7e492c05b373')
const bucketName = String(args.get('bucket') || 'bitlanglang-history-prod')
const concurrency = Math.max(1, Number(args.get('concurrency') || 6))
const statePath = resolve(String(args.get('state') || join(dirname(releaseRoot), 'r2-upload-state.jsonl')))
const configPath = join(
  process.env.APPDATA || '',
  'xdg.config',
  '.wrangler',
  'config',
  'default.toml',
)

const cloudflareConfig = await readFile(configPath, 'utf8')
const tokenMatch = cloudflareConfig.match(/^\s*oauth_token\s*=\s*["']([^"']+)["']\s*$/m)
if (!tokenMatch) throw new Error('Wrangler OAuth token was not found in the local config')
const token = tokenMatch[1]

async function listFiles(directory) {
  const output = []
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    const fullPath = join(directory, entry.name)
    if (entry.isDirectory()) {
      output.push(...await listFiles(fullPath))
    } else if (entry.isFile() && entry.name.endsWith('.json.gz')) {
      output.push(fullPath)
    }
  }
  return output
}

const localFiles = await listFiles(releaseRoot)
if (localFiles.length === 0) throw new Error(`No .json.gz files found under ${releaseRoot}`)

const relativeKeys = localFiles
  .map((filePath) => relative(releaseRoot, filePath).replaceAll('\\', '/'))
  .sort((left, right) => {
    const leftIsIndex = left === 'index.json.gz'
    const rightIsIndex = right === 'index.json.gz'
    if (leftIsIndex !== rightIsIndex) return leftIsIndex ? 1 : -1
    return left.localeCompare(right)
  })
  .map((relativePath) => ({
    filePath: join(releaseRoot, relativePath),
    key: `history-v2/${relativePath}`,
  }))

let completedKeys = new Set()
try {
  const previousState = await readFile(statePath, 'utf8')
  completedKeys = new Set(
    previousState
      .split(/\r?\n/)
      .filter(Boolean)
      .map((line) => JSON.parse(line).key)
      .filter(Boolean),
  )
} catch (error) {
  if (error.code !== 'ENOENT') throw error
}

const baseUrl = `https://api.cloudflare.com/client/v4/accounts/${accountId}/r2/buckets/${bucketName}/objects`
const commonHeaders = {
  Authorization: `Bearer ${token}`,
  'Content-Type': 'application/json',
  'Content-Encoding': 'gzip',
  'Cache-Control': 'public, max-age=31536000, immutable',
}

async function uploadFile(filePath, key, headers = commonHeaders) {
  const encodedKey = key.split('/').map(encodeURIComponent).join('/')
  const url = `${baseUrl}/${encodedKey}`
  let lastError
  for (let attempt = 1; attempt <= 5; attempt += 1) {
    try {
      const response = await fetch(url, {
        method: 'PUT',
        headers,
        body: createReadStream(filePath),
        duplex: 'half',
      })
      const responseText = await response.text()
      if (response.ok) return
      lastError = new Error(`HTTP ${response.status}: ${responseText.slice(0, 300)}`)
    } catch (error) {
      lastError = error
    }
    if (attempt < 5) await new Promise((resolvePromise) => setTimeout(resolvePromise, 1000 * 2 ** (attempt - 1)))
  }
  throw new Error(`Upload failed for ${key}: ${lastError?.message || 'unknown error'}`)
}

let stateWrite = Promise.resolve()
function remember(key, bytes) {
  completedKeys.add(key)
  const line = `${JSON.stringify({ key, bytes, uploadedAtUtc: new Date().toISOString() })}\n`
  stateWrite = stateWrite.then(() => appendFile(statePath, line, 'utf8'))
}

const queue = relativeKeys.filter(({ key }) => !completedKeys.has(key))
let cursor = 0
let completedThisRun = 0
let uploadedBytes = 0
const failures = []

async function worker() {
  while (true) {
    const currentIndex = cursor
    cursor += 1
    if (currentIndex >= queue.length) return
    const item = queue[currentIndex]
    try {
      const fileStats = await stat(item.filePath)
      await uploadFile(item.filePath, item.key)
      remember(item.key, fileStats.size)
      completedThisRun += 1
      uploadedBytes += fileStats.size
      if (completedThisRun % 25 === 0 || completedThisRun === queue.length) {
        console.log(`Uploaded ${completedThisRun}/${queue.length} pending files; ${uploadedBytes} bytes this run`)
      }
    } catch (error) {
      failures.push(error.message)
      console.error(error.message)
    }
  }
}

await Promise.all(Array.from({ length: Math.min(concurrency, queue.length) }, () => worker()))
await stateWrite

if (failures.length > 0) {
  throw new Error(`${failures.length} upload(s) failed; rerun to resume from ${statePath}`)
}

const manifestPath = join(dirname(releaseRoot), 'history-v2-release-manifest.json')
try {
  const manifest = await readFile(manifestPath)
  await uploadFile(
    manifestPath,
    'releases/history-v2-release-manifest.json',
    {
      Authorization: `Bearer ${token}`,
      'Content-Type': 'application/json',
      'Cache-Control': 'no-cache',
    },
  )
  console.log(`Uploaded release manifest (${manifest.length} bytes)`)
} catch (error) {
  if (error.code === 'ENOENT') {
    console.warn(`Release manifest not found: ${manifestPath}`)
  } else {
    throw error
  }
}

console.log(`R2 upload complete: ${relativeKeys.length} history objects; index uploaded last`)
