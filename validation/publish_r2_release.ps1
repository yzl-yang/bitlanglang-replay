[CmdletBinding()]
param(
  [Parameter(Mandatory = $true)]
  [int]$CompressionPid,
  [Parameter(Mandatory = $true)]
  [string]$ProjectRoot,
  [Parameter(Mandatory = $true)]
  [string]$ReleaseRoot,
  [int]$Concurrency = 6
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$compression = Get-Process -Id $CompressionPid -ErrorAction SilentlyContinue
if ($compression) {
  Wait-Process -Id $CompressionPid
}

$manifestPath = Join-Path (Split-Path -Parent $ReleaseRoot) 'history-v2-release-manifest.json'
if (-not (Test-Path -LiteralPath $manifestPath)) {
  throw "Compression did not produce the release manifest: $manifestPath"
}

$uploader = Join-Path $ProjectRoot 'validation\upload_r2_release.mjs'
$node = (Get-Command node -ErrorAction Stop).Source
& $node $uploader --root $ReleaseRoot --account 'dcf4683a184b0ecd32bd7e492c05b373' --bucket 'bitlanglang-history-prod' --concurrency $Concurrency
if ($LASTEXITCODE -ne 0) {
  exit $LASTEXITCODE
}
