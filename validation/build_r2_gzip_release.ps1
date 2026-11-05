[CmdletBinding()]
param(
  [string]$SourceRoot = (Join-Path (Split-Path -Parent $PSScriptRoot) 'dist\data\history-v2'),
  [string]$ReleaseRoot = (Join-Path (Split-Path -Parent $PSScriptRoot) '.codex-tmp\cloudflare-r2-release\history-v2'),
  [switch]$Force,
  [int]$ProgressEvery = 50
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

function Get-FullPath([string]$Path) {
  return [System.IO.Path]::GetFullPath($Path)
}

$sourcePath = (Resolve-Path -LiteralPath $SourceRoot).Path
$releasePath = Get-FullPath $ReleaseRoot
$separator = [System.IO.Path]::DirectorySeparatorChar

if ([System.StringComparer]::OrdinalIgnoreCase.Equals($sourcePath, $releasePath)) {
  throw "Refusing to use the source tree as the release destination: $releasePath"
}

if ($releasePath.StartsWith($sourcePath.TrimEnd('\', '/') + $separator, [System.StringComparison]::OrdinalIgnoreCase)) {
  throw "Refusing to place the release inside the source tree: $releasePath"
}

New-Item -ItemType Directory -Force -Path $releasePath | Out-Null

$sourceFiles = @(Get-ChildItem -LiteralPath $sourcePath -Recurse -File -Filter '*.json' | Sort-Object FullName)
if ($sourceFiles.Count -eq 0) {
  throw "No JSON files found under $sourcePath"
}

$entries = [System.Collections.Generic.List[object]]::new()
$sourceBytes = [int64]0
$gzipBytes = [int64]0
$started = [DateTime]::UtcNow
$processed = 0

foreach ($sourceFile in $sourceFiles) {
  $relativePath = $sourceFile.FullName.Substring($sourcePath.Length).TrimStart('\', '/').Replace('\', '/')
  $targetPath = Join-Path $releasePath ($relativePath + '.gz')
  $targetParent = Split-Path -Parent $targetPath
  New-Item -ItemType Directory -Force -Path $targetParent | Out-Null

  $beforeLength = $sourceFile.Length
  $beforeWriteTime = $sourceFile.LastWriteTimeUtc

  if (-not (Test-Path -LiteralPath $targetPath)) {
    $temporaryPath = $targetPath + '.tmp'
    if (Test-Path -LiteralPath $temporaryPath) {
      Remove-Item -LiteralPath $temporaryPath -Force
    }

    $input = $null
    $output = $null
    $gzip = $null
    try {
      $input = [System.IO.File]::OpenRead($sourceFile.FullName)
      $output = [System.IO.File]::Create($temporaryPath)
      $gzip = [System.IO.Compression.GZipStream]::new(
        $output,
        [System.IO.Compression.CompressionLevel]::Optimal,
        $true
      )
      $input.CopyTo($gzip)
    } finally {
      if ($gzip) { $gzip.Dispose() }
      if ($input) { $input.Dispose() }
      if ($output) { $output.Dispose() }
    }

    $after = Get-Item -LiteralPath $sourceFile.FullName
    if ($after.Length -ne $beforeLength -or $after.LastWriteTimeUtc -ne $beforeWriteTime) {
      Remove-Item -LiteralPath $temporaryPath -Force -ErrorAction SilentlyContinue
      throw "Source changed while compressing: $($sourceFile.FullName)"
    }

    if ($Force -and (Test-Path -LiteralPath $targetPath)) {
      Remove-Item -LiteralPath $targetPath -Force
    }
    Move-Item -LiteralPath $temporaryPath -Destination $targetPath -Force:$Force
  } elseif ($Force) {
    Remove-Item -LiteralPath $targetPath -Force
    $input = $null
    $output = $null
    $gzip = $null
    $temporaryPath = $targetPath + '.tmp'
    try {
      $input = [System.IO.File]::OpenRead($sourceFile.FullName)
      $output = [System.IO.File]::Create($temporaryPath)
      $gzip = [System.IO.Compression.GZipStream]::new(
        $output,
        [System.IO.Compression.CompressionLevel]::Optimal,
        $true
      )
      $input.CopyTo($gzip)
    } finally {
      if ($gzip) { $gzip.Dispose() }
      if ($input) { $input.Dispose() }
      if ($output) { $output.Dispose() }
    }
    Move-Item -LiteralPath $temporaryPath -Destination $targetPath -Force
  }

  $targetFile = Get-Item -LiteralPath $targetPath
  $sourceBytes += $beforeLength
  $gzipBytes += $targetFile.Length
  $entries.Add([ordered]@{
      path = $relativePath
      sourceBytes = $beforeLength
      gzipBytes = $targetFile.Length
    })
  $processed++

  if ($ProgressEvery -gt 0 -and ($processed % $ProgressEvery -eq 0 -or $processed -eq $sourceFiles.Count)) {
    $ratio = if ($sourceBytes -gt 0) { [math]::Round(($gzipBytes / $sourceBytes) * 100, 2) } else { 0 }
    Write-Output ("{0}/{1} files; source={2:N0} bytes; gzip={3:N0} bytes; retained={4}%" -f $processed, $sourceFiles.Count, $sourceBytes, $gzipBytes, $ratio)
  }
}

$finished = [DateTime]::UtcNow
$manifest = [ordered]@{
  schemaVersion = 1
  generatedAtUtc = $finished.ToString('o')
  sourceTree = 'dist/data/history-v2'
  publicationTree = 'history-v2'
  compression = 'gzip'
  compressionLevel = 'Optimal'
  fileCount = $entries.Count
  sourceBytes = $sourceBytes
  gzipBytes = $gzipBytes
  retainedRatio = if ($sourceBytes -gt 0) { $gzipBytes / $sourceBytes } else { 0 }
  savedRatio = if ($sourceBytes -gt 0) { 1 - ($gzipBytes / $sourceBytes) } else { 0 }
  startedAtUtc = $started.ToString('o')
  finishedAtUtc = $finished.ToString('o')
  files = $entries
}

$manifestPath = Join-Path (Split-Path -Parent $releasePath) 'history-v2-release-manifest.json'
$manifest | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $manifestPath -Encoding utf8
Write-Output "Completed gzip release: $releasePath"
Write-Output "Manifest: $manifestPath"
