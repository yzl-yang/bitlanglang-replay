param(
    [Parameter(Mandatory = $true)]
    [string]$Name,

    [Parameter(Mandatory = $true)]
    [string[]]$CommandArgs
)

$ErrorActionPreference = 'Stop'
$workspace = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$logRoot = Join-Path $workspace 'validation\run-logs'
New-Item -ItemType Directory -Path $logRoot -Force | Out-Null

$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
$stdout = Join-Path $logRoot "$stamp-$Name.stdout.log"
$stderr = Join-Path $logRoot "$stamp-$Name.stderr.log"
$meta = Join-Path $logRoot "$stamp-$Name.meta.json"
$status = Join-Path $logRoot "$stamp-$Name.status.json"
$worker = Join-Path $PSScriptRoot 'run_logged_process_worker.ps1'

$argumentFile = Join-Path $logRoot "$stamp-$Name.args.json"
ConvertTo-Json -Compress -InputObject @($CommandArgs) | Set-Content -LiteralPath $argumentFile -Encoding UTF8

$process = Start-Process `
    -FilePath 'powershell.exe' `
    -ArgumentList @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', $worker, '-StatusPath', $status, '-PythonArgsPath', $argumentFile) `
    -WorkingDirectory $workspace `
    -RedirectStandardOutput $stdout `
    -RedirectStandardError $stderr `
    -WindowStyle Hidden `
    -PassThru

[ordered]@{
    name = $Name
    pid = $process.Id
    startedAt = (Get-Date).ToString('o')
    command = @('python') + $CommandArgs
    stdout = $stdout
    stderr = $stderr
    status = $status
    arguments = $argumentFile
} | ConvertTo-Json -Depth 4 | Set-Content -LiteralPath $meta -Encoding UTF8

Get-Content -LiteralPath $meta
