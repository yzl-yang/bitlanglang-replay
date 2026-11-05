param(
    [Parameter(Mandatory = $true)]
    [string]$StatusPath,

    [Parameter(Mandatory = $true)]
    [string]$PythonArgsPath
)

$ErrorActionPreference = 'Stop'
$startedAt = Get-Date
$exitCode = 1
$failure = $null
$PythonArgs = @(Get-Content -LiteralPath $PythonArgsPath -Raw -Encoding UTF8 | ConvertFrom-Json)

try {
    & python @PythonArgs
    $exitCode = $LASTEXITCODE
} catch {
    $failure = $_.Exception.Message
}

[ordered]@{
    status = if ($exitCode -eq 0) { 'completed' } else { 'failed' }
    exitCode = $exitCode
    startedAt = $startedAt.ToString('o')
    finishedAt = (Get-Date).ToString('o')
    error = $failure
} | ConvertTo-Json -Depth 3 | Set-Content -LiteralPath $StatusPath -Encoding UTF8

exit $exitCode
