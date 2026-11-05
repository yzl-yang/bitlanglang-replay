$ErrorActionPreference = 'Stop'
$env:PYTHONIOENCODING = 'utf-8'

$candidates = @()
if ($env:CODEX_PYTHON) { $candidates += $env:CODEX_PYTHON }
$candidates += 'C:\Users\yangjiajun\.cache\codex-runtimes\codex-primary-runtime\dependencies\python\python.exe'
$candidates += 'python'

$python = $null
foreach ($candidate in $candidates) {
    if ($candidate -eq 'python') {
        $command = Get-Command python -ErrorAction SilentlyContinue
        if ($command) { $python = $command.Source; break }
    } elseif (Test-Path -LiteralPath $candidate) {
        $python = $candidate
        break
    }
}
if (-not $python) { throw 'No Python runtime found. Set CODEX_PYTHON to a Python executable with openpyxl.' }

& $python "$PSScriptRoot\validate_dataset.py" --stage profile
& $python "$PSScriptRoot\compare_tradersoul.py"

$marketExit = 0
try {
    & $python "$PSScriptRoot\validate_market.py"
    $marketExit = $LASTEXITCODE
} catch {
    $marketExit = 1
    Write-Warning $_
}

& $python "$PSScriptRoot\generate_validation_report.py"
exit $marketExit
