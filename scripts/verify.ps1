$ErrorActionPreference = 'Stop'
$verification = Join-Path $PSScriptRoot 'verify.py'
python -B $verification @args
exit $LASTEXITCODE
