$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
$env:PYTHONPATH = $PSScriptRoot
uvicorn api_server.main:app --host 0.0.0.0 --port 8000 --reload
