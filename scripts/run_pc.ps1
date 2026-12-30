# TS-MIRROR 作者本机采集中枢与轻量一体化 Web 管理端启动脚本
# 安全门禁（AC-7）：严格仅监听本机回环 127.0.0.1:8000，禁止公网暴露

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
Set-Location $ProjectRoot

$PythonExe = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
if (-not (Test-Path $PythonExe)) {
    $PythonExe = "python"
}

$BindHost = "127.0.0.1"
$BindPort = "8000"

Write-Host "[TS-MIRROR PC] Starting local management server on http://${BindHost}:${BindPort} ..."
& $PythonExe -m uvicorn pc_app.main:create_pc_app --factory --host $BindHost --port $BindPort
