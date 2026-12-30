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

# 自动同步 Windows 用户/系统环境变量到当前终端进程（即使终端早于变量新建前打开也能生效）
foreach ($envName in @("TSM_OPENLIST_PASSWORD", "TSM_LLM_API_KEY")) {
    if (-not [Environment]::GetEnvironmentVariable($envName, "Process")) {
        $val = [Environment]::GetEnvironmentVariable($envName, "User")
        if (-not $val) {
            $val = [Environment]::GetEnvironmentVariable($envName, "Machine")
        }
        if ($val) {
            [Environment]::SetEnvironmentVariable($envName, $val, "Process")
        }
    }
}

$hasOpenList = [bool]$env:TSM_OPENLIST_PASSWORD
$hasLlm = [bool]$env:TSM_LLM_API_KEY
Write-Host "[TS-MIRROR PC] Env Check -> TSM_OPENLIST_PASSWORD: $hasOpenList | TSM_LLM_API_KEY: $hasLlm"
Write-Host "[TS-MIRROR PC] Starting local management server on http://${BindHost}:${BindPort} ..."
& $PythonExe -m uvicorn pc_app.main:create_pc_app --factory --host $BindHost --port $BindPort
