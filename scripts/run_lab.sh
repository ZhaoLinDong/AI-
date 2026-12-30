#!/usr/bin/env bash
# TS-MIRROR 实验室服务器免翻墙只读“接口大全”启动脚本
# 安全门禁（AC-7）：严格仅监听 127.0.0.1:8100，免翻墙直连本地 OpenList (127.0.0.1:5244)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"
cd "$PROJECT_ROOT"

PYTHON_BIN="${PROJECT_ROOT}/.venv/bin/python"
if [ ! -x "$PYTHON_BIN" ]; then
  PYTHON_BIN="python3"
fi

BIND_HOST="127.0.0.1"
BIND_PORT="8100"

# 实验室端强制清空代理环境变量，走校园国内网直连本地 OpenList 与百度网盘 SVIP
unset HTTP_PROXY HTTPS_PROXY http_proxy https_proxy ALL_PROXY all_proxy

echo "[TS-MIRROR LAB] Starting read-only lab API server on http://${BIND_HOST}:${BIND_PORT} ..."
exec "$PYTHON_BIN" -m uvicorn lab_app.main:create_lab_app --factory --host "$BIND_HOST" --port "$BIND_PORT"
