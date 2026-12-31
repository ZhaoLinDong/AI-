from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))


@pytest.fixture(autouse=True)
def _isolate_offline_tests_from_host_secrets(
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if request.node.get_closest_marker("live_llm") is not None:
        return
    monkeypatch.delenv("TSM_OPENLIST_PASSWORD", raising=False)
    monkeypatch.delenv("TSM_LLM_API_KEY", raising=False)
    monkeypatch.setenv("TSM_BUILDER_PYTHON", sys.executable)
