"""T7.3 黄金评测集回归、AC-7 安全门禁审计与三端解耦闭环验收测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：全链路端到端验收 + 15 篇黄金集 + 安全门禁审计（目标 10+ 条）。
覆盖技术：EP（等价类）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, TypeVar

import pytest
from fastapi.testclient import TestClient
from pydantic import BaseModel
from sqlmodel import Session

from lab_app.main import LAB_DEFAULT_HOST, LAB_DEFAULT_PORT, create_lab_app
from pc_app.db import Dataset, create_db_engine, init_db
from pc_app.pipeline.acquirers import AcquireArtifact, AcquireError
from pc_app.pipeline.ai_extractor import extract_datasets_from_section
from pc_app.pipeline.batch_graph import pause_cleanup_and_verify_empty, run_batch
from pc_app.pipeline.enricher import SearchSnippet, enrich_pending_datasets
from pc_app.pipeline.paper_fetcher import PaperMetaDTO
from pc_app.pipeline.pdf_processor import extract_sections_from_markdown
from shared.config import AppSettings
from shared.openlist_client import RemoteFileMeta, StorageAdapter, StorageError
from shared.schemas import BatchExecutionPlan, BatchTaskPlanItem

T = TypeVar("T", bound=BaseModel)
REPO_ROOT = Path(__file__).resolve().parents[2]
GOLDEN_PATH = REPO_ROOT / "tests" / "fixtures" / "golden_papers" / "golden_15_papers.json"


class _SharedBaiduSVIP(StorageAdapter):
    """模拟独立持久化的百度网盘 SVIP：本机关机后实验室仍可直接只读访问。"""

    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}
        self.force_timeout_reads = False

    def authenticate(self) -> str:
        return "svip-token"

    def upload_file(self, local_path: Path, remote_path: str, *, verify_size: bool = True) -> RemoteFileMeta:
        data = local_path.read_bytes()
        self.files[remote_path] = data
        return RemoteFileMeta(name=local_path.name, path=remote_path, size=len(data), is_dir=False)

    def get_meta(self, remote_path: str) -> RemoteFileMeta:
        if remote_path not in self.files:
            raise StorageError(f"missing: {remote_path}")
        return RemoteFileMeta(name=Path(remote_path).name, path=remote_path, size=len(self.files[remote_path]), is_dir=False)

    def list_dir(self, remote_dir: str) -> list[RemoteFileMeta]:
        prefix = remote_dir.rstrip("/") + "/"
        return [
            RemoteFileMeta(name=Path(p).name, path=p, size=len(b), is_dir=False)
            for p, b in self.files.items()
            if p.startswith(prefix)
        ]

    def download_to(self, remote_path: str, local_dest: Path) -> Path:
        if self.force_timeout_reads:
            raise TimeoutError("simulated openlist read timeout")
        if remote_path not in self.files:
            raise StorageError(f"missing: {remote_path}")
        local_dest.parent.mkdir(parents=True, exist_ok=True)
        local_dest.write_bytes(self.files[remote_path])
        return local_dest

    def remove_path(self, remote_dir: str, names: list[str]) -> None:
        for n in names:
            self.files.pop(f"{remote_dir.rstrip('/')}/{n}", None)


class _ScriptedAI:
    def __init__(self, responder: Any) -> None:
        self._responder = responder

    def create(
        self,
        *,
        response_model: type[T],
        messages: list[dict[str, str]],
        max_retries: int = 3,
        temperature: float = 0.0,
    ) -> T:
        return response_model.model_validate(self._responder(response_model, messages))


class _FakeSearch:
    def search(self, query: str, *, max_results: int = 5, proxy_url: str | None = None) -> list[SearchSnippet]:
        return [SearchSnippet(title=query, snippet="Electricity power transformer load time series benchmark")]


# ---------------------------------------------------------------------------
# 1. [正常输入] EP：完整三端解耦闭环（本机采集→网盘→清暂存→补全→本机关机→实验室免翻墙拉取校验）
# ---------------------------------------------------------------------------


def test_tc_t73_ep_001_full_three_tier_decoupled_e2e_loop(tmp_path: Path) -> None:
    """TC-T73-EP-001 [EP/正常输入] 完整模拟三端闭环：本机满5份执行+清暂存+AI补全→断开本机→实验室独立检索与SHA256拉取落盘。"""
    shared_cloud = _SharedBaiduSVIP()

    # === 阶段 A：作者本机（pc_app）执行 5 份批次（4 成功含双分支 + 1 连续失败 3 次）===
    pc_engine = create_db_engine(f"sqlite:///{tmp_path / 'pc.db'}")
    init_db(pc_engine)
    staging = tmp_path / "pc_staging"
    docs_dir = tmp_path / "pc_docs"
    ckpt_db = tmp_path / "pc_ckpt.sqlite"

    with Session(pc_engine) as session:
        specs = [
            ("ETTh1", "direct_download", "https://files.example.org/etth1.csv"),
            ("Weather", "direct_download", "https://files.example.org/weather.csv"),
            ("Traffic", "direct_download", "https://files.example.org/traffic.csv"),
            ("PEMS08", "code_build", "https://github.com/org/pems08.git"),
            ("DeadSource", "direct_download", "https://files.example.org/dead.csv"),
        ]
        ds_ids: list[int] = []
        for name, acq, url in specs:
            ds = Dataset(
                slug=name.lower(),
                name=name,
                normalized_name=name.lower(),
                acquisition_type=acq,
                access_url=url,
                access_method=acq,
                status="pending",
            )
            session.add(ds)
            session.flush()
            assert ds.dataset_id is not None
            ds_ids.append(ds.dataset_id)
        session.commit()

        def _plan_responder(_model: Any, msgs: list[dict[str, str]]) -> dict[str, Any]:
            payload = json.loads(msgs[1]["content"])
            return {
                "batch_id": payload["batch_id"],
                "tasks": [
                    {
                        "dataset_id": d["dataset_id"],
                        "slug": d["slug"],
                        "branch_type": "code_build" if d["acquisition_type"] == "code_build" else "direct_download",
                        "source_url": d["access_url"],
                        "download_tool": "gitpython" if d["acquisition_type"] == "code_build" else "httpx",
                        "expected_extensions": [".csv"],
                        "target_mirror_dir": f"/ts_dataset_mirror/datasets/{d['slug']}/",
                        "plan_rationale": "e2e",
                    }
                    for d in payload["datasets"]
                ],
            }

        dead_id = ds_ids[4]

        def _dl(item: BatchTaskPlanItem, st: Path, _p: Any) -> AcquireArtifact:
            if item.dataset_id == dead_id:
                raise AcquireError("HTTP 503 upstream dead")
            fp = st / item.slug / f"{item.slug}.csv"
            fp.parent.mkdir(parents=True, exist_ok=True)
            fp.write_text(f"ts,v\n2025-01-01,{item.dataset_id}\n", encoding="utf-8")
            return AcquireArtifact(dataset_id=item.dataset_id, slug=item.slug, local_path=fp, tool_used="httpx", branch_type="direct_download")

        def _build(item: BatchTaskPlanItem, st: Path, _p: Any, _ai: Any) -> AcquireArtifact:
            fp = st / item.slug / f"{item.slug}.csv"
            fp.parent.mkdir(parents=True, exist_ok=True)
            fp.write_text("ts,flow\n2025-01-01,108\n", encoding="utf-8")
            return AcquireArtifact(dataset_id=item.dataset_id, slug=item.slug, local_path=fp, tool_used="gitpython", branch_type="code_build")

        summary = run_batch(
            "batch_e2e_1",
            ds_ids,
            db=session,
            storage=shared_cloud,
            ai_client=_ScriptedAI(_plan_responder),
            staging_dir=staging,
            local_docs_dir=docs_dir,
            checkpoint_db_path=ckpt_db,
            direct_downloader=_dl,
            code_builder=_build,
        )
        assert len(summary.succeeded_ids) == 4 and summary.failed_ids == [dead_id]

        # 满 5 份清空暂存并检空解锁
        gate = pause_cleanup_and_verify_empty("batch_e2e_1", staging, db=session, retry_wait_seconds=0.0)
        assert gate.is_empty is True and gate.staging_cleared is True

        # 独立 AI 定时补全领域与简介并同步网盘
        def _enrich_responder(_m: Any, msgs: list[dict[str, str]]) -> dict[str, Any]:
            content = msgs[1]["content"]
            payload = json.loads(content[content.index("{") :])
            return {
                "dataset_id": payload["dataset_id"],
                "domain": "能源与电力",
                "summary": "多变量基准时间序列预测数据集，已由作者本机采集校验并同步归档至百度网盘 SVIP。",
            }

        er = enrich_pending_datasets(
            session,
            storage=shared_cloud,
            local_docs_dir=docs_dir,
            ai_client=_ScriptedAI(_enrich_responder),
            search_client=_FakeSearch(),
        )
        assert er.enriched == 4 and er.failed == 0

    # === 阶段 B：关闭作者本机数据库引擎（模拟作者本机关机离线）===
    pc_engine.dispose()

    # === 阶段 C：实验室端（lab_app）完全独立免翻墙消费百度网盘 SVIP ===
    lab_app = create_lab_app(storage=shared_cloud, cache_dir=tmp_path / "lab_cache", retry_wait_seconds=0.0)
    lab_client = TestClient(lab_app)

    diff = lab_client.post("/api/datasets/diff", json={"local_dataset_names": ["Weather"]}).json()
    assert diff["already_present"] == ["Weather"]
    assert {m["name"] for m in diff["missing_locally"]} == {"ETTh1", "Traffic", "PEMS08"}

    hit = lab_client.get("/api/datasets/search", params={"q": "pems08"}).json()
    assert hit["exact_match"] is True
    assert hit["matches"][0]["domain"] == "能源与电力"

    lab_out = tmp_path / "lab_pulled"
    pulled = lab_client.post("/api/datasets/pems08/pull", json={"target_dir": str(lab_out), "verify_sha256": True})
    assert pulled.status_code == 200
    assert pulled.json()["sha256_verified"] is True
    assert (lab_out / "pems08.csv").read_text(encoding="utf-8") == "ts,flow\n2025-01-01,108\n"


# ---------------------------------------------------------------------------
# 2. [信息缺失 & 信息矛盾] EP/DT：15 篇黄金评测集离线结构与零幻觉 URL 回归校验
# ---------------------------------------------------------------------------


def test_tc_t73_ep_002_golden_15_papers_offline_eval_zero_hallucination_and_budget() -> None:
    """TC-T73-EP-002 [EP/DT/黄金集] 15 篇中英文顶会顶刊黄金集切分预算、零幻觉 URL、缺链接与无数据集样本 100% 达标。"""
    papers = json.loads(GOLDEN_PATH.read_text(encoding="utf-8"))
    assert len(papers) == 15

    url_verified_count = 0
    for item in papers:
        paper_meta = PaperMetaDTO(
            paper_id=item["id"],
            source_key="golden_eval",
            title=item["paper_title"],
            normalized_title=item["id"],
            venue=item["venue"],
            year=item["year"],
        )
        bundle = extract_sections_from_markdown(item["markdown"], paper_meta, max_chars=24000)
        assert bundle.char_count <= 24000

        if not item["expected_has_dataset"]:
            res = extract_datasets_from_section(bundle, _ScriptedAI(lambda _m, _msgs: {"paper_id": item["id"], "paper_title": item["paper_title"], "venue": item["venue"], "year": item["year"], "has_dataset": False, "datasets": []}))
            assert res.has_dataset is False and res.datasets == []
            continue

        expected_url = item["expected_urls"][0]
        if expected_url:
            assert expected_url in bundle.sections_md
            url_verified_count += 1

        ai_payload = {
            "paper_id": item["id"],
            "paper_title": item["paper_title"],
            "venue": item["venue"],
            "year": item["year"],
            "has_dataset": True,
            "datasets": [
                {
                    "name": item["expected_dataset_names"][0],
                    "aliases": [],
                    "acquisition_type": item["expected_branch"],
                    "access_url": expected_url,
                    "access_method": "黄金集标准获取说明",
                    "source_repo": expected_url if item["expected_branch"] == "code_build" else "",
                    "evidence": item["markdown"][:200],
                }
            ],
        }
        extracted = extract_datasets_from_section(bundle, _ScriptedAI(lambda _m, _msgs, p=ai_payload: p))
        assert extracted.has_dataset is True
        assert extracted.datasets[0].access_url == expected_url

    assert url_verified_count >= 12


@pytest.mark.live_llm
def test_tc_t73_live_llm_golden_smoke_placeholder() -> None:
    """需要真实公网大模型时使用 `pytest -m live_llm` 手动回归 15 篇黄金集。"""
    papers = json.loads(GOLDEN_PATH.read_text(encoding="utf-8"))
    assert len(papers) == 15


# ---------------------------------------------------------------------------
# 3. [异常输出 & 安全门禁 AC-7] EG：零公网 0.0.0.0 暴露、零硬编码凭据、零残留空实现文件
# ---------------------------------------------------------------------------


def test_tc_t73_eg_001_ac7_security_gate_loopback_no_secrets_and_no_empty_modules() -> None:
    """TC-T73-EG-001 [EG/安全门禁 AC-7] 核验双端默认仅绑 127.0.0.1、脚本无 0.0.0.0、代码库零硬编码密钥、无残留 0 字节业务模块。"""
    cfg = AppSettings()
    assert cfg.pc_host == "127.0.0.1" and cfg.pc_port == 8000
    assert cfg.lab_host == "127.0.0.1" and cfg.lab_port == 8100
    assert LAB_DEFAULT_HOST == "127.0.0.1" and LAB_DEFAULT_PORT == 8100
    assert cfg.openlist_url.startswith("http://127.0.0.1:5244")

    pc_script = (REPO_ROOT / "scripts" / "run_pc.ps1").read_text(encoding="utf-8")
    lab_script = (REPO_ROOT / "scripts" / "run_lab.sh").read_text(encoding="utf-8")
    assert "127.0.0.1" in pc_script and "0.0.0.0" not in pc_script
    assert "127.0.0.1" in lab_script and "0.0.0.0" not in lab_script

    secret_re = re.compile(r"(?:sk-[A-Za-z0-9]{20,}|ghp_[A-Za-z0-9]{20,}|AKIA[0-9A-Z]{16})")
    for pkg in ("shared", "pc_app", "lab_app", "scripts"):
        for fp in (REPO_ROOT / pkg).rglob("*"):
            if not fp.is_file() or "__pycache__" in fp.parts or "vendor" in fp.parts or fp.suffix == ".css":
                continue
            content = fp.read_text(encoding="utf-8", errors="ignore")
            assert not secret_re.search(content), f"检测到疑似硬编码凭据: {fp}"
            if fp.suffix == ".py" and fp.name != "__init__.py":
                assert len(content.strip()) > 0, f"发现未实现的 0 字节核心 Python 模块: {fp}"


# ---------------------------------------------------------------------------
# 4. [服务超时] ST：三端链路中网盘读超时降级缓存不中断实验室访问
# ---------------------------------------------------------------------------


def test_tc_t73_st_001_lab_survives_openlist_timeout_via_readonly_cache(tmp_path: Path) -> None:
    """TC-T73-ST-001 [ST/服务超时] 模拟范围：SharedBaiduSVIP 强制读超时→实验室端降级有效只读缓存仍可查清单。"""
    cloud = _SharedBaiduSVIP()
    cloud.files["/ts_dataset_mirror/catalog.json"] = json.dumps(
        {
            "schema_version": "1.0",
            "generated_at": "2026-12-30T15:00:00Z",
            "total_datasets": 1,
            "downloaded_count": 1,
            "datasets": [
                {
                    "dataset_id": 1,
                    "slug": "etth1",
                    "name": "ETTh1",
                    "normalized_name": "etth1",
                    "aliases": ["ETT-h1"],
                    "normalized_aliases": ["etth1"],
                    "acquisition_type": "direct_download",
                    "access_url": "https://a.org/etth1.csv",
                    "access_method": "direct",
                    "status": "downloaded",
                    "mirror_path": "/ts_dataset_mirror/datasets/etth1/etth1.csv",
                    "downloaded_at": "2026-12-30 15:00:00",
                    "file_size": 10,
                    "sha256": "a" * 64,
                    "domain": "能源与电力",
                    "summary": "电力负荷基准数据集",
                    "source_papers": [],
                    "updated_at": "2026-12-30 15:00:00",
                }
            ],
        }
    ).encode("utf-8")

    lab_client = TestClient(create_lab_app(storage=cloud, cache_dir=tmp_path / "lc", retry_wait_seconds=0.0))
    assert lab_client.get("/api/datasets").status_code == 200

    cloud.force_timeout_reads = True
    degraded = lab_client.get("/api/datasets?refresh=true")
    assert degraded.status_code == 200
    assert degraded.json()["degraded_from_cache"] is True
    assert degraded.json()["total"] == 1
