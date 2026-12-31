"""T5.1 ddgs 公开联网检索与独立 AI 领域/简介补全引擎 + /api/enrich/trigger 测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等功能模块 + AI 零幻觉/受控枚举高风险链路（目标 17 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, TypeVar

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import BaseModel
from sqlmodel import Session

from pc_app.db import Dataset, DatasetAlias, Paper, PaperDataset, SyncCursor, create_db_engine, init_db
from pc_app.main import create_pc_app
from pc_app.pipeline.enricher import (
    EnrichBatchReport,
    EnrichItemResult,
    EnrichTimeoutError,
    EnrichValidationError,
    SearchSnippet,
    enrich_dataset_metadata,
    enrich_pending_datasets,
    search_dataset_background,
)
from shared.config import ProxyConfig
from shared.openlist_client import RemoteFileMeta, StorageAdapter, StorageError
from shared.schemas import DatasetDTO, STANDARD_TS_DOMAINS

T = TypeVar("T", bound=BaseModel)
PROXY = ProxyConfig(scheme="http", host="127.0.0.1", port=7890, enabled=True)


class _FakeStorage(StorageAdapter):
    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}

    def authenticate(self) -> str:
        return "tok"

    def upload_file(self, local_path: Path, remote_path: str, *, verify_size: bool = True) -> RemoteFileMeta:
        data = local_path.read_bytes()
        self.files[remote_path] = data
        return RemoteFileMeta(name=local_path.name, path=remote_path, size=len(data), is_dir=False)

    def get_meta(self, remote_path: str) -> RemoteFileMeta:
        if remote_path not in self.files:
            raise StorageError("missing")
        return RemoteFileMeta(name=Path(remote_path).name, path=remote_path, size=len(self.files[remote_path]), is_dir=False)

    def list_dir(self, remote_dir: str) -> list[RemoteFileMeta]:
        return []

    def download_to(self, remote_path: str, local_dest: Path) -> Path:
        local_dest.write_bytes(self.files[remote_path])
        return local_dest

    def remove_path(self, remote_dir: str, names: list[str]) -> None:
        pass


class _FakeSearchClient:
    def __init__(self, handler: Any) -> None:
        self._handler = handler
        self.queries: list[tuple[str, str | None]] = []

    def search(self, query: str, *, max_results: int = 5, proxy_url: str | None = None) -> list[SearchSnippet]:
        self.queries.append((query, proxy_url))
        res = self._handler(query, len(self.queries))
        if isinstance(res, BaseException):
            raise res
        return res


class _FakeAI:
    def __init__(self, responses: list[Any]) -> None:
        self._responses = list(responses)
        self.calls: list[list[dict[str, str]]] = []

    def create(
        self,
        *,
        response_model: type[T],
        messages: list[dict[str, str]],
        max_retries: int = 3,
        temperature: float = 0.0,
    ) -> T:
        self.calls.append(list(messages))
        nxt = self._responses.pop(0)
        if isinstance(nxt, BaseException):
            raise nxt
        if isinstance(nxt, str):
            return response_model.model_validate_json(nxt)
        return response_model.model_validate(nxt)


@pytest.fixture
def db_session(tmp_path: Path):
    engine = create_db_engine(f"sqlite:///{tmp_path / 't51.db'}")
    init_db(engine)
    with Session(engine) as session:
        yield session
    engine.dispose()


def _seed_dataset(
    session: Session,
    *,
    name: str,
    status: str = "downloaded",
    domain: str = "待补全",
    summary: str = "",
    mirror_path: str | None = None,
    evidence: str | None = None,
    aliases: list[str] | None = None,
) -> Dataset:
    slug = name.lower().replace("-", "_")
    ds = Dataset(
        slug=slug,
        name=name,
        normalized_name=slug.replace("_", ""),
        acquisition_type="direct_download",
        access_url=f"https://files.example.org/{slug}.csv",
        access_method="官方直链 CSV",
        status=status,
        mirror_path=mirror_path if mirror_path is not None else (f"/ts_dataset_mirror/datasets/{slug}/{slug}.csv" if status == "downloaded" else ""),
        file_size=1024 if status == "downloaded" else 0,
        sha256="a" * 64 if status == "downloaded" else "",
        domain=domain,
        summary=summary,
    )
    session.add(ds)
    session.flush()
    assert ds.dataset_id is not None

    for al in aliases or []:
        session.add(DatasetAlias(dataset_id=ds.dataset_id, alias_name=al, normalized_alias=al.lower().replace("-", "")))

    if evidence is not None:
        if session.get(SyncCursor, "openalex_iclr") is None:
            session.add(SyncCursor(source_key="openalex_iclr", source_name="ICLR", source_type="api"))
            session.flush()
        pid = f"paper_{slug}"
        if session.get(Paper, pid) is None:
            session.add(
                Paper(
                    paper_id=pid,
                    source_key="openalex_iclr",
                    title=f"Forecasting Paper for {name}",
                    normalized_title=f"forecastingpaperfor{slug}",
                    venue="ICLR",
                    year=2025,
                )
            )
            session.flush()
        session.add(PaperDataset(paper_id=pid, dataset_id=ds.dataset_id, evidence=evidence))

    session.commit()
    session.refresh(ds)
    return ds


def _valid_summary(name: str = "ETTh1") -> str:
    return f"{name} 采集自地区电力变压器每小时油温及六项电力负荷多变量时序指标，广泛用于长序列电力负荷预测基准评测。"


# ---------------------------------------------------------------------------
# 1. [正常输入] EP / BVA：零历史补全、网盘同步、严格幂等、HTTP 接口与条数/字数边界
# ---------------------------------------------------------------------------


def test_tc_t51_ep_001_enriches_downloaded_datasets_isolated_and_syncs_cloud(
    db_session: Session, tmp_path: Path
) -> None:
    """TC-T51-EP-001 [EP/正常输入] 独立零历史会话补全 2 份已下载数据集领域与简介，写库并同步本地文档与远端 catalog.json。"""
    ds1 = _seed_dataset(
        db_session,
        name="ETTh1",
        aliases=["ETT-h1"],
        evidence="ETTh1 records hourly electricity transformer temperature and 6 power load features.",
    )
    ds2 = _seed_dataset(
        db_session,
        name="PEMS08",
        evidence="PEMS08 contains California highway traffic flow sensor readings every 5 minutes.",
    )
    assert ds1.dataset_id is not None and ds2.dataset_id is not None

    search = _FakeSearchClient(
        lambda q, _idx: [
            SearchSnippet(
                title=f"About {q}",
                snippet="Electricity transformer hourly load benchmark" if "ETTh1" in q else "Highway traffic flow sensor dataset",
                url="https://datasets.example.org/info",
            )
        ]
    )
    ai = _FakeAI([
        {"dataset_id": ds1.dataset_id, "domain": "能源与电力", "summary": _valid_summary("ETTh1")},
        {
            "dataset_id": ds2.dataset_id,
            "domain": "智能交通",
            "summary": "PEMS08 源自加州高速公路第八区传感器每五分钟采集的交通流量与车速数据，是时空交通预测核心基准。",
        },
    ])
    storage = _FakeStorage()
    docs_dir = tmp_path / "docs"

    report = enrich_pending_datasets(
        db_session,
        storage=storage,
        local_docs_dir=docs_dir,
        ai_client=ai,
        search_client=search,
        proxy_cfg=PROXY,
        retry_wait_seconds=0.0,
    )

    assert isinstance(report, EnrichBatchReport)
    assert report.scanned == 2
    assert report.enriched == 2
    assert report.failed == 0
    assert len(ai.calls) == 2
    assert all(len(msgs) == 2 for msgs in ai.calls)  # 零历史独立会话
    assert all(proxy == PROXY.url for _, proxy in search.queries)

    db_session.refresh(ds1)
    db_session.refresh(ds2)
    assert ds1.domain == "能源与电力" and ds1.domain in STANDARD_TS_DOMAINS
    assert 35 <= len(ds1.summary) <= 160
    assert ds2.domain == "智能交通"
    assert "/ts_dataset_mirror/catalog.json" in storage.files
    catalog = json.loads(storage.files["/ts_dataset_mirror/catalog.json"].decode("utf-8"))
    by_name = {d["name"]: d for d in catalog["datasets"]}
    assert by_name["ETTh1"]["domain"] == "能源与电力"
    assert "能源与电力" in (docs_dir / "数据集清单.md").read_text(encoding="utf-8")


def test_tc_t51_ep_002_strict_idempotency_and_skips_non_downloaded(db_session: Session, tmp_path: Path) -> None:
    """TC-T51-EP-002 [EP/正常输入] 二次运行严格幂等（零检索零 AI 调用），且绝不扫描 pending/failed 条目。"""
    ds_done = _seed_dataset(db_session, name="Weather", status="downloaded")
    _seed_dataset(db_session, name="PendingDS", status="pending")
    assert ds_done.dataset_id is not None

    search = _FakeSearchClient(
        lambda _q, _i: [SearchSnippet(title="Weather", snippet="Meteorological weather indicators every 10 minutes")]
    )
    ai = _FakeAI([
        {
            "dataset_id": ds_done.dataset_id,
            "domain": "气象与气候",
            "summary": "Weather 收录气象站每十分钟采样的气温湿度与风速等二十一项多变量气象指标，常用于多变量长时序预测评测。",
        }
    ])
    storage = _FakeStorage()

    r1 = enrich_pending_datasets(
        db_session, storage=storage, local_docs_dir=tmp_path / "docs", ai_client=ai, search_client=search
    )
    assert r1.scanned == 1 and r1.enriched == 1

    # 二次执行必须严格幂等跳过
    r2 = enrich_pending_datasets(
        db_session, storage=storage, local_docs_dir=tmp_path / "docs", ai_client=ai, search_client=search
    )
    assert r2.scanned == 0 and r2.enriched == 0
    assert len(search.queries) == 1
    assert len(ai.calls) == 1


def test_tc_t51_ep_003_enrich_http_trigger_endpoint_and_404(tmp_path: Path) -> None:
    """TC-T51-EP-003 [EP/正常输入] POST /api/enrich/trigger 触发补全返回 200；指定不存在 dataset_id 返回 RFC 9457 404。"""
    ws = tmp_path / "ws"
    engine = create_db_engine(f"sqlite:///{tmp_path / 'api_t51.db'}")
    init_db(engine)
    with Session(engine) as session:
        ds = _seed_dataset(session, name="Exchange", status="downloaded", evidence="Daily foreign exchange rates of 8 countries.")
        ds_id = ds.dataset_id
    assert ds_id is not None

    search = _FakeSearchClient(
        lambda _q, _i: [SearchSnippet(title="Exchange", snippet="Daily financial exchange rates of 8 countries 1990-2016")]
    )
    ai = _FakeAI([
        {
            "dataset_id": ds_id,
            "domain": "金融与经济",
            "summary": "Exchange 记录八个主要国家多年的日频外汇汇率多变量序列数据，是金融与经济领域经典的长期时序预测基准。",
        }
    ])
    storage = _FakeStorage()
    app = create_pc_app(engine=engine, workspace_dir=ws, ai_client=ai, storage=storage, retry_wait_seconds=0.0)
    app.state.search_client = search
    client = TestClient(app)

    resp = client.post("/api/enrich/trigger", json={"dataset_id": None, "limit": 10})
    assert resp.status_code == 200
    body = resp.json()
    assert body["scanned"] == 1 and body["enriched"] == 1 and body["failed"] == 0

    not_found = client.post("/api/enrich/trigger", json={"dataset_id": 99999})
    assert not_found.status_code == 404
    assert not_found.headers["content-type"].startswith("application/problem+json")
    engine.dispose()


def test_tc_t51_bva_001_limit_and_summary_exact_length_boundaries(db_session: Session, tmp_path: Path) -> None:
    """TC-T51-BVA-001 [BVA/边界] limit=2 在 4 条待补全中精确仅处理 2 条；简介恰好 35 字与 160 字临界值均合法通过。"""
    ids = [_seed_dataset(db_session, name=f"TS{i}", evidence=f"Electricity load series TS{i}.").dataset_id for i in range(1, 5)]
    assert all(x is not None for x in ids)

    s35 = "一" * 35
    s160 = "电" * 160
    ai = _FakeAI([
        {"dataset_id": ids[0], "domain": "能源与电力", "summary": s35},
        {"dataset_id": ids[1], "domain": "能源与电力", "summary": s160},
    ])
    search = _FakeSearchClient(lambda _q, _i: [SearchSnippet(title="t", snippet="power load time series")])

    report = enrich_pending_datasets(
        db_session,
        storage=_FakeStorage(),
        local_docs_dir=tmp_path / "docs",
        ai_client=ai,
        search_client=search,
        limit=2,
    )
    assert report.scanned == 2 and report.enriched == 2
    assert len(ai.calls) == 2


# ---------------------------------------------------------------------------
# 2. [信息缺失] EP：ddgs 返回空结果时基于论文依据保守生成；连论文依据也空时确定性降级绝不编造
# ---------------------------------------------------------------------------


def test_tc_t51_ep_004_empty_search_results_degrades_to_paper_evidence_only() -> None:
    """TC-T51-EP-004 [EP/信息缺失] ddgs 返回空列表但存在论文依据时仅基于论文依据生成，不编造缺失采样频率。"""
    ds = DatasetDTO(
        dataset_id=10,
        slug="custom_grid",
        name="CustomGrid",
        acquisition_type="direct_download",
        access_url="https://example.org/cg.csv",
        access_method="direct",
        status="downloaded",
    )
    ai = _FakeAI([
        {
            "dataset_id": 10,
            "domain": "能源与电力",
            "summary": "CustomGrid 为论文引用的区域电网负荷预测时间序列数据集，用于评估多变量负荷预测模型的长期泛化性能。",
        }
    ])
    res = enrich_dataset_metadata(
        ds,
        snippets=[],
        ai_client=ai,
        paper_evidences=["We evaluate our model on CustomGrid regional power load dataset."],
    )
    assert isinstance(res, EnrichItemResult)
    assert res.domain == "能源与电力"
    assert res.degraded is True
    assert "CustomGrid regional power load" in ai.calls[0][1]["content"]


def test_tc_t51_ep_005_no_snippets_and_no_evidence_deterministic_fallback_zero_ai() -> None:
    """TC-T51-EP-005 [EP/信息缺失] 搜索摘要与论文原文依据均缺失时确定性降级为通用基准，零 AI 调用绝不编造数字。"""
    ds = DatasetDTO(
        dataset_id=11,
        slug="mystery_ts",
        name="MysteryTS",
        acquisition_type="direct_download",
        access_url="https://example.org/m.csv",
        access_method="直链 CSV",
        status="downloaded",
    )
    ai = _FakeAI([])
    res = enrich_dataset_metadata(ds, snippets=[], ai_client=ai, paper_evidences=[])
    assert ai.calls == []
    assert res.domain == "通用基准"
    assert res.degraded is True
    assert 35 <= len(res.summary) <= 160
    assert "MysteryTS" in res.summary


# ---------------------------------------------------------------------------
# 3. [信息矛盾] DT 判定表：多搜索摘要学科定义冲突以论文依据为准并记录冲突；dataset_id 矛盾拦截
# ---------------------------------------------------------------------------


def test_tc_t51_dt_001_conflicting_snippets_prioritize_paper_evidence_and_log_conflict(
    db_session: Session, tmp_path: Path
) -> None:
    """TC-T51-DT-001 [DT/信息矛盾] 多条搜索摘要对同名简称给出医疗与电力冲突领域时，以论文依据为准并记录冲突告警。"""
    ds = _seed_dataset(
        db_session,
        name="ETT",
        evidence="ETT is an electricity transformer temperature dataset for power load forecasting.",
    )
    assert ds.dataset_id is not None

    search = _FakeSearchClient(
        lambda _q, _i: [
            SearchSnippet(title="ETT Medical", snippet="ETT endotracheal tube clinical hospital patient medical records"),
            SearchSnippet(title="ETT Energy", snippet="Electricity transformer temperature power grid forecasting benchmark"),
        ]
    )
    ai = _FakeAI([{"dataset_id": ds.dataset_id, "domain": "能源与电力", "summary": _valid_summary("ETT")}])

    report = enrich_pending_datasets(
        db_session, storage=_FakeStorage(), local_docs_dir=tmp_path / "docs", ai_client=ai, search_client=search
    )
    assert report.enriched == 1
    assert len(report.conflicts) >= 1
    assert "冲突" in report.conflicts[0]
    assert "优先以本库引用论文" in ai.calls[0][1]["content"]
    db_session.refresh(ds)
    assert ds.domain == "能源与电力"


def test_tc_t51_dt_002_mismatched_dataset_id_from_ai_intercepted_and_corrected() -> None:
    """TC-T51-DT-002 [DT/信息矛盾] 模型首轮返回错位 dataset_id 被校验拦截并在次轮修正一致。"""
    ds = DatasetDTO(
        dataset_id=77,
        slug="etth2",
        name="ETTh2",
        acquisition_type="direct_download",
        access_url="https://example.org/etth2.csv",
        access_method="direct",
        status="downloaded",
    )
    ai = _FakeAI([
        {"dataset_id": 999, "domain": "能源与电力", "summary": _valid_summary("ETTh2")},
        {"dataset_id": 77, "domain": "能源与电力", "summary": _valid_summary("ETTh2")},
    ])
    res = enrich_dataset_metadata(
        ds,
        snippets=[SearchSnippet(title="ETTh2", snippet="Electricity transformer temperature benchmark")],
        ai_client=ai,
        retry_wait_seconds=0.0,
    )
    assert len(ai.calls) == 2
    assert res.dataset_id == 77


# ---------------------------------------------------------------------------
# 4. [异常输出] EG 错误推测：非 12 项枚举领域、越界字数简介、损坏 JSON 拦截自动修正与超限隔离
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_output",
    [
        {"dataset_id": 5, "domain": "新能源发电", "summary": _valid_summary("Solar")},
        {"dataset_id": 5, "domain": "能源与电力", "summary": "太短了不合法"},
        {"dataset_id": 5, "domain": "能源与电力", "summary": "超" * 180},
        "{not valid json",
    ],
)
def test_tc_t51_eg_001_invalid_ai_outputs_intercepted_and_auto_repaired(bad_output: Any) -> None:
    """TC-T51-EG-001 [EG/异常输出] 首轮非法领域枚举/越界简介/损坏 JSON 被 Pydantic 拦截并驱动次轮回喂修正。"""
    ds = DatasetDTO(
        dataset_id=5,
        slug="solar",
        name="Solar",
        acquisition_type="direct_download",
        access_url="https://example.org/solar.csv",
        access_method="direct",
        status="downloaded",
    )
    ai = _FakeAI([
        bad_output,
        {"dataset_id": 5, "domain": "能源与电力", "summary": _valid_summary("Solar")},
    ])
    res = enrich_dataset_metadata(
        ds,
        snippets=[SearchSnippet(title="Solar", snippet="Solar power energy output dataset")],
        ai_client=ai,
        retry_wait_seconds=0.0,
    )
    assert len(ai.calls) == 2
    assert res.domain == "能源与电力"


def test_tc_t51_eg_002_persistent_validation_failure_skips_item_without_corrupting_db(
    db_session: Session, tmp_path: Path
) -> None:
    """TC-T51-EG-002 [EG/异常输出] 连续 3 次返回非法格式时单条报错跳过且不污染 DB，同批另一条正常补全。"""
    ds_bad = _seed_dataset(db_session, name="BadFmt", evidence="Some series.")
    ds_ok = _seed_dataset(db_session, name="GoodFmt", evidence="Power load series.")
    assert ds_bad.dataset_id is not None and ds_ok.dataset_id is not None

    bad = {"dataset_id": ds_bad.dataset_id, "domain": "不存在的领域", "summary": "短"}
    ai = _FakeAI([bad, bad, bad, {"dataset_id": ds_ok.dataset_id, "domain": "能源与电力", "summary": _valid_summary("GoodFmt")}])
    search = _FakeSearchClient(lambda _q, _i: [SearchSnippet(title="x", snippet="power load")])

    report = enrich_pending_datasets(
        db_session, storage=_FakeStorage(), local_docs_dir=tmp_path / "docs", ai_client=ai, search_client=search
    )
    assert report.scanned == 2 and report.enriched == 1 and report.failed == 1
    db_session.refresh(ds_bad)
    db_session.refresh(ds_ok)
    assert ds_bad.domain == "待补全" and ds_bad.summary == ""
    assert ds_ok.domain == "能源与电力"

    # 单条直调时抛出 EnrichValidationError
    with pytest.raises(EnrichValidationError):
        enrich_dataset_metadata(
            DatasetDTO(
                dataset_id=ds_bad.dataset_id, slug="badfmt", name="BadFmt",
                acquisition_type="direct_download", access_method="direct", status="downloaded",
            ),
            snippets=[SearchSnippet(title="x", snippet="power")],
            ai_client=_FakeAI([bad, bad, bad]),
            retry_wait_seconds=0.0,
        )


# ---------------------------------------------------------------------------
# 5. [服务超时] ST 状态转换：模拟范围：FakeSearchClient 与 FakeAI 内存抛超时，不发真实外网请求
# ---------------------------------------------------------------------------


def test_tc_t51_st_001_search_transient_timeout_recovers_on_third_attempt() -> None:
    """TC-T51-ST-001 [ST/服务超时] 模拟范围：FakeSearchClient 前2次抛 TimeoutError、第3次返回有效摘要，不涉外网。"""
    def _flaky(_q: str, call_idx: int) -> Any:
        if call_idx <= 2:
            return TimeoutError(f"ddgs timeout #{call_idx}")
        return [SearchSnippet(title="OK", snippet="traffic speed dataset")]

    client = _FakeSearchClient(_flaky)
    res = search_dataset_background("Traffic", [], PROXY, search_client=client, retry_wait_seconds=0.0)
    assert len(client.queries) == 3
    assert len(res) == 1


def test_tc_t51_st_002_search_persistent_timeout_skips_item_and_preserves_siblings(
    db_session: Session, tmp_path: Path
) -> None:
    """TC-T51-ST-002 [ST/服务超时] 模拟范围：FakeSearchClient 对条目1连续3次超时→跳过留待下周期，条目2照常补全。"""
    ds1 = _seed_dataset(db_session, name="TimeoutSearchDS")
    ds2 = _seed_dataset(db_session, name="HealthyDS")
    assert ds1.dataset_id is not None and ds2.dataset_id is not None

    def _search_handler(q: str, _idx: int) -> Any:
        if "TimeoutSearchDS" in q:
            return httpx.ReadTimeout("ddgs read timeout")
        return [SearchSnippet(title="Healthy", snippet="traffic highway flow")]

    search = _FakeSearchClient(_search_handler)
    ai = _FakeAI([
        {
            "dataset_id": ds2.dataset_id,
            "domain": "智能交通",
            "summary": "HealthyDS 收录城市道路与高速卡口多变量交通流量时间序列数据，用于短中期智能交通流量预测模型验证。",
        }
    ])

    report = enrich_pending_datasets(
        db_session,
        storage=_FakeStorage(),
        local_docs_dir=tmp_path / "docs",
        ai_client=ai,
        search_client=search,
        retry_wait_seconds=0.0,
    )
    assert report.scanned == 2 and report.enriched == 1 and report.failed == 1
    db_session.refresh(ds1)
    db_session.refresh(ds2)
    assert ds1.domain == "待补全" and ds1.summary == ""
    assert ds2.domain == "智能交通"


def test_tc_t51_st_003_llm_transient_timeout_recovers_on_third_attempt() -> None:
    """TC-T51-ST-003 [ST/服务超时] 模拟范围：FakeAI 前2次抛 ReadTimeout、第3次成功恢复，不访问真实大模型。"""
    ds = DatasetDTO(
        dataset_id=21, slug="ill", name="ILI", acquisition_type="direct_download",
        access_method="direct", status="downloaded",
    )
    ai = _FakeAI([
        httpx.ReadTimeout("t1"),
        httpx.ReadTimeout("t2"),
        {
            "dataset_id": 21,
            "domain": "医疗健康",
            "summary": "ILI 记录美国疾控中心每周流感样病例就诊比例时间序列数据，广泛用于流行病趋势与医疗健康预测研究。",
        },
    ])
    res = enrich_dataset_metadata(
        ds,
        snippets=[SearchSnippet(title="ILI", snippet="CDC influenza-like illness weekly medical dataset")],
        ai_client=ai,
        retry_wait_seconds=0.0,
    )
    assert len(ai.calls) == 3
    assert res.domain == "医疗健康"


def test_tc_t51_st_004_llm_persistent_timeout_skips_untouched_for_next_cycle(
    db_session: Session, tmp_path: Path
) -> None:
    """TC-T51-ST-004 [ST/服务超时] 模拟范围：FakeAI 连续3次抛超时→单条跳过保持待补全不污染 DB，同批后续条目照常完成。"""
    ds1 = _seed_dataset(db_session, name="SlowLLMDS")
    ds2 = _seed_dataset(db_session, name="FastLLMDS")
    assert ds1.dataset_id is not None and ds2.dataset_id is not None

    search = _FakeSearchClient(lambda _q, _i: [SearchSnippet(title="s", snippet="electricity power load")])
    ai = _FakeAI([
        TimeoutError("llm1"),
        TimeoutError("llm2"),
        TimeoutError("llm3"),
        {"dataset_id": ds2.dataset_id, "domain": "能源与电力", "summary": _valid_summary("FastLLMDS")},
    ])

    report = enrich_pending_datasets(
        db_session,
        storage=_FakeStorage(),
        local_docs_dir=tmp_path / "docs",
        ai_client=ai,
        search_client=search,
        retry_wait_seconds=0.0,
    )
    assert report.scanned == 2 and report.enriched == 1 and report.failed == 1
    db_session.refresh(ds1)
    db_session.refresh(ds2)
    assert ds1.domain == "待补全" and ds1.summary == ""
    assert ds2.domain == "能源与电力"

    # 单条直调抛出 EnrichTimeoutError
    with pytest.raises(EnrichTimeoutError):
        enrich_dataset_metadata(
            DatasetDTO(
                dataset_id=99, slug="to", name="TO",
                acquisition_type="direct_download", access_method="direct", status="downloaded",
            ),
            snippets=[SearchSnippet(title="s", snippet="power")],
            ai_client=_FakeAI([TimeoutError("1"), TimeoutError("2"), TimeoutError("3")]),
            retry_wait_seconds=0.0,
        )


def test_streaming_ddgs_no_results_falls_back_to_paper_evidence() -> None:
    from ddgs.exceptions import DDGSException

    def no_results(*args):
        raise DDGSException("No results found.")

    assert search_dataset_background("Electricity", [], PROXY, search_client=_FakeSearchClient(no_results)) == []
