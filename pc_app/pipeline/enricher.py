from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Protocol

import httpx
import openai
from ddgs import DDGS
from ddgs.exceptions import DDGSException, TimeoutException as DDGSTimeout
from pydantic import BaseModel, Field, ValidationError
from sqlalchemy import or_
from sqlmodel import Session, select
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_fixed

from pc_app.db import Dataset, DatasetAlias, Paper, PaperDataset
from pc_app.pipeline.ai_extractor import StructuredAIClient
from pc_app.pipeline.doc_sync import render_and_publish, render_local_docs
from shared.config import HttpClientFactory, ProxyConfig
from shared.openlist_client import StorageAdapter
from shared.schemas import DatasetDTO, DatasetEnrichment, STANDARD_TS_DOMAINS

_CJK_RE = re.compile(r"[\u4e00-\u9fff]")

_DOMAIN_SIGNAL_KEYWORDS: dict[str, tuple[str, ...]] = {
    "能源与电力": ("electricity", "power", "transformer", "energy", "solar", "wind", "grid", "load", "电力", "能源", "变压器", "光伏", "风电"),
    "智能交通": ("traffic", "highway", "road", "pems", "vehicle", "lane", "交通", "高速", "车流"),
    "气象与气候": ("weather", "climate", "meteorolog", "rainfall", "temperature", "humidity", "气象", "气候", "降雨"),
    "金融与经济": ("finance", "financial", "stock", "exchange", "trading", "economic", "currency", "金融", "股票", "汇率", "经济"),
    "工业与设备": ("industrial", "machinery", "bearing", "turbine", "equipment", "manufacturing", "工业", "设备", "轴承"),
    "医疗健康": ("medical", "clinical", "hospital", "patient", "ecg", "influenza", "illness", "disease", "endotracheal", "医疗", "临床", "健康", "病例"),
    "云与运维": ("cloud", "server", "cpu", "microservice", "kpi", "aio", "datacenter", "云", "运维", "服务器"),
    "零售与需求": ("retail", "sales", "store", "demand", "walmart", "m5", "ecommerce", "零售", "销量", "需求"),
    "水文与环境": ("hydrolog", "water", "river", "air quality", "pm2.5", "pollution", "水文", "环境", "空气质量"),
    "城市人流": ("crowd", "bike", "taxi", "pedestrian", "mobility", "urban", "人流", "出行", "单车"),
    "通信网络": ("network", "telecom", "bandwidth", "cellular", "5g", "packet", "通信", "基站", "网络流量"),
}

M4_SYSTEM_PROMPT = f"""你是时间序列预测科研领域专家。请结合提供的公开网络搜索摘要与引用该数据集的顶会/顶刊论文信息，为指定时序数据集完成「所属领域」分类与「中文简介」撰写。

必须遵守的硬性规则：
1. domain 必须严格从以下 12 项标准枚举中选择最贴切的一项：{", ".join(STANDARD_TS_DOMAINS)}，严禁自造新分类名。
2. summary 必须控制在 35~160 个字符内（建议 55~110 字），客观精炼，优先说清「数据来源/场景 + 采样粒度或变量维度 + 适用任务」。
3. 【零编造原则】若搜索结果与论文原文未给出确切年份范围、传感器数量或采样频率，严禁猜测编造具体数字，仅客观描述已知背景即可。
4. dataset_id 必须原样返回输入中给定的整数 dataset_id。"""


class EnrichValidationError(ValueError):
    pass


class EnrichTimeoutError(RuntimeError):
    pass


class SearchSnippet(BaseModel):
    title: str = ""
    snippet: str = ""
    url: str = ""


class EnrichItemResult(BaseModel):
    dataset_id: int
    domain: str
    summary: str
    degraded: bool = False
    conflicts: list[str] = Field(default_factory=list)


class EnrichBatchReport(BaseModel):
    scanned: int
    enriched: int
    skipped: int = 0
    failed: int = 0
    conflicts: list[str] = Field(default_factory=list)
    errors: list[str] = Field(default_factory=list)


class SearchClient(Protocol):
    def search(
        self,
        query: str,
        *,
        max_results: int = 5,
        proxy_url: str | None = None,
    ) -> list[SearchSnippet]: ...


class DDGSSearchClient:
    def __init__(self, *, timeout: int = 20) -> None:
        self._timeout = timeout

    def search(
        self,
        query: str,
        *,
        max_results: int = 5,
        proxy_url: str | None = None,
    ) -> list[SearchSnippet]:
        with DDGS(proxy=proxy_url, timeout=self._timeout) as ddgs:
            raw_items = ddgs.text(query, max_results=max_results) or []
        return [
            SearchSnippet(
                title=str(item.get("title") or ""),
                snippet=str(item.get("body") or item.get("snippet") or ""),
                url=str(item.get("href") or item.get("url") or ""),
            )
            for item in raw_items
        ]


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def search_dataset_background(
    dataset_name: str,
    aliases: list[str],
    proxy_cfg: ProxyConfig | None,
    *,
    search_client: SearchClient | None = None,
    max_results: int = 5,
    retry_wait_seconds: float = 0.5,
) -> list[SearchSnippet]:
    client = search_client or DDGSSearchClient()
    proxy_url = proxy_cfg.url if proxy_cfg is not None and proxy_cfg.enabled else None

    if _CJK_RE.search(dataset_name):
        query = f'"{dataset_name}" 时间序列 数据集 forecasting'
    else:
        alias = next((a for a in aliases if a.casefold() != dataset_name.casefold()), "")
        alias_hint = f' "{alias}"' if alias else ""
        query = f'"{dataset_name}"{alias_hint} time series dataset forecasting'

    retrying = Retrying(
        stop=stop_after_attempt(3),
        wait=wait_fixed(retry_wait_seconds),
        retry=retry_if_exception_type((TimeoutError, httpx.TimeoutException, DDGSTimeout)),
        reraise=True,
    )
    try:
        for attempt in retrying:
            with attempt:
                return client.search(query, max_results=max_results, proxy_url=proxy_url)
    except (TimeoutError, httpx.TimeoutException, DDGSTimeout) as exc:
        raise EnrichTimeoutError(f"联网检索数据集 {dataset_name} 超时（重试 3 次失败）: {exc}") from exc
    except DDGSException as exc:
        if "no results" in str(exc).lower():
            return []
        raise EnrichValidationError(f"检索 {dataset_name} 失败：{exc}") from exc
    return []


def _uci_metadata(url: str, proxy_cfg: ProxyConfig | None) -> list[SearchSnippet]:
    match = re.match(r"https?://archive[.]ics[.]uci[.]edu/dataset/(\d+)(?:/|$)", url)
    if not match:
        return []
    try:
        with HttpClientFactory.build_client("overseas", proxy_cfg, timeout=12) as client:
            response = client.get("https://archive.ics.uci.edu/api/dataset", params={"id": match[1]})
            response.raise_for_status()
            data = response.json()["data"]
            if str(data["uci_id"]) != match[1]:
                return []
            detail = (data.get("additional_info") or {}).get("summary") or ""
            text = f"{data.get('abstract') or ''} {detail}".strip()
            return [SearchSnippet(title=data["name"], snippet=text[:1200], url=url)] if text else []
    except (httpx.HTTPError, KeyError, ValueError, TypeError, AttributeError):
        return []


def _detect_snippet_domain_conflicts(dataset_name: str, snippets: list[SearchSnippet]) -> list[str]:
    hit_domains: set[str] = set()
    for sn in snippets:
        text = f"{sn.title} {sn.snippet}".lower()
        for domain, kws in _DOMAIN_SIGNAL_KEYWORDS.items():
            if any(kw in text for kw in kws):
                hit_domains.add(domain)
    if len(hit_domains) >= 2:
        sorted_domains = " / ".join(sorted(hit_domains))
        return [
            f"数据集 {dataset_name} 的公开搜索摘要存在多学科领域冲突（命中：{sorted_domains}），"
            "已优先以本库引用论文原文依据为准，建议人工复核。"
        ]
    return []


def enrich_dataset_metadata(
    dataset: DatasetDTO,
    snippets: list[SearchSnippet],
    ai_client: StructuredAIClient,
    *,
    paper_evidences: list[str] | None = None,
    max_retries: int = 3,
    retry_wait_seconds: float = 0.5,
) -> EnrichItemResult:
    evidences = [e.strip() for e in (paper_evidences or []) if e.strip()]
    has_snippets = len(snippets) > 0
    has_evidences = len(evidences) > 0

    if not has_snippets and not has_evidences:
        placeholder = (
            f"{dataset.name} 为已归档的时间序列预测数据集（获取方式：{dataset.access_method}），"
            "当前暂无公开检索摘要与论文原文依据，待人工核对补充详细领域与采样特征。"
        )[:160]
        return EnrichItemResult(
            dataset_id=dataset.dataset_id,
            domain="通用基准",
            summary=placeholder,
            degraded=True,
            conflicts=[],
        )

    conflicts = _detect_snippet_domain_conflicts(dataset.name, snippets)
    conflict_note = (
        "注意：多条搜索摘要对同名简称存在学科冲突，请严格优先以本库引用论文原文依据（paper_evidences）为准！"
        if conflicts
        else ""
    )

    payload = {
        "dataset_id": dataset.dataset_id,
        "name": dataset.name,
        "aliases": dataset.aliases,
        "access_method": dataset.access_method,
        "paper_evidences": evidences,
        "search_snippets": [s.model_dump() for s in snippets],
    }
    base_user_content = json.dumps(payload, ensure_ascii=False, indent=2)
    if conflict_note:
        base_user_content = f"{conflict_note}\n\n{base_user_content}"

    transport_errors = (TimeoutError, httpx.TimeoutException, openai.APITimeoutError, openai.RateLimitError)
    last_err: Exception | None = None

    for attempt_idx in range(max_retries):
        user_msg = (
            base_user_content
            if last_err is None
            else f"{base_user_content}\n\n[上次输出校验失败，请严格按规则修正]: {last_err}"
        )
        messages = [
            {"role": "system", "content": M4_SYSTEM_PROMPT},
            {"role": "user", "content": user_msg},
        ]
        retrying = Retrying(
            stop=stop_after_attempt(3),
            wait=wait_fixed(retry_wait_seconds),
            retry=retry_if_exception_type(transport_errors),
            reraise=True,
        )
        try:
            enrichment: DatasetEnrichment | None = None
            for t_attempt in retrying:
                with t_attempt:
                    enrichment = ai_client.create(
                        response_model=DatasetEnrichment,
                        messages=messages,
                        max_retries=1,
                        temperature=0.2,
                    )
            assert enrichment is not None
            if enrichment.dataset_id != dataset.dataset_id:
                raise ValueError(
                    f"返回的 dataset_id ({enrichment.dataset_id}) 与目标 dataset_id ({dataset.dataset_id}) 不一致"
                )
            return EnrichItemResult(
                dataset_id=enrichment.dataset_id,
                domain=enrichment.domain,
                summary=enrichment.summary.strip(),
                degraded=not has_snippets,
                conflicts=conflicts,
            )
        except transport_errors as exc:
            raise EnrichTimeoutError(f"AI 元数据补全超时（重试 3 次失败）: {exc}") from exc
        except (ValidationError, ValueError) as exc:
            last_err = exc
            if attempt_idx + 1 >= max_retries:
                raise EnrichValidationError(f"AI 元数据补全连续 {max_retries} 次格式校验失败: {exc}") from exc

    raise EnrichValidationError(f"AI 元数据补全失败: {last_err}")


def _to_dto(ds: Dataset, aliases: list[str]) -> DatasetDTO:
    assert ds.dataset_id is not None
    return DatasetDTO(
        dataset_id=ds.dataset_id,
        slug=ds.slug,
        name=ds.name,
        aliases=aliases,
        normalized_name=ds.normalized_name,
        acquisition_type=ds.acquisition_type,  # type: ignore[arg-type]
        access_url=ds.access_url,
        access_method=ds.access_method,
        status=ds.status,  # type: ignore[arg-type]
        mirror_path=ds.mirror_path,
        file_size=ds.file_size,
        sha256=ds.sha256,
        domain=ds.domain,
        summary=ds.summary,
    )


def enrich_pending_datasets(
    db: Session,
    *,
    storage: StorageAdapter | None,
    local_docs_dir: Path,
    ai_client: StructuredAIClient,
    search_client: SearchClient | None = None,
    proxy_cfg: ProxyConfig | None = None,
    dataset_id: int | None = None,
    limit: int = 10,
    retry_wait_seconds: float = 0.0,
    remote_root: str = "/ts_dataset_mirror",
) -> EnrichBatchReport:
    skipped = 0
    if dataset_id is not None:
        ds_one = db.get(Dataset, dataset_id)
        if ds_one is None:
            raise LookupError(f"数据集不存在: dataset_id={dataset_id}")
        needs_enrich = ds_one.status == "downloaded" and (ds_one.domain == "待补全" or not ds_one.summary.strip())
        if not needs_enrich:
            return EnrichBatchReport(scanned=0, enriched=0, skipped=1, failed=0)
        candidates = [ds_one]
    else:
        stmt = (
            select(Dataset)
            .where(Dataset.status == "downloaded")
            .where(or_(Dataset.domain == "待补全", Dataset.summary == ""))
            .order_by(Dataset.dataset_id)
            .limit(limit)
        )
        candidates = list(db.exec(stmt).all())

    enriched = 0
    failed = 0
    all_conflicts: list[str] = []
    all_errors: list[str] = []

    for ds in candidates:
        assert ds.dataset_id is not None
        aliases = [
            a.alias_name
            for a in db.exec(select(DatasetAlias).where(DatasetAlias.dataset_id == ds.dataset_id)).all()
        ]
        paper_links = list(db.exec(select(PaperDataset).where(PaperDataset.dataset_id == ds.dataset_id)).all())
        evidences: list[str] = []
        for link in paper_links:
            paper = db.get(Paper, link.paper_id)
            prefix = f"[{paper.venue} {paper.year} {paper.title}] " if paper is not None else ""
            if link.evidence.strip():
                evidences.append(f"{prefix}{link.evidence.strip()}")

        dto = _to_dto(ds, aliases)
        try:
            snippets = _uci_metadata(ds.access_url, proxy_cfg) if search_client is None else []
            snippets = snippets or search_dataset_background(
                ds.name,
                aliases,
                proxy_cfg,
                search_client=search_client,
                retry_wait_seconds=retry_wait_seconds,
            )
            result = enrich_dataset_metadata(
                dto,
                snippets,
                ai_client,
                paper_evidences=evidences,
                retry_wait_seconds=retry_wait_seconds,
            )
            ds.domain = result.domain
            ds.summary = result.summary
            ds.updated_at = _utcnow()
            db.commit()
            enriched += 1
            all_conflicts.extend(result.conflicts)
        except (EnrichTimeoutError, EnrichValidationError, openai.OpenAIError, httpx.HTTPError) as exc:
            db.rollback()
            failed += 1
            all_errors.append(f"{ds.name}: {exc}")

    if enriched > 0:
        if storage is not None:
            render_and_publish(db, storage, local_docs_dir, remote_root=remote_root)
        else:
            render_local_docs(db, local_docs_dir)

    return EnrichBatchReport(
        scanned=len(candidates),
        enriched=enriched,
        skipped=skipped,
        failed=failed,
        conflicts=all_conflicts,
        errors=all_errors,
    )
