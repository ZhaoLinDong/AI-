"""T3.1 全局 StructuredAIClient 工厂与单篇零历史独立提取会话测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等功能模块（10-30 条）+ AI 零幻觉/强契约高风险门禁（→ 目标 24+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

from typing import Any, TypeVar

import httpx
import pytest
from pydantic import BaseModel

from pc_app.pipeline.ai_extractor import (
    M2_SYSTEM_PROMPT,
    AIProviderFactory,
    AIServiceTimeoutError,
    AIValidationError,
    extract_datasets_from_section,
)
from pc_app.pipeline.pdf_processor import EmbeddedLink, SectionBundleDTO
from shared.config import MissingConfigError, ProxyConfig
from shared.schemas import PaperDatasetExtractionResult

T = TypeVar("T", bound=BaseModel)


class FakeStructuredAIClient:
    """离线 TDD 替身：记录每次调用 messages 长度，按队列返回结果、畸形载荷或超时异常。"""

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
        if not self._responses:
            raise AssertionError("FakeStructuredAIClient 响应队列已耗尽")
        nxt = self._responses.pop(0)
        if isinstance(nxt, BaseException):
            raise nxt
        if isinstance(nxt, response_model):
            return nxt
        if isinstance(nxt, str):
            return response_model.model_validate_json(nxt)
        return response_model.model_validate(nxt)


def _bundle(
    paper_id: str = "oa_W1",
    title: str = "Informer",
    sections_md: str = (
        "# Paper Metadata\n- Title: Informer\n\n## Core Sections\n"
        "We evaluate on ETTh1 available at https://raw.githubusercontent.com/zhouhaoyi/ETDataset/main/ETTh1.csv "
        "and code at https://github.com/zhouhaoyi/ETDataset."
    ),
    links: list[EmbeddedLink] | None = None,
    is_readable: bool = True,
    mode: str = "header_whitelist",
    repo_url: str = "https://github.com/zhouhaoyi/ETDataset",
) -> SectionBundleDTO:
    return SectionBundleDTO(
        paper_id=paper_id,
        paper_title=title,
        venue="AAAI",
        year=2021,
        repo_url=repo_url,
        extraction_mode=mode,  # type: ignore[arg-type]
        embedded_links=links or [],
        sections_md=sections_md,
        char_count=len(sections_md),
        is_readable=is_readable,
    )


def _valid_payload(
    paper_id: str = "oa_W1",
    title: str = "Informer",
    access_url: str = "https://raw.githubusercontent.com/zhouhaoyi/ETDataset/main/ETTh1.csv",
    acquisition_type: str = "direct_download",
    source_repo: str = "https://github.com/zhouhaoyi/ETDataset",
    name: str = "ETTh1",
) -> dict[str, Any]:
    return {
        "paper_id": paper_id,
        "paper_title": title,
        "venue": "AAAI",
        "year": 2021,
        "has_dataset": True,
        "datasets": [
            {
                "name": name,
                "aliases": ["ETT-h1"],
                "acquisition_type": acquisition_type,
                "access_url": access_url,
                "access_method": "GitHub 官方直链下载 CSV",
                "source_repo": source_repo,
                "evidence": "We evaluate on ETTh1 available at official repo.",
            }
        ],
    }


# ---------------------------------------------------------------------------
# 1. [正常输入] EP 等价类：连续两篇零历史隔离、嵌入式超链接验证通过、客户端工厂分流
# ---------------------------------------------------------------------------


def test_incident_paper_identity_comes_from_source() -> None:
    fake = FakeStructuredAIClient([_valid_payload("wrong", "wrong")])
    result = extract_datasets_from_section(_bundle("oa_W42"), fake)
    assert (result.paper_id, result.paper_title) == ("oa_W42", "Informer")


def test_tc_t31_ep_001_two_papers_strictly_isolated_zero_history_context() -> None:
    """TC-T31-EP-001 [EP/正常输入] 连续调用 2 篇不同论文，每次独立会话 len(messages)==2，零历史泄漏。"""
    b1 = _bundle("oa_W1", "Informer")
    b2 = _bundle(
        "oa_W2",
        "PatchTST",
        sections_md="We evaluate on Weather dataset from https://drive.google.com/drive/folders/weather123.",
        repo_url="",
    )
    fake = FakeStructuredAIClient([
        _valid_payload("oa_W1", "Informer"),
        _valid_payload(
            "oa_W2",
            "PatchTST",
            name="Weather",
            access_url="https://drive.google.com/drive/folders/weather123",
            source_repo="",
        ),
    ])

    r1 = extract_datasets_from_section(b1, fake, retry_wait_seconds=0.0)
    r2 = extract_datasets_from_section(b2, fake, retry_wait_seconds=0.0)

    assert len(fake.calls) == 2
    assert len(fake.calls[0]) == 2 and fake.calls[0][0]["content"] == M2_SYSTEM_PROMPT
    assert len(fake.calls[1]) == 2
    assert "Informer" not in fake.calls[1][1]["content"]
    assert r1.datasets[0].name == "ETTh1"
    assert r2.datasets[0].name == "Weather"


def test_tc_t31_ep_002_embedded_link_url_accepted_as_grounded_source() -> None:
    """TC-T31-EP-002 [EP/正常输入] 模型提取的 URL 出现在 PDF 嵌入超链接表中时通过零幻觉校验。"""
    link_uri = "https://drive.google.com/drive/folders/1ZOYpTUa82"
    bundle = _bundle(
        sections_md="All datasets are available [here].",
        links=[EmbeddedLink(anchor_text="here", uri=link_uri, page_num=4)],
        repo_url="",
    )
    fake = FakeStructuredAIClient([_valid_payload(access_url=link_uri, source_repo="")])
    res = extract_datasets_from_section(bundle, fake, retry_wait_seconds=0.0)
    assert res.datasets[0].access_url == link_uri


def test_tc_t31_ep_003_ai_provider_factory_missing_key_rejected_and_proxy_routing() -> None:
    """TC-T31-EP-003 [EP/信息缺失] AIProviderFactory 缺 API Key 直接报 MissingConfigError；合法配置可构建客户端。"""
    with pytest.raises(MissingConfigError, match="API Key"):
        AIProviderFactory.create_client(api_key="")

    client = AIProviderFactory.create_client(
        api_key="dummy-key",
        base_url="https://llm.local/v1",
        model="test-model",
        use_proxy=True,
        proxy_cfg=ProxyConfig(scheme="http", host="127.0.0.1", port=7890, enabled=True),
    )
    assert client.model == "test-model"
    client.close()


# ---------------------------------------------------------------------------
# 2. [信息缺失] EP/DT：无链接留空、无数据集论文、扫描不可读 PDF 零 AI 调用
# ---------------------------------------------------------------------------


def test_tc_t31_ep_004_missing_url_and_no_dataset_paper_never_fabricated() -> None:
    """TC-T31-EP-004 [EP/信息缺失] 原文仅提数据集名无链接时 access_url=''；纯理论论文 has_dataset=False。"""
    b_no_url = _bundle(sections_md="We evaluate on PrivatePowerGrid without public download link.", repo_url="")
    fake_1 = FakeStructuredAIClient([
        _valid_payload(name="PrivatePowerGrid", acquisition_type="manual_or_unknown", access_url="", source_repo="")
    ])
    r1 = extract_datasets_from_section(b_no_url, fake_1, retry_wait_seconds=0.0)
    assert r1.datasets[0].access_url == ""

    b_theory = _bundle("oa_W_TH", "Pure Theory", sections_md="We prove a theorem without datasets.", repo_url="")
    fake_2 = FakeStructuredAIClient([
        {"paper_id": "oa_W_TH", "paper_title": "Pure Theory", "venue": "AAAI", "year": 2021, "has_dataset": False, "datasets": []}
    ])
    r2 = extract_datasets_from_section(b_theory, fake_2, retry_wait_seconds=0.0)
    assert r2.has_dataset is False and r2.datasets == []


@pytest.mark.parametrize(("is_readable", "sections_md"), [(False, ""), (True, "   ")])
def test_tc_t31_dt_001_unreadable_or_empty_bundle_skips_ai_with_zero_calls(is_readable: bool, sections_md: str) -> None:
    """TC-T31-DT-001 [DT/信息缺失] 扫描不可读或空章节包绝不调用 AI（零 Token 浪费）。"""
    fake = FakeStructuredAIClient([])
    bundle = _bundle(sections_md=sections_md, is_readable=is_readable, mode="unreadable_scanned" if not is_readable else "no_dataset_signal")
    res = extract_datasets_from_section(bundle, fake, retry_wait_seconds=0.0)
    assert fake.calls == []
    assert res.has_dataset is False
    assert res.datasets == []


def test_tc_t31_eg_001_hallucinated_url_not_in_input_blocked_and_corrected() -> None:
    """TC-T31-EG-001 [EG/信息缺失] 模型擅自编造原文未出现的 URL 被零幻觉代码门禁拦截并驱动纠错。"""
    bundle = _bundle(sections_md="We test on ETTh1 without giving any URL in this section.", repo_url="")
    hallucinated = _valid_payload(access_url="https://github.com/invented-user/ETTh1.csv", source_repo="")
    corrected = _valid_payload(acquisition_type="manual_or_unknown", access_url="", source_repo="")

    fake = FakeStructuredAIClient([hallucinated, corrected])
    res = extract_datasets_from_section(bundle, fake, max_retries=3, retry_wait_seconds=0.0)
    assert len(fake.calls) == 2
    assert res.datasets[0].access_url == ""


def test_tc_t31_eg_002_persistent_hallucinated_url_raises_ai_validation_error() -> None:
    """TC-T31-EG-002 [EG/信息缺失] 连续 3 次均编造原文不存在的 URL，彻底拦截抛出 AIValidationError。"""
    bundle = _bundle(sections_md="We test on ETTh1 without any URL.", repo_url="")
    hallucinated = _valid_payload(access_url="https://github.com/madeup/etth1.csv", source_repo="")
    fake = FakeStructuredAIClient([hallucinated, hallucinated, hallucinated])

    with pytest.raises(AIValidationError, match="未在输入原文"):
        extract_datasets_from_section(bundle, fake, max_retries=3, retry_wait_seconds=0.0)
    assert len(fake.calls) == 3


# ---------------------------------------------------------------------------
# 3. [信息矛盾] DT 判定表：宣称直链但链接实为代码仓库根；同论文同数据集两处冲突链接
# ---------------------------------------------------------------------------


def test_tc_t31_dt_002_direct_download_pointing_to_git_repo_root_flags_conflict() -> None:
    """TC-T31-DT-002 [DT/信息矛盾] 标注 direct_download 但链接实为裸 Git 仓库主页时标注分支冲突。"""
    repo_root = "https://github.com/thuml/TimeXer"
    bundle = _bundle(sections_md=f"Dataset code is at {repo_root}.", repo_url=repo_root)
    fake = FakeStructuredAIClient([
        _valid_payload(acquisition_type="direct_download", access_url=repo_root, source_repo=repo_root)
    ])
    res = extract_datasets_from_section(bundle, fake, retry_wait_seconds=0.0)
    assert len(res.conflicts) == 1
    assert "代码仓库" in res.conflicts[0]


def test_tc_t31_dt_003_same_dataset_two_conflicting_urls_in_one_paper_flagged() -> None:
    """TC-T31-DT-003 [DT/信息矛盾] 同篇论文为同一数据集提取出两处不同下载链接时显式记录冲突。"""
    u1 = "https://drive.google.com/drive/folders/v1"
    u2 = "https://huggingface.co/datasets/org/etth1-v2"
    bundle = _bundle(sections_md=f"Body lists {u1}, Appendix lists {u2}.", repo_url="")
    payload = {
        "paper_id": "oa_W1",
        "paper_title": "Informer",
        "venue": "AAAI",
        "year": 2021,
        "has_dataset": True,
        "datasets": [
            {
                "name": "ETTh1", "aliases": [], "acquisition_type": "direct_download",
                "access_url": u1, "access_method": "正文链接", "source_repo": "", "evidence": "Body lists link 1.",
            },
            {
                "name": "ETT-h1", "aliases": [], "acquisition_type": "direct_download",
                "access_url": u2, "access_method": "附录链接", "source_repo": "", "evidence": "Appendix lists link 2.",
            },
        ],
    }
    fake = FakeStructuredAIClient([payload])
    res = extract_datasets_from_section(bundle, fake, retry_wait_seconds=0.0)
    assert any("冲突链接" in c for c in res.conflicts)


# ---------------------------------------------------------------------------
# 4. [异常输出] BVA/EG：首轮错格式回喂修正（1次/2次修正成功，3次全错抛 422 AIValidationError）
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_first_output",
    [
        "{not valid json",
        _valid_payload(access_url="https://example.com/fake.csv"),
        _valid_payload(acquisition_type="invalid_branch"),
        {"paper_id": "oa_W1", "has_dataset": True},  # 缺必填字段
    ],
)
def test_tc_t31_eg_003_malformed_model_output_intercepted_and_corrected(bad_first_output: Any) -> None:
    """TC-T31-EG-003 [EG/异常输出] 首轮非法 JSON/占位符 URL/非法枚举/缺字段被拦截并重试修正成功。"""
    fake = FakeStructuredAIClient([bad_first_output, _valid_payload()])
    res = extract_datasets_from_section(_bundle(), fake, max_retries=3, retry_wait_seconds=0.0)
    assert len(fake.calls) == 2
    assert res.datasets[0].name == "ETTh1"


@pytest.mark.parametrize("max_retries", [1, 3])
def test_tc_t31_bva_001_exhausted_validation_retries_raises_ai_validation_error(max_retries: int) -> None:
    """TC-T31-BVA-001 [BVA/异常输出] 达到 max_retries 边界 (1 / 3) 仍非法时抛出 AIValidationError。"""
    fake = FakeStructuredAIClient(["{broken"] * max_retries)
    with pytest.raises(AIValidationError):
        extract_datasets_from_section(_bundle(), fake, max_retries=max_retries, retry_wait_seconds=0.0)
    assert len(fake.calls) == max_retries


# ---------------------------------------------------------------------------
# 5. [服务超时] ST 状态转换：瞬时超时重试恢复 & 连续 3 次超时抛出 AIServiceTimeoutError
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "transient_exc",
    [httpx.ReadTimeout("llm timeout"), TimeoutError("socket timeout")],
)
def test_tc_t31_st_001_llm_transient_timeout_recovers_within_3_retries(transient_exc: Exception) -> None:
    """TC-T31-ST-001 [ST/服务超时] 模拟范围：FakeStructuredAIClient 模拟大模型超时，不消耗真实 API 额度。"""
    fake = FakeStructuredAIClient([transient_exc, transient_exc, _valid_payload()])
    res = extract_datasets_from_section(_bundle(), fake, retry_wait_seconds=0.0)
    assert len(fake.calls) == 3
    assert res.datasets[0].name == "ETTh1"


def test_tc_t31_st_002_persistent_llm_timeout_raises_service_timeout_error() -> None:
    """TC-T31-ST-002 [ST/服务超时] 模拟范围：FakeStructuredAIClient 连续 3 次抛 ReadTimeout，不触及真实模型。"""
    fake = FakeStructuredAIClient([httpx.ReadTimeout("t1"), httpx.ReadTimeout("t2"), httpx.ReadTimeout("t3")])
    with pytest.raises(AIServiceTimeoutError, match="超时"):
        extract_datasets_from_section(_bundle(), fake, retry_wait_seconds=0.0)
    assert len(fake.calls) == 3
