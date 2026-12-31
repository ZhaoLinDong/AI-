from __future__ import annotations

import re
from typing import Any, Protocol, TypeVar

import httpx
import instructor
import openai
from pydantic import BaseModel, ValidationError
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_fixed

from pc_app.pipeline.pdf_processor import SectionBundleDTO
from shared.config import AppSettings, HttpClientFactory, MissingConfigError, ProxyConfig
from shared.normalizer import normalize_name
from shared.schemas import PaperDatasetExtractionResult

T = TypeVar("T", bound=BaseModel)

_BARE_GIT_REPO_RE = re.compile(
    r"^https?://(?:www\.)?(?:github|gitlab)\.com/[^/\s]+/[^/\s]+/?$",
    re.IGNORECASE,
)

M2_SYSTEM_PROMPT = """你是严谨的时间序列预测科研文献数据挖掘专家。
你的唯一任务是：根据提供的一篇论文的精选章节内容、PDF 嵌入超链接映射表及配套代码仓库 README 摘录，提取该论文实际用于实验评测的所有时间序列数据集，并严格按给定 JSON Schema 输出。

必须遵守的硬性规则：
1. 【零幻觉禁令】所有数据集名称、access_url、source_repo、evidence 必须 100% 来源于输入文本或超链接映射表。严禁凭记忆补全论文中未出现的 URL；找不到真实下载链接时 access_url 必须输出空字符串 ""。
2. 【拆分细粒度】若论文列举了同一家族的独立子集（如 ETTh1、ETTh2、ETTm1、ETTm2 或 PEMS03/04/07/08），应按独立数据集条目分别列出，并在 aliases 中保留其常见变体名。
3. 【获取分支判别】
   - 有明确直链、Google Drive、HuggingFace、Zenodo、官网下载页 → direct_download；
   - 明确说明需要 clone 仓库并运行预处理/生成脚本构建数据 → code_build；
   - 仅提及数据集名称而未给出任何链接或构建指引 → manual_or_unknown。
4. 【排除非数据集项】严禁将对比基线模型（如 Informer、PatchTST、ARIMA）、评估指标（MSE/MAE）或合成玩具正弦波当作公开数据集提取。
5. 【单篇隔离】只分析当前输入的这一篇论文，忽略任何外部假设。"""


class AIValidationError(ValueError):
    pass


class AIServiceTimeoutError(RuntimeError):
    pass


class StructuredAIClient(Protocol):
    def create(
        self,
        *,
        response_model: type[T],
        messages: list[dict[str, str]],
        max_retries: int = 3,
        temperature: float = 0.0,
    ) -> T: ...


class InstructorAIClient:
    def __init__(self, *, client: Any, http_client: httpx.Client, model: str) -> None:
        self._client = client
        self._http_client = http_client
        self.model = model

    def create(
        self,
        *,
        response_model: type[T],
        messages: list[dict[str, str]],
        max_retries: int = 3,
        temperature: float = 0.0,
    ) -> T:
        return self._client.chat.completions.create(
            model=self.model,
            response_model=response_model,
            messages=messages,
            max_retries=max_retries,
            temperature=temperature,
        )

    def close(self) -> None:
        self._http_client.close()


class AIProviderFactory:
    @staticmethod
    def create_client(
        *,
        api_key: str,
        base_url: str = "https://api.deepseek.com/v1",
        model: str = "deepseek-chat",
        use_proxy: bool = False,
        proxy_cfg: ProxyConfig | None = None,
        timeout: float = 60.0,
    ) -> InstructorAIClient:
        if not api_key.strip():
            raise MissingConfigError("缺少大模型 API Key，请先在系统环境变量中配置 TSM_LLM_API_KEY。")
        channel = "overseas" if use_proxy else "domestic"
        http_client = HttpClientFactory.build_client(
            channel,
            proxy_cfg=proxy_cfg if use_proxy else None,
            timeout=timeout,
        )
        raw_openai = openai.OpenAI(api_key=api_key, base_url=base_url, http_client=http_client)
        patched = instructor.from_openai(raw_openai, mode=instructor.Mode.JSON)
        return InstructorAIClient(client=patched, http_client=http_client, model=model)

    @classmethod
    def from_env(
        cls,
        settings: AppSettings | None = None,
        *,
        proxy_cfg: ProxyConfig | None = None,
        timeout: float = 60.0,
    ) -> InstructorAIClient:
        cfg = settings or AppSettings()
        return cls.create_client(
            api_key=cfg.llm_api_key,
            base_url=cfg.llm_base_url,
            model=cfg.llm_model,
            use_proxy=cfg.llm_use_proxy,
            proxy_cfg=proxy_cfg,
            timeout=timeout,
        )


def _assert_urls_grounded(result: PaperDatasetExtractionResult, bundle: SectionBundleDTO) -> None:
    grounded_haystack = "\n".join(
        [bundle.sections_md, bundle.repo_url, *(link.uri for link in bundle.embedded_links)]
    )
    for ds in result.datasets:
        for field_name, url in (("access_url", ds.access_url), ("source_repo", ds.source_repo)):
            if url and url not in grounded_haystack:
                raise ValueError(f"{ds.name}.{field_name} ({url}) 未在输入原文或超链接表中出现，疑似模型幻觉")


def _detect_extraction_conflicts(result: PaperDatasetExtractionResult) -> list[str]:
    conflicts: list[str] = []
    seen_urls_by_key: dict[str, set[str]] = {}
    for ds in result.datasets:
        if ds.acquisition_type == "direct_download" and _BARE_GIT_REPO_RE.match(ds.access_url):
            conflicts.append(
                f"数据集 {ds.name} 标注为 direct_download，但链接 {ds.access_url} 指向代码仓库根目录，疑似 code_build 分支冲突"
            )
        key = normalize_name(ds.name)
        if key and ds.access_url:
            urls = seen_urls_by_key.setdefault(key, set())
            urls.add(ds.access_url)
    for key, urls in seen_urls_by_key.items():
        if len(urls) > 1:
            conflicts.append(f"数据集 {key} 在同篇论文中出现多处冲突链接: {', '.join(sorted(urls))}")
    return conflicts


def extract_datasets_from_section(
    bundle: SectionBundleDTO,
    ai_client: StructuredAIClient,
    *,
    max_retries: int = 3,
    retry_wait_seconds: float = 0.5,
) -> PaperDatasetExtractionResult:
    if (
        not bundle.is_readable
        or bundle.extraction_mode in ("unreadable_scanned", "no_dataset_signal")
        or not bundle.sections_md.strip()
    ):
        return PaperDatasetExtractionResult(
            paper_id=bundle.paper_id,
            paper_title=bundle.paper_title,
            venue=bundle.venue,
            year=bundle.year,
            has_dataset=False,
            datasets=[],
        )

    transport_errors = (TimeoutError, httpx.TimeoutException, openai.APITimeoutError, openai.RateLimitError)
    last_validation_error: Exception | None = None

    for attempt_idx in range(max_retries):
        user_content = bundle.sections_md
        if last_validation_error is not None:
            user_content = f"{bundle.sections_md}\n\n[上次输出校验未通过，请严格修正]: {last_validation_error}"

        # 严格单篇零历史独立会话：每次强制构造仅含 [system, user] 两条消息
        messages = [
            {"role": "system", "content": M2_SYSTEM_PROMPT},
            {"role": "user", "content": user_content},
        ]

        retrying = Retrying(
            stop=stop_after_attempt(3),
            wait=wait_fixed(retry_wait_seconds),
            retry=retry_if_exception_type(transport_errors),
            reraise=True,
        )
        try:
            result: PaperDatasetExtractionResult | None = None
            for t_attempt in retrying:
                with t_attempt:
                    result = ai_client.create(
                        response_model=PaperDatasetExtractionResult,
                        messages=messages,
                        max_retries=1,
                        temperature=0.0,
                    )
            assert result is not None
            # 关联键和书目信息由本地论文记录确定，模型未必知道本库的 paper_id。
            result = result.model_copy(update={
                "paper_id": bundle.paper_id,
                "paper_title": bundle.paper_title,
                "venue": bundle.venue,
                "year": bundle.year,
            })
            _assert_urls_grounded(result, bundle)
            conflicts = _detect_extraction_conflicts(result)
            if conflicts:
                result = result.model_copy(update={"conflicts": conflicts})
            return result
        except transport_errors as exc:
            raise AIServiceTimeoutError(f"大模型提取服务超时或限流（重试 3 次失败）: {exc}") from exc
        except (ValidationError, ValueError) as exc:
            last_validation_error = exc
            if attempt_idx + 1 >= max_retries:
                raise AIValidationError(f"AI 输出连续 {max_retries} 次校验失败: {exc}") from exc

    raise AIValidationError(f"AI 输出校验失败: {last_validation_error}")
