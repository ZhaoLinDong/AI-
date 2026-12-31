from __future__ import annotations

from typing import Literal, get_args

from pydantic import BaseModel, Field, field_validator, model_validator

AcquisitionType = Literal["direct_download", "code_build", "manual_or_unknown"]
DatasetStatus = Literal["pending", "running", "downloaded", "failed"]
DownloadTool = Literal["httpx", "datahugger", "gdown", "huggingface_hub", "gitpython"]
StandardTsDomain = Literal[
    "能源与电力",
    "智能交通",
    "气象与气候",
    "金融与经济",
    "工业与设备",
    "医疗健康",
    "云与运维",
    "零售与需求",
    "水文与环境",
    "城市人流",
    "通信网络",
    "通用基准",
]
STANDARD_TS_DOMAINS: tuple[str, ...] = get_args(StandardTsDomain)

_PLACEHOLDER_URL_MARKERS = ("example.com", "your-repo", "placeholder", "xxx.com", "http://...")


class ExtractedDatasetItem(BaseModel):
    name: str = Field(..., min_length=1, max_length=128)
    aliases: list[str] = Field(default_factory=list)
    acquisition_type: AcquisitionType
    access_url: str = Field(default="", max_length=1024)
    access_method: str = Field(..., min_length=2, max_length=512)
    source_repo: str = Field(default="", max_length=512)
    evidence: str = Field(..., min_length=5, max_length=1000)

    @field_validator("access_url", "source_repo")
    @classmethod
    def reject_placeholder_urls(cls, value: str) -> str:
        stripped = value.strip()
        lowered = stripped.lower()
        if any(marker in lowered for marker in _PLACEHOLDER_URL_MARKERS):
            raise ValueError(f"检测到占位符或疑似编造的 URL: {stripped}")
        return stripped

    @model_validator(mode="after")
    def validate_acquisition_consistency(self) -> ExtractedDatasetItem:
        if self.acquisition_type == "direct_download" and not self.access_url:
            raise ValueError("acquisition_type 为 direct_download 时必须提供非空 access_url")
        return self


class PaperDatasetExtractionResult(BaseModel):
    paper_id: str
    paper_title: str
    venue: str
    year: int = Field(..., ge=1900, le=2100)
    has_dataset: bool
    datasets: list[ExtractedDatasetItem] = Field(default_factory=list)
    conflicts: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_has_dataset_consistency(self) -> PaperDatasetExtractionResult:
        if not self.has_dataset and self.datasets:
            raise ValueError("has_dataset 为 False 时 datasets 必须为空，存在信息矛盾")
        if self.has_dataset and not self.datasets:
            raise ValueError("has_dataset 为 True 时 datasets 不能为空，存在信息矛盾")
        return self


class BatchTaskPlanItem(BaseModel):
    dataset_id: int
    slug: str = Field(..., pattern=r"^[a-z0-9][a-z0-9_-]{0,126}$")
    branch_type: Literal["direct_download", "code_build"]
    source_url: str = Field(..., min_length=8)
    download_tool: DownloadTool
    expected_extensions: list[str] = Field(
        default_factory=lambda: [
            ".csv", ".tsv", ".npz", ".npy", ".parquet", ".zip", ".tar.gz", ".tgz", ".gz",
            ".ts", ".h5", ".hdf5", ".xlsx", ".xls", ".json", ".txt", ".dat", ".arff", ".mat", ".7z",
        ]
    )
    target_mirror_dir: str = Field(..., pattern=r"^/ts_dataset_mirror/datasets/[a-z0-9_-]+/$")
    plan_rationale: str = Field(..., max_length=256)


class BatchExecutionPlan(BaseModel):
    batch_id: str
    tasks: list[BatchTaskPlanItem] = Field(..., min_length=1)


class BuildCommandPlan(BaseModel):
    working_subdir: str = Field(default=".")
    commands: list[str] = Field(..., min_length=1, max_length=5)
    expected_output_relpath: str
    requires_network: bool = Field(default=True)


class HtmlLinkSelection(BaseModel):
    selected_url: str = Field(default="", max_length=1024)
    action: Literal["download_file", "follow_page", "none"]
    rationale: str = Field(default="", max_length=256)


class DatasetEnrichment(BaseModel):
    dataset_id: int
    domain: StandardTsDomain
    summary: str = Field(..., min_length=35, max_length=160)


class PaperRefDTO(BaseModel):
    paper_id: str
    title: str
    venue: str
    year: int


class DatasetDTO(BaseModel):
    dataset_id: int
    slug: str
    name: str
    aliases: list[str] = Field(default_factory=list)
    normalized_name: str = ""
    normalized_aliases: list[str] = Field(default_factory=list)
    acquisition_type: AcquisitionType
    access_url: str = ""
    access_method: str
    status: DatasetStatus
    mirror_path: str = ""
    downloaded_at: str = "1970-01-01T00:00:00+08:00"
    file_size: int = 0
    sha256: str = ""
    domain: str = "待补全"
    summary: str = ""
    source_papers: list[PaperRefDTO] = Field(default_factory=list)
    updated_at: str = ""


class CatalogJson(BaseModel):
    schema_version: str = "1.0"
    generated_at: str
    total_datasets: int
    downloaded_count: int
    datasets: list[DatasetDTO] = Field(default_factory=list)
