# AGENTS.md — TS-MIRROR AI 编程协作规范与工程边界

> 本文件为 **时序预测数据集镜像站（TS-MIRROR）** 的权威 AI 编程规则文件，适用于所有参与本项目开发、调试与测试的 AI 编码助手及开发者。所有代码修改、接口调整与测试验收均须严格遵守本规范。

---

## 1. 项目定位与技术栈规范

TS-MIRROR 采用 **单仓库双入口（Monorepo）+ 单写多读（Single-Writer, Multi-Reader）** 架构：作者本机（`pc_app`）负责论文挖掘、AI 提取、80 GB 暂存限额采集、校验上传与权威清单发布；百度网盘 SVIP（经 `OpenList` 网关挂载）承担 7×24h 持久化中转；实验室服务器（`lab_app`）免翻墙只读消费。

| 层级 | 强制技术选型与版本规范 | 严禁偏离项 |
| :--- | :--- | :--- |
| **运行环境** | Python `3.13`（业务主虚拟环境 `.venv`）；独立 Conda 构建环境 `D:\conda_envs\ts_builder`（Python `3.10`，CPU 版科学计算依赖） | 严禁在 `exec_code_build` 中临时 `pip install` 污染主 `.venv` |
| **Web 与 API 层** | `FastAPI` + `Pydantic v2` + `fastapi-problem`（严格遵循 **RFC 9110 + RFC 9457** `application/problem+json`） | 严禁自定义 `{code, msg, data}` 私有错误外壳 |
| **前端 UI 层** | 服务端模板 `Jinja2` + 本地离线 `Tailwind CSS` / `DaisyUI 4`（`[data-theme="ts-mirror"]` 浅黑青灰主题）+ `HTMX` / `htmx-sse` / `Alpine.js` / `Dagre.js` / `ansi_up` / `Highlight.js` / `Lucide` | 严禁引入任何外网 CDN 链接；严禁使用磨砂玻璃（`backdrop-filter`）；严禁引入 React/Vue 构建链 |
| **AI 与编排层** | `Instructor`（强制 Pydantic Schema + `max_retries=3`）+ OpenAI 兼容协议 + `LangGraph`（`StateGraph` 12 节点 + `SqliteSaver`）+ `ddgs` 公开检索 | 严禁自由文本正则解析大模型输出；严禁跨论文/跨任务共享对话历史（必须 `len(messages) == 2`） |
| **数据采集与构建** | `pymupdf4llm`、`PyMuPDF (fitz)`、`MarkdownHeaderTextSplitter`、`httpx[socks]`（支持 HTTP `Range` 206 断点续传）、`tenacity`、`datahugger`、`gdown`、`huggingface_hub`、`GitPython`、`beautifulsoup4/lxml`、`bibtexparser` | 严禁跳过 `%PDF-` 验真、非 HTML 校验或 `CommandSafetyGuard` 命令白名单 |
| **数据与网盘层** | `SQLModel` + `SQLite`（`WAL` 模式 + `PRAGMA foreign_keys = ON`，9 张 3NF 核心表）+ `OpenList`（本地 `127.0.0.1:5244` 挂载百度网盘 SVIP） | 严禁直接手写百度网盘私有 OAuth 协议；严禁局部正则改写 Markdown 导致三文档撕裂 |
| **测试体系** | `pytest` + `respx` + `FastAPI TestClient`，遵循 **ISO/IEC/IEEE 29119-2 / 29119-3 / 29119-4** 与 TDD（Red → Green → Gate） | 严禁单元测试直连真实外网大模型或真实百度网盘（真网冒烟仅限 `@pytest.mark.live_llm`） |

---

## 2. 目录规范与模块单向依赖禁令

```text
ts_dataset_mirror/
├── AGENTS.md                 # 本规则文件（仓库根目录权威约束）
├── pyproject.toml            # 依赖、pytest 与告警过滤配置
├── shared/                   # 双端共享核心层（严禁反向导入 pc_app 或 lab_app）
│   ├── schemas.py            # 核心 8 字段 DatasetDTO、AI 固定 JSON Schema、12 项标准领域枚举
│   ├── normalizer.py         # 确定性名称归一化与 Slug 转换
│   ├── openlist_client.py    # StorageAdapter 抽象与 OpenListClient 流式适配
│   ├── config.py             # 环境变量读取、动态 VPN 代理与 HttpClientFactory
│   ├── errors.py             # RFC 9457 Problem 异常注册器
│   └── static/               # 100% 本地离线 CSS 与 vendor/*.min.js
├── pc_app/                   # 端一：作者本机写入管理端（仅绑定 127.0.0.1:8000）
│   ├── main.py / db.py / scheduler.py
│   ├── pipeline/             # M1~M5 核心业务管线（采集/切分/提取/去重/状态机/下载构建/补全/同步）
│   ├── routes/               # papers / datasets / batches / settings / pages REST 与 HTMX 路由
│   └── web/templates/        # Jinja2 6 页模板、局部片段与三份同步 Markdown 模板
├── lab_app/                  # 端三：实验室只读消费端（仅绑定 127.0.0.1:8100）
│   ├── main.py / catalog_service.py / pull_service.py / templates/
├── workspace_data/           # 运行期本地数据（db/、raw_pdfs/、staging_datasets/、docs/，不提交业务数据）
├── scripts/                  # 启动脚本（run_pc.ps1、run_lab.sh）
└── tests/                    # 单元/集成/E2E 自动化测试与 ISO 29119-3 总账（TEST_RECORD.md）
```

### 硬性模块依赖方向
1. **单向依赖**：`pc_app → shared`、`lab_app → shared`。
2. **只读绝对隔离**：**`lab_app/` 严禁导入任何 `pc_app` 模块**（由 `test_lab_catalog_api.py` 通过 Python AST 自动扫描强检），确保实验室端可独立只读部署且无写数据库/无外网采集依赖。
3. **公共测试边界（Seam-1 ~ Seam-8）**：业务测试仅针对 [architecture.md](file:///D:/020_university/web全栈/architecture.md) 定义的 8 大公共 Seam 编写，不得耦合私有辅助函数。

---

## 3. 修改边界（可修改范围 · 禁用操作 · 公共接口变更流程）

### 3.1 可修改范围约定

| 目录 / 文件范围 | 允许 AI 修改权限 | 必须满足的前置/后置条件 |
| :--- | :--- | :--- |
| `pc_app/pipeline/`、`pc_app/routes/`、`lab_app/` | **允许修改** | 必须先在 `tests/` 补充失败测试（Red），修改后通过对应单元/集成测试（Green），不写冗余防御性样板代码 |
| `pc_app/web/templates/`、`shared/static/css/ts-mirror.css` | **允许修改** | 严禁破坏离线无 CDN、浅黑青灰实色按钮（`.btn-solid`）与无磨砂玻璃规范 |
| `shared/schemas.py`、`shared/errors.py`、`pc_app/db.py` | **受控修改（公共契约层）** | 必须严格执行 **§3.3 公共接口变更 5 步流程**，并补充向后兼容迁移与双端回归 |
| `tests/` 与 `tests/TEST_RECORD.md` | **允许新增与补充** | 只允许新增用例、修正过时规格或补充执行记录；严禁删除/弱化已有回归测试 |
| `shared/static/vendor/`、`pyproject.toml` | **谨慎修改** | 新增依赖或前端离线库须先说明必要性并确认无外网运行时请求 |
| `.env`、`workspace_data/db/mirror.db`、`workspace_data/staging_datasets/` | **禁止修改与提交** | 属于运行期本地凭据与真实数据，严禁在代码/测试中读写生产库或提交至 Git |

### 3.2 绝对禁用操作清单
1. **凭据与网络安全禁令**：
   - 严禁在源码、测试或文档示例中硬编码 API Key、OpenList 密码或百度网盘 Token（系统**仅允许** `TSM_OPENLIST_PASSWORD` 与 `TSM_LLM_API_KEY` 通过环境变量注入）。
   - 严禁将 `pc_app`、`lab_app` 或 `OpenList` 默认监听地址修改为 `0.0.0.0`（必须强制回环 `127.0.0.1`）。
2. **安全与合规护栏禁令**：
   - 严禁削弱、绕过或注释 `CommandSafetyGuard` 命令白名单，严禁在 `exec_code_build` 中放行 `rm -rf`、路径穿越 `..`、管道执行 `curl|sh` 或链式 `;` 命令。
   - 严禁编写任何绕过实名登录墙（如 PhysioNet）、付费墙、账号鉴权（如 Kaggle）或 CAPTCHA 验证码的爬虫脚本；遇此类站点必须早拦截并记录待人工处理。
3. **数据一致性与内存安全禁令**：
   - 严禁破坏防撕裂顺序（入库必须「先传实体核验大小 → 再覆写 `catalog.json` 与三文档」；删除必须「先删本地库 → 先覆写网盘清单 → 最后删网盘实体」）。
   - 严禁对大数据集文件调用整文件读入内存的 `Path.read_bytes()`（上传与实验室流式下载必须采用分块流式传输，防止 GB 级 OOM）。
   - 严禁在 `BatchJob.status == 'running'` 期间执行强制删批次或清空暂存目录（必须返回 `409` / `503` 保护现场）。
4. **研发流程禁令**：
   - 严禁跳过红灯测试直接修改核心业务逻辑；严禁为了“让测试变绿”而删改断言、屏蔽报错或用 Mock 空桩（如 `lambda: None`）掩盖未实现的真实功能。

### 3.3 公共接口与数据模型变更 5 步流程
凡涉及修改 `shared/schemas.py`、`shared/errors.py`、`pc_app/db.py` 表结构、HTTP REST 路径/请求字段/RFC 9457 错误码、`catalog.json` 跨端契约或 8 大 Seam 签名，必须严格按以下 5 步执行：

1. **契约先行（改文档）**：先更新上游设计文档（[architecture.md](file:///D:/020_university/web全栈/architecture.md) 数据字典/架构图、[api.md](file:///D:/020_university/web全栈/api.md) 请求字段/返回值/错误码、[ai-design.md](file:///D:/020_university/web全栈/ai-design.md) Schema），明确变更范围与影响面。
2. **兼容迁移（护存量）**：若涉及 SQLite 表加列，必须在 `pc_app/db.py` 的 `init_db()` 中通过 `PRAGMA table_info(...)` 实现幂等 `ALTER TABLE` 自动补列，确保作者本机存量 `mirror.db` 零数据损失升级；若涉及 `catalog.json` 增字段，必须设安全默认值兼容旧版 `lab_app`。
3. **红灯锁定（先写测试 `[Red]`）**：按 ISO/IEC/IEEE 29119-4（`EP / BVA / DT / ST / EG`）与五类考查项（正常输入 / 信息缺失 / 信息矛盾 / 异常输出 / 服务超时）编写对应契约与跨层集成测试，先运行确认红灯。
4. **精简实现（过测试 `[Green]`）**：同步修改公共模型、服务端路由、前端模板与实验室只读适配层，保证不遗漏任一调用方。
5. **全仓回归与归档（放行 `[Gate]`）**：运行全仓离线回归 `pytest tests/unit tests/integration -m "not live_llm" -q -p no:cacheprovider`，确认 **0 Failed / 0 Warnings**，并在 [TEST_RECORD.md](file:///D:/020_university/web全栈/ts_dataset_mirror/tests/TEST_RECORD.md) 登记本次测试记录与失败修复分析后方可提交。

---

## 4. 人机协作分工约定（典型工作流示例）

本项目采用 **“AI 高速生成切片代码与自动化测试 + 开发者把关业务契约、字段约束、环境配置与真机端到端验收”** 的协作模式：

| 协作环节 | AI 助手负责 | 开发者负责核对与验收 |
| :--- | :--- | :--- |
| **接口与契约开发** | 按 [api.md](file:///D:/020_university/web全栈/api.md) 生成 FastAPI 路由、Pydantic v2 请求/响应 Schema、RFC 9457 异常封装与单元测试 | 逐列核对 9 张表字段长度/非空约束（如 `DATASETS` 15 列全非空、`FAILURE_LOGS.item_id` 强非空），检查请求字段命名、状态码与错误处理语义 |
| **AI 编排与采集器** | 生成 `Instructor` 结构化 Prompt、`LangGraph` 12 节点状态机、五层落地页解析器与 `FakeAI`/`respx` 离线测试 | 核查零幻觉白名单与安全护栏，配置环境变量（`TSM_LLM_API_KEY`、`TSM_OPENLIST_PASSWORD`）、本机代理端口与 `D:\conda_envs\ts_builder` Conda 环境 |
| **前端页面与交互** | 按 [ui-design.md](file:///D:/020_university/web全栈/ui-design.md) 像素红线拼装 DaisyUI/HTMX 模板与交互脚本 | 浏览器实测页面滚动视差、按钮高亮、实盘采集日志与进度条，反馈真实卡顿或按钮静默问题驱动 AI 闭环修复 |
| **测试与发布验收** | 编写 ISO 29119-4 单元/集成/跨层业务审计测试并维护 `TEST_RECORD.md` | 审查测试是否用 Mock 掩盖真实路径，执行 `pytest` 回归并完成真实网盘/OpenList/实验室三端联调 |

---

## 5. 规则执行证据（规则如何真实影响代码与测试）

以下 **5 条真实执行证据** 均来自本项目开发与实测运行记录，对应真实源码与 [TEST_RECORD.md](file:///D:/020_university/web全栈/ts_dataset_mirror/tests/TEST_RECORD.md) 归档用例：

### 证据 1：规则「ISO 29119-4 判定表 + TDD 红绿门禁」→ 真实捕获 Schema 逻辑漏洞与断点续传缓冲 Bug
- **触发规则**：§3.3 第 3 步（强制 `DT` 判定表与先红后绿）。
- **实际影响（案例 A — 契约漏洞）**：在编写 `tests/unit/test_normalizer_and_schemas.py` 用例 **`TC-T02-DT-001`** 时，按 29119-4 判定表穷举 `has_dataset × datasets` 全部 4 种组合，实测红灯暴露出 `shared/schemas.py` 原本只校验了 `has_dataset=False & datasets 非空`，遗漏了 **`has_dataset=True & datasets=[]`** 的反向矛盾；随即为 `PaperDatasetExtractionResult` 补齐双向 `model_validator` 校验并全绿。
- **实际影响（案例 B — 续传尾块丢失）**：在实现大文件防 `SSL UNEXPECTED_EOF` 断点续传并编写 `tests/unit/test_download_progress_and_resume.py` 用例 **`TC-DL-EP-001`** 时，测试模拟中途断流后比对拼合字节失败，精准暴露出 `httpx` 的 `resp.iter_bytes(chunk_size=131072)` 会在内部攒满 128 KiB 才吐出导致异常前已收到的尾块丢失、`.part` 偏移退回 0；将 `pc_app/pipeline/acquirers.py` 改为默认零缓冲 `resp.iter_bytes()` 后立即修复通过。

### 证据 2：规则「公共接口变更 5 步流程 + 数据库兼容迁移 + 单源强同步」→ 零数据损失升级 80 GB 引擎
- **触发规则**：§3.3 第 1–2 步（改库前先改文档 + `PRAGMA table_info` 幂等迁移）与 §3.2 单源一致性禁令。
- **实际影响**：Phase 8 从固定 5 份升级为 80 GB 动态容量批次引擎并新增 `BatchJob.max_batch_bytes`、`BatchJob.staged_bytes` 与 `BatchItem.staged_artifact` 时，先同步修订 `architecture.md` / `api.md`，随后在 `pc_app/db.py` `init_db()` 中加入幂等 `ALTER TABLE` 补列逻辑，保护已有 `workspace_data/db/mirror.db` 零重建升级；同时在 `pc_app/routes/pages.py` 实现一键清空历史批次（`clear_batch_history=True`）时，严格遵守单源一致性规则，将失去失败日志外键关联的 `failed` 数据集复原为 `pending` 并重渲染三文档，避免触发 `DocSyncConsistencyError`（由 `TC-T83-EP-003` 固化）。

### 证据 3：规则「只读绝对隔离 + 零公网暴露 + 零硬编码凭据 + 命令安全白名单」→ 自动化安全拦截
- **触发规则**：§2 单向依赖禁令与 §3.2 安全禁令。
- **实际影响**：
  - `tests/integration/test_lab_catalog_api.py`（`TC-T71-EP-001~004`）使用 Python AST 静态遍历 `lab_app/` 全部源码，以自动化门禁锁死零 `pc_app` 导入；
  - `tests/integration/test_e2e_golden_and_security_gate.py`（`TC-T73-EG-001`）扫描 `shared/config.py`、`scripts/run_pc.ps1`、`scripts/run_lab.sh` 及全仓源码，强制验证默认回环 `127.0.0.1`、零 `0.0.0.0`、零硬编码密钥（仅 `TSM_OPENLIST_PASSWORD` 与 `TSM_LLM_API_KEY` 走环境变量）；
  - `pc_app/pipeline/acquirers.py` 的 `CommandSafetyGuard`（26 条用例 `test_code_build_and_safety.py`）在真实运行中当场拦截了 AI 对仓库生成的带 `;` 链式 `python -c` 命令，阻止未审计命令在宿主执行。

### 证据 4：规则「禁止用 Mock 空桩掩盖未实现路径」→ 跨层业务审计一次挖出并修复 8 个真实 Bug
- **触发规则**：§3.2 第 4 项（研发流程禁令，严禁以 Mock 空桩敷衍真实业务闭环）。
- **实际影响**：在全仓已有 620+ 条单测全绿的情况下，严格按本规则新增跨层端到端审计套件 `tests/integration/test_business_audit_bugs.py`（**`AUDIT-BUG-001~008`**），不 Mock 中间业务层、直接沿真实 HTTP 与前端表单验证闭环，一次挖出并彻底修复 8 个真实缺陷：详情页点击「重下」仅改状态未排队批次、详情页编辑弹窗漏暴露 `access_url`/`acquisition_type`、`from-url` `run_immediately=True` 挂着 `lambda: None` 空桩、活跃批次缺少 `409` 并发锁、`lab_app` 流式下载使用 `read_bytes()` 存在大文件 OOM 风险、3 处按钮静默无 Toast 反馈、以及 `PUT /api/datasets/{id}` 允许误清空 `direct_download` 链接。

### 证据 5：规则「现场真实故障必须转化为防回归用例并归档」→ 9 条故障回归锁死生产边界
- **触发规则**：§3.3 第 5 步（故障修复必须固化测试并记入 `TEST_RECORD.md`）。
- **实际影响**：针对 2026-12-31 真实采集与入库现场暴露的问题，新增 9 条 `test_incident_*` 回归用例（归档于 `tests/TEST_RECORD.md` 末尾），代码层面落地 6 项硬护栏：① 论文 ID 与标题强制以本地元数据为准，禁止被 AI 输出覆盖；② 拦截 NOAA 单站点分片 CSV 误当全球全集；③ 限制 Zenodo API 超时边界不堕入无限等待；④ `OpenListClient.upload_file` 彻底移除 `Path.read_bytes()` 改为失败可回卷的分块流式上传；⑤ 运行中批次禁止触发清理（返回 `409` / `503`）；⑥ 单项失败同步受网盘短暂抖动影响时不中断同批后续条目。至此全仓离线自动化回归达 **648 条 100% 通过（0 Failed / 0 Warnings）**。
