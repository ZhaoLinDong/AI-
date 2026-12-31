# TS-MIRROR 测试执行记录与缺陷分析总账（ISO/IEC/IEEE 29119-3 / 29119-4）

> **遵循标准**：ISO/IEC/IEEE 29119-2（测试过程）、29119-3（测试文档与日志）、29119-4（测试设计技术：`EP` 等价类 / `BVA` 边界值 / `DT` 判定表 / `ST` 状态转换 / `EG` 错误推测）+ 强制「五类考查项（正常输入 / 信息缺失 / 信息矛盾 / 异常输出 / 服务超时）」。
> **执行汇总（Phase 0 ~ Phase 8 · 含深度业务审计与大文件断点续传/实时进度条升级）**：全仓离线自动化用例 **639 条**（另含 1 条 `@pytest.mark.live_llm` 真网冒烟钩子按规范默认跳过），全部 **Passed / 0 Failed / 0 Warnings**。

## 1. 模块复杂度定级与实际用例数对照表

| 任务点 | 测试模块 | 业务复杂度与高风险定级 | 目标基线 | 实测执行用例数 | 覆盖的 29119-4 技术 | 结论 |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: |
| **T0.1** | `tests/unit/test_rfc9457_errors.py` | 普通接口 + 核心异常基础设施 | 15–30 | **30** | `EP / BVA / DT / EG` | Pass |
| **T0.2** | `tests/unit/test_normalizer_and_schemas.py` | 中等模块 + 核心高风险契约 (+30–50%) | 15–45+ | **92** | `EP / BVA / DT / EG` | Pass |
| **T0.3** | `tests/unit/test_database_schema.py` | 中等模块 + 数据一致性/级联删除 (+30–50%) | 15–45 | **32** | `EP / BVA / DT / ST / EG` | Pass |
| **T0.4** | `tests/unit/test_openlist_and_proxy.py` | 中等功能模块（代理 + 网关适配） | 10–30 | **27** | `EP / BVA / DT / ST / EG` | Pass |
| **T1.1** | `tests/integration/test_doc_sync_render.py` | 中等模块 + 核心单源数据一致性 (+30–50%) | 15–45 | **24** | `EP / BVA / DT / ST / EG` | Pass |
| **T1.2** | `tests/integration/test_anti_tearing_sync.py` | 中等模块 + 数据删除与防撕裂 (+30–50%) | 15–45 | **23** | `EP / BVA / DT / ST / EG` | Pass |
| **T2.1** | `tests/unit/test_paper_fetcher_en.py` | 中等模块 + 预印本过滤/去重/401 免费页码回退 (+30%) | 15–40 | **32** | `EP / BVA / DT / ST / EG` | Pass |
| **T2.2** | `tests/unit/test_paper_fetcher_cn_and_import.py` | 中等功能模块（中文直连/arXiv/导入） | 10–30 | **19** | `EP / BVA / DT / ST / EG` | Pass |
| **T2.3** | `tests/unit/test_pdf_verify_and_parse.py` | 中等功能模块（PDF 验真与解析） | 10–30 | **17** | `EP / BVA / DT / ST / EG` | Pass |
| **T2.4** | `tests/unit/test_section_splitter.py` | 中等功能模块（章节白名单与预算裁剪） | 10–30 | **15** | `EP / BVA / DT / EG` | Pass |
| **T3.1** | `tests/unit/test_ai_extractor.py` | 中等模块 + AI 零幻觉/强契约高风险门禁 | 15–35 | **19** | `EP / BVA / DT / ST / EG` | Pass |
| **T3.2** | `tests/integration/test_dedup_and_trigger.py` | 中等模块 + 代码去重与事务一致性高风险 | 15–40 | **22** | `EP / BVA / DT / ST / EG` | Pass |
| **T3.3** | `tests/integration/test_api_papers_and_dedup.py` | 中等功能模块（M1/M2 HTTP 路由联调） | 10–30 | **13** | `EP / BVA / DT / ST / EG` | Pass |
| **T4.1** | `tests/unit/test_batch_plan_and_graph.py` | 复杂状态机底座（`LangGraph` + `SqliteSaver`） | 15–30 | **15** | `EP / BVA / DT / ST / EG` | Pass |
| **T4.2** | `tests/unit/test_direct_download_and_verify.py` | 中等功能模块（分支 A 下载 + 检查点验真） | 10–30 | **14** | `EP / BVA / DT / ST / EG` | Pass |
| **T4.3** | `tests/unit/test_code_build_and_safety.py` | 中等模块 + 高风险命令安全沙箱 (+30–50%) | 20–35 | **26** | `EP / BVA / DT / ST / EG` | Pass |
| **T4.4** | `tests/integration/test_batch_retry_and_failure_sync.py` | 复杂状态机 + 核心三方一致性高风险链路 | 15–35 | **18** | `EP / BVA / DT / ST / EG` | Pass |
| **T4.5** | `tests/integration/test_staging_empty_gate.py` | 复杂状态机闸门 + 高风险文件清理与 HTTP 路由 | 15–35 | **19** | `EP / BVA / DT / ST / EG` | Pass |
| **T5.1** | `tests/integration/test_ai_enricher.py` | 中等模块 + AI 零幻觉/受控枚举补全高风险链路 | 15–35 | **17** | `EP / BVA / DT / ST / EG` | Pass |
| **T5.2** | `tests/unit/test_scheduler.py` | 普通/中等定时调度基础设施（`APScheduler`） | 10–25 | **17** | `EP / BVA / DT / ST / EG` | Pass |
| **T6.1** | `tests/integration/test_pc_web_apis.py` | 中等/复杂全量 REST 管理接口 + 删除/代理热配置 | 15–35 | **23** | `EP / BVA / DT / ST / EG` | Pass |
| **T6.2** | `tests/integration/test_web_home_ui.py` | 中等功能模块（离线主题基座 + 首屏与 12 域检索） | 10–25 | **11** | `EP / BVA / DT / ST / EG` | Pass |
| **T6.3** | `tests/integration/test_web_detail_ui.py` | 中等功能模块（详情全页 + 4 子 Tab + Markdown 消毒） | 10–25 | **12** | `EP / BVA / DT / ST / EG` | Pass |
| **T6.4** | `tests/integration/test_web_intake_ui.py` | 中等功能模块（3 通道人工入库 + PDF 挖掘预览） | 8–20 | **8** | `EP / DT / ST / EG` | Pass |
| **T6.5** | `tests/integration/test_web_pipeline_and_settings_ui.py` | 中等/复杂监控与双栏设置（DAG + 折叠日志 + SSE + 实时轮询） | 12–25 | **18** | `EP / DT / ST / EG` | Pass |
| **T7.1** | `tests/integration/test_lab_catalog_api.py` | 中等模块 + 离线只读一致性与缓存降级高风险 | 10–25 | **13** | `EP / BVA / DT / ST / EG` | Pass |
| **T7.2** | `tests/integration/test_lab_pull_service.py` | 中等模块 + 文件完整性校验与原子落盘高风险 | 10–25 | **10** | `EP / DT / ST / EG` | Pass |
| **T7.3** | `tests/integration/test_e2e_golden_and_security_gate.py` | 全链路三端解耦 E2E + 15 篇黄金集 + AC-7 安全审计 | 4–10 | **4** (+1 `live_llm`) | `EP / DT / ST / EG` | Pass |
| **T8.1** | `tests/unit/test_landing_resolver_and_capacity.py` | 中等模块 + 学术落地页解析/`datahugger`/Zenodo API/Kaggle拦截/`ts_builder` | 10–25 | **15** | `EP / BVA / DT / ST / EG` | Pass |
| **T8.1+** | `tests/unit/test_html_landing_and_fallbacks.py` | 中等模块 + 五层 HTML 解析（2 跳零幻觉 AI 导航 + 论文仓库 README + HF 基准兜底） | 10–20 | **10** | `EP / BVA / DT / ST / EG` | Pass |
| **T8.2** | `tests/integration/test_capacity_batch_engine.py` | 复杂状态机 + 80 GB 动态容量切批、溢出延后与分段规划防截断 | 7–20 | **8** | `EP / BVA / DT / ST / EG` | Pass |
| **T8.3** | `tests/integration/test_web_pipeline_and_settings_ui.py` | UI 集成增量（80 GB 仪表盘 + 左侧滚动框 + 一键清空批次 + 断电恢复） | 4–10 | **4** | `EP / ST` | Pass |
| **T8.5** | `tests/integration/test_business_audit_bugs.py` | 跨层端到端业务审计回归（专抓 Mock 单测漏过的 8 项真实业务 Bug） | 7–15 | **7** | `EP / DT / ST / EG` | Pass |
| **T8.6** | `tests/unit/test_download_progress_and_resume.py` | 大文件 HTTP Range 断点续传（防 SSL EOF）+ 实时下载进度条 UI/API | 5–10 | **5** | `EP / BVA / DT / ST` | Pass |
| **合计** | **Phase 0 ~ Phase 8（33 模块 · 含业务审计与断点续传）** | — | — | **639** | **全 5 类技术覆盖** | **100% Pass** |

---

## 2. 逐例测试执行记录明细（ISO/IEC/IEEE 29119-3 Test Execution Log）

| 任务点 | 用例编号 (TC-ID) | 例数 | 29119-4 技术 | 考查类别 | 前置条件与测试输入（模拟故障须标明模拟范围） | 预期结果 | 实测结果 | 结论 | 失败原因与修复分析 |
| :--- | :--- | :-: | :---: | :--- | :--- | :--- | :--- | :-: | :--- |
| T0.1 | `TC-T01-EP-001` | 1 | `EP` | 正常输入 | `POST /items` 合法创建、`DELETE /items/1` 删除 | 分别返回 RFC 9110 `201` 含保存体与 `204` 空体 | 201 JSON 与 204 空响应均精准匹配 | Pass | Red 期因 `shared/errors.py` 为空触发 `ImportError`，实现后通过 |
| T0.1 | `TC-T01-EP-002` | 8 | `EP` | 正常输入 | 穷举全部 8 种 RFC 9457 Problem 子类（400/404/409/422/502×2/503/504） | 全部返回 `application/problem+json` 及准确 `type/title/status/instance` | 8/8 状态码、类型 URN、标题与路径实例均一致 | Pass | 无缺陷 |
| T0.1 | `TC-T01-EP-003` | 1 | `EP` | 正常输入 | 请求 `GET /openapi.json` 检查契约定义 | Schema 含 `Problem` 与 `HTTPValidationError`，422 声明 `application/problem+json` | OpenAPI 3.1 契约自动注册完整 | Pass | 复用 `fastapi-problem` 原生 OpenAPI 定制器 |
| T0.1 | `TC-T01-EP-004` | 1 | `EP` | 信息缺失 | 抛出省略 `detail` 与扩展字段的 `InvalidPdfProblem()` | 仅输出必要字段，绝不补造 `existing_dataset_id` 等虚假字段 | 响应无多余虚构字段，`detail` 为空 | Pass | 无缺陷 |
| T0.1 | `TC-T01-EP-005` | 1 | `EP` | 信息缺失 | `POST /items` 提交空对象 `{}` | 返回 `422` RFC 9457 `validation-error` 含 2 处缺字段报错，不补默认值 | 返回 422 且 `len(errors)==2` | Pass | 无缺陷 |
| T0.1 | `TC-T01-DT-001` | 1 | `DT` | 信息矛盾 | 触发 409 `DuplicateDatasetProblem` 携带冲突实体 ID/名称与确认标志 | 返回 `409`、`existing_dataset_id=12`、`existing_name="ETTh1"`、`requires_confirmation=True` | 精确回显冲突对象与确认要求 | Pass | 无缺陷 |
| T0.1 | `TC-T01-BVA-001` | 3 | `BVA` | 信息矛盾 | 503 暂存目录冲突 `file_count` 边界 `0 / 1 / 999` + 中文 UTF-8 `detail` | 状态码 503、`content-length` 精确等于 UTF-8 字节长、`file_count` 准确 | 3/3 边界与 UTF-8 字节长均吻合 | Pass | post_hook 按 UTF-8 重编码并由框架更新 `content-length` |
| T0.1 | `TC-T01-EG-001` | 3 | `EG` | 异常输出 | 路由分别抛出未捕获 `RuntimeError`/`KeyError`/`ZeroDivisionError` 含敏感串 | 统一修正为 `500` RFC 9457，响应体零敏感原文泄漏 | 3/3 返回标准 500 且敏感串被彻底屏蔽 | Pass | 审查 `starlette-problem` 默认透出 `str(exc)`，通过自定义 `InternalServerProblem` 拦截修复 |
| T0.1 | `TC-T01-EG-002` | 2 | `EG` | 异常输出 | 触发 Starlette `HTTPException(403)` 及发送损坏 JSON `"{invalid json"` | 分别转为 403 / 422 标准 `application/problem+json` | 均被拦截为规范 Problem 响应 | Pass | 无缺陷 |
| T0.1 | `TC-T01-EG-003` | 3 | `EG` | 服务超时 | 抛出 `TimeoutError`、`httpx.ConnectTimeout`、`httpx.ReadTimeout`（模拟范围：`TestClient` 路由内人工抛超时，不涉外网） | 均返回 `504`、`Retry-After: 5`、`retryable=True` | 3/3 超时变体均规范回退 504 | Pass | 无缺陷 |
| T0.1 | `TC-T01-EP-006` | 7 | `EP` | 门禁校验 | 逐文件核验 `shared/static/vendor/` 全部 7 份离线前端 JS 库 | 均存在且体积 > 1024B，零外网 CDN 依赖 | 7/7 离线库完备（8.8KB ~ 358KB） | Pass | 首次沙箱断网阻塞，切出沙箱拉取官方发行版落盘成功 |
| T0.2 | `TC-T02-EP-001` | 8 | `EP` | 正常输入 | `normalize_name` 8 组等价类（大小写/连字符/下划线/括号/中英文/纯空白） | 变体全部归一为标准键，纯空白符号归 `""` | 8/8 等价类精准命中 | Pass | Red 期因空文件触发 `ImportError`，实现后通过 |
| T0.2 | `TC-T02-EP-002` | 4 | `EP` | 正常输入 | `to_slug` ASCII 大小写、多连字符折叠与首尾符号剥离 | 全部输出合规小写 Slug 且匹配正则 | 4/4 通过 | Pass | 无缺陷 |
| T0.2 | `TC-T02-EP-003` | 1 | `EP` | 正常输入 | `to_slug` 中文数据集名确定性与抗碰撞校验 | 相同中文产出一致 `ds-*`、不同中文不碰撞 | 确定性与区分度全部通过 | Pass | 无缺陷 |
| T0.2 | `TC-T02-EP-004` | 12 | `EP` | 正常输入 | 穷举全部 12 项 `STANDARD_TS_DOMAINS` 枚举校验 `DatasetEnrichment` | 12 项标准领域全部通过校验 | 12/12 通过 | Pass | 无缺陷 |
| T0.2 | `TC-T02-EP-005` | 4 | `EP` | 正常输入 | 覆盖 `direct_download/code_build` × 4 工具批次规划、`BuildCommandPlan`、`CatalogJson` | 全量契约校验通过 | 4/4 通过 | Pass | 无缺陷 |
| T0.2 | `TC-T02-BVA-001` | 12 | `BVA` | 异常输出 | `name(0/1/128/129)`、`access_method(1/2/512/513)`、`evidence(4/5/1000/1001)` 临界值 | `min-1` 与 `max+1` 抛 `ValidationError`，`min` 与 `max` 通过 | 12/12 精确命中边界 | Pass | 无缺陷 |
| T0.2 | `TC-T02-BVA-002` | 4 | `BVA` | 异常输出 | `PaperDatasetExtractionResult.year` 边界 `1899 / 1900 / 2100 / 2101` | 1900~2100 通过，越界拒绝 | 4/4 精确命中 | Pass | 无缺陷 |
| T0.2 | `TC-T02-BVA-003` | 4 | `BVA` | 异常输出 | `DatasetEnrichment.summary` 长度边界 `34 / 35 / 160 / 161` | 35~160 通过，34 与 161 拒绝 | 4/4 精确命中 | Pass | 无缺陷 |
| T0.2 | `TC-T02-BVA-004` | 4 | `BVA` | 异常输出 | `BatchExecutionPlan.tasks` 与 `BuildCommandPlan.commands` 数量边界 `0 / 1 / 5 / 6` | 1~5 通过，0 与 6 拒绝 | 4/4 精确命中 | Pass | 无缺陷 |
| T0.2 | `TC-T02-BVA-005` | 1 | `BVA` | 正常输入 | `to_slug` 127 与 200 字符截断边界 | 严格截断至 ≤ 127 字符 | 均产出 127 字符 | Pass | 无缺陷 |
| T0.2 | `TC-T02-EP-006` | 1 | `EP` | 信息缺失 | 无公开链接与仓库的 `manual_or_unknown` 私有数据集 | `access_url=""`、`source_repo=""`、`aliases=[]`，绝不补全 | 保留原样空值 | Pass | 无缺陷 |
| T0.2 | `TC-T02-DT-001` | 4 | `DT` | 信息矛盾 | 穷举 `has_dataset × datasets` 全 4 组合（`T/T, F/F, F/T, T/F`） | `F/T` 与 `T/F` 两类自相矛盾均抛出 `ValidationError` | 4/4 精确命中 | Pass | **29119-4 判定表捕获真实缺陷**：原代码仅校验了 `F/T` 遗漏 `T/F` 矛盾（模型报有数据集却返回空列表）；在 `shared/schemas.py` 补全双向一致性校验后通过 |
| T0.2 | `TC-T02-DT-002` | 6 | `DT` | 信息矛盾 | `acquisition_type × access_url` 6 组判定表（含空白链接冲突） | `direct_download` 配空串/空白串被拦截，其余合法通过 | 6/6 精确命中 | Pass | 无缺陷 |
| T0.2 | `TC-T02-EG-001` | 12 | `EG` | 异常输出 | 6 种占位符 URL 变体（含大写与空白）× `access_url`/`source_repo` 两字段 | 12/12 均触发占位符拦截报错 | 12/12 全部拦截 | Pass | 无缺陷 |
| T0.2 | `TC-T02-EG-002` | 5 | `EG` | 异常输出 | 5 种非标准领域同义词/空串（`"电网负荷"` 等） | 5/5 被 `StandardTsDomain` 拦截 | 5/5 全部拦截 | Pass | 无缺陷 |
| T0.2 | `TC-T02-EG-003/004` | 7 | `EG` | 异常输出 | 4 种非法 Slug 与 3 种非法 `target_mirror_dir` | 7/7 被正则拦截 | 7/7 全部拦截 | Pass | 无缺陷 |
| T0.2 | `TC-T02-EG-005` | 1 | `EG` | 异常输出 | 非列表 `aliases` 与非整型 `year` | 均抛 `ValidationError` | 均精准拦截 | Pass | 无缺陷 |
| T0.2 | `TC-T02-EG-006` | 1 | `EG` | 服务超时 | 15 万字符 `"a-_"*50000` 极端输入（模拟范围：本地内存耗时断言，不涉外网） | 归一化与 Slug 转换耗时 < 0.25s 无 ReDoS 卡死 | 毫秒级完成且结果长度精确 | Pass | 无缺陷 |
| T0.3 | `TC-T03-EP-001` | 9 | `EP` | 正常输入 | 逐表比对全部 9 张表列名与每列 `nullable` 属性对齐 `architecture.md` v1.7 | 9 张表逐列 100% 吻合（`DATASETS` 15 列与 `FAILURE_LOGS` 8 列全非空） | 9/9 逐表完全一致 | Pass | 无缺陷 |
| T0.3 | `TC-T03-EP-002` | 1 | `EP` | 正常输入 | 文件 SQLite 启用 WAL 与 FK，写入 9 张表全链路并遍历 ORM 关联 | `journal_mode=wal`、`foreign_keys=1`，全表读写与 4 路关联完整 | 全部断言通过 | Pass | 此前修复 ORM 缺 `Relationship` 导致单次 `add_all` 外键顺序报错及 future 注解冲突 |
| T0.3 | `TC-T03-EP-003` | 1 | `EP` | 信息缺失 | 多篇无 DOI 中文文献同时写 `doi=NULL` | SQLite 允许多个 NULL 不误报唯一冲突 | 2 篇无 DOI 论文均正常入库 | Pass | 无缺陷 |
| T0.3 | `TC-T03-BVA-001` | 4 | `BVA` | 异常输出 | `PAPERS.year` CHECK 边界 `1899 / 1900 / 2100 / 2101` | 1900/2100 通过，1899/2101 触发 `IntegrityError` | 4/4 精准命中 | Pass | 无缺陷 |
| T0.3 | `TC-T03-BVA-002` | 3 | `BVA` | 正常输入 | `DATASETS.file_size` 边界 `0 / 1 / 10GB (10,737,418,240)` | 64 位整数无溢出精确保存 | 3/3 精确回读 | Pass | 无缺陷 |
| T0.3 | `TC-T03-EG-001` | 7 | `EG` | 信息缺失 | 对 `DATASETS` 与 `FAILURE_LOGS` 7 个关键强非空列插 `NULL` | 7/7 触发数据库 `IntegrityError` 硬拦截 | 7/7 全部拦截 | Pass | 无缺陷 |
| T0.3 | `TC-T03-EG-002` | 1 | `EG` | 信息矛盾 | 逐项验证 7 组唯一键（slug/norm_name/norm_alias/联合唯一/thread_id/title/doi） | 7 组重复插入全部触发 `IntegrityError` | 全部拦截并干净回滚 | Pass | 无缺陷 |
| T0.3 | `TC-T03-EG-003` | 1 | `EG` | 信息矛盾 | 孤儿外键、`SyncCursor` 被引用时 `RESTRICT` 阻断、删 `Dataset` 级联清 4 子表 | 孤儿与被引用源均被拦，删主干级联清空 4 子表 | 全部断言通过 | Pass | 无缺陷 |
| T0.3 | `TC-T03-DT-001` | 3 | `DT` | 异常输出 | 3 组非法状态/获取类型枚举写入数据库 | 3/3 被 `CHECK` 约束拦截抛 `IntegrityError` | 3/3 全部拦截 | Pass | 无缺陷 |
| T0.3 | `TC-T03-ST-001` | 1 | `ST` | 正常输入 | `Dataset` 与 `BatchJob` 完整合法生命周期状态迁移 | 每次状态变更提交与回读精确一致 | 全路径通过 | Pass | 无缺陷 |
| T0.3 | `TC-T03-ST-002` | 1 | `ST` | 服务超时 | 独立 `sqlite3` 持有 `BEGIN EXCLUSIVE` 锁库（模拟范围：本地临时 SQLite 双连接锁竞争，不涉外网） | 超时抛 `OperationalError(locked)`、干净回滚、解锁后恢复写入 | 精确超时回滚并恢复成功 | Pass | 无缺陷 |
| T0.4 | `TC-T04-EP-001` | 3 | `EP` | 正常输入 | `http:7890` / `socks5:7897` / `enabled=False` 代理热切与国内直连隔离 | 海外按配置挂载代理，国内强制无代理 | 3/3 通过 | Pass | 无缺陷 |
| T0.4 | `TC-T04-EP-002` | 1 | `EP` | 正常输入 | 中文路径 `/ts_dataset_mirror/docs/数据集清单.md` 自动登录上传/编码/列空目录/回退下载/删除 | `File-Path` URL 编码正确，`.part` 原子替换无残留 | 全链路通过 | Pass | 无缺陷 |
| T0.4 | `TC-T04-BVA-001` | 4 | `BVA` | 异常输出 | `ProxyConfig.port` 边界 `0 / 1 / 65535 / 65536` | 1~65535 通过，0 与 65536 拒绝 | 4/4 精确命中 | Pass | 无缺陷 |
| T0.4 | `TC-T04-BVA-002` | 1 | `BVA` | 正常输入 | 0 字节文件上传并开启远端体积核验 | 正常上传并核验 `size == 0` | 通过 | Pass | 无缺陷 |
| T0.4 | `TC-T04-EG-001` | 2 | `EG` | 信息缺失 | 缺失或纯空白 `vpn_proxy_port` 读取代理配置 | 抛 `MissingConfigError`，绝不猜测默认端口 | 2/2 精准拦截 | Pass | 无缺陷 |
| T0.4 | `TC-T04-EG-002` | 3 | `EG` | 信息缺失 | 缺用户名、缺密码、全缺调用 `authenticate()` | 3/3 抛 `MissingConfigError` | 3/3 精准拦截 | Pass | 无缺陷 |
| T0.4 | `TC-T04-DT-001` | 1 | `DT` | 信息矛盾 | 国内直连通道传入 `enabled=True/False` 代理配置 | 均抛 `ValueError` 拦截 | 两次均被阻断 | Pass | 无缺陷 |
| T0.4 | `TC-T04-DT-002` | 2 | `DT` | 信息矛盾 | 上传 10B 文件但远端核验返回 `5B`(截断) 或 `999B`(膨胀) | 均抛 `StorageSizeConflictError` 并携带预期/实测字节数 | 2/2 精准报错 | Pass | 无缺陷 |
| T0.4 | `TC-T04-EG-003` | 1 | `EG` | 异常输出 | 非法代理协议 `scheme="ftp"` | 被 Pydantic 拦截 | 精准拦截 | Pass | 无缺陷 |
| T0.4 | `TC-T04-EG-004` | 3 | `EG` | 异常输出 | OpenList 返回 HTML、业务 `code=401`、顶层 JSON 数组 | 3/3 转为统一 `StorageError` | 3/3 精准拦截 | Pass | 无缺陷 |
| T0.4 | `TC-T04-ST-001` | 1 | `ST` | 异常输出 | 登录返回缺 `token`；下载遇 HTTP 404 | 均抛 `StorageError` 且下载目标不留 `.part` | 通过，零脏文件 | Pass | 无缺陷 |
| T0.4 | `TC-T04-BVA-003` | 3 | `BVA` | 服务超时 | 1 次/2 次 `ConnectTimeout`/`ReadTimeout`/`502`/`503`/`504` 后成功（模拟范围：`respx` 模拟本地 `127.0.0.1:5244` 传输故障，不涉真实网盘） | 分别在第 2/3 次调用恢复成功 | 3/3 调用次数精确匹配 | Pass | 无缺陷 |
| T0.4 | `TC-T04-ST-002` | 2 | `ST` | 服务超时 | 持续 `ReadTimeout` 与持续 `503`（模拟范围：`respx` 模拟本地 OpenList 持续故障，不涉真实网盘） | 精确重试 3 次后回退抛 `StorageError` | 2/2 均精确执行 3 次后回退 | Pass | 无缺陷 |
| T1.1 | `TC-T11-EP-001` | 1 | `EP` | 信息缺失 | 空数据库执行 `render_local_docs` | 4 份文档合法且零虚假条目 | 全部空态提示与 `total_datasets==0` 一致 | Pass | 无缺陷 |
| T1.1 | `TC-T11-EP-002` | 1 | `EP` | 正常输入 | 四态混合 + 2 别名 + N:M 双论文引用 + 失败日志渲染 | 4 文档原子落盘，下载文档仅含已下载，多别名与双论文完整 | 全部断言通过，零 `.tmp` | Pass | 无缺陷 |
| T1.1 | `TC-T11-BVA-001` | 2 | `BVA` | 正常输入 | 1 条与 20 条数据集渲染顺序 | 严格按 `dataset_id` 升序确定性输出 | 2/2 顺序精确 | Pass | 无缺陷 |
| T1.1 | `TC-T11-BVA-002` | 1 | `BVA` | 正常输入 | 2048 字符上限简介与 >12GB 文件体积 | 完整渲染无截断 | 精确保留 | Pass | 无缺陷 |
| T1.1 | `TC-T11-EP-003` | 1 | `EP` | 信息缺失 | `domain="待补全"`、`summary=""` 渲染 | 原样输出不编造描述 | 通过 | Pass | 无缺陷 |
| T1.1 | `TC-T11-DT-001` | 9 | `DT` | 信息矛盾 | 穷举 `status × mirror_path × FAILURE_LOGS(none/unresolved/resolved)` 9 组判定表 | 5 组合法通过，4 组矛盾（含 `failed` 仅有已修复日志）抛 `DocSyncConsistencyError` | 9/9 判定表精确匹配 | Pass | 无缺陷 |
| T1.1 | `TC-T11-ST-001` | 1 | `ST` | 正常输入 | `pending → failed → 重下修复 downloaded(resolved=True)` 全生命周期重渲染 | 3 阶段 4 份文档实时强同步零陈旧 | 全路径通过 | Pass | 无缺陷 |
| T1.1 | `TC-T11-EG-001/002` | 5 | `EG` | 异常输出 | 全字段竖线/LF/CRLF/ASCII 控制符注入 + 多条失败日志倒序与原因清洗 | 表格完整转义、控制符剔除、失败日志倒序、`catalog.json` 合规 | 5/5 全部通过 | Pass | 无缺陷 |
| T1.1 | `TC-T11-EG-003` | 1 | `EG` | 正常输入 | 连续两次幂等调用 `render_local_docs` | 数据一致且零 `.tmp` | 通过 | Pass | 无缺陷 |
| T1.1 | `TC-T11-ST-002` | 2 | `ST` | 服务超时 | `os.replace` 抛 `PermissionError`/`TimeoutError`（模拟范围：`monkeypatch` 模拟本地文件系统锁，不涉网络） | 瞬时锁重试 2 次恢复；持续锁报错但旧文件完好且清 `.tmp` | 2/2 均通过 | Pass | 此前修复跨秒时间戳基线捕获问题后 100% 稳定 |
| T1.2 | `TC-T12-EP-001` | 1 | `EP` | 正常输入 | `publish_dataset` 与 `delete_dataset_safely` 全流程调用序断言 | 入库先实体后 4 文档；删库先删本地→覆写 4 文档→最后删远端 | 顺序与内容全过 | Pass | 无缺陷 |
| T1.2 | `TC-T12-EP-002/003` | 2 | `EP` | 正常输入 | 删除 `pending` 条目跳过 `remove_path`；自定义 `remote_root` 尾斜杠归一化 | 跳过远端删除；路径无双斜杠 | 2/2 通过 | Pass | 无缺陷 |
| T1.2 | `TC-T12-EP-004` | 2 | `EP` | 正常输入 | `direct_download(.csv)` 与 `code_build(.zip)` 双分支防撕裂发布 | 均严格先实体后文档 | 2/2 通过 | Pass | 无缺陷 |
| T1.2 | `TC-T12-BVA-001/002` | 2 | `BVA` | 正常输入 | 0B 实体深层路径发布删除；3 条删 1 条保留其余 2 条 | 深层路径正确移除；其余 2 条在库与远端清单完好 | 2/2 通过 | Pass | 无缺陷 |
| T1.2 | `TC-T12-DT-001` | 1 | `DT` | 信息缺失 | 缺文件/传目录/ID 不存在/`mirror_path` 空白调用 `publish_dataset` | 4 类缺失均拦截且 `storage.calls == []` | 全部零远端调用拦截 | Pass | 无缺陷 |
| T1.2 | `TC-T12-DT-002` | 2 | `DT` | 信息矛盾 | 实体远端体积 `4B`/`999B` 与本地 `12B` 冲突 | 均抛 `StorageSizeConflictError` 且绝不写 `catalog.json` | 2/2 阻断清单覆盖 | Pass | 无缺陷 |
| T1.2 | `TC-T12-EG-001` | 1 | `EG` | 信息矛盾 | 二次重复删除；删除步骤②清单上传失败阻断步骤③ | 二次删除零远端动作；清单失败绝不删远端实体 | 全部阻断通过 | Pass | 无缺陷 |
| T1.2 | `TC-T12-EG-002` | 5 | `EG` | 异常输出 | 实体与文档上传返回畸形 dict / 空路径 / 错大小回执 | 5/5 均被 `_validate_receipt` 拦截 | 5/5 全部拦截 | Pass | 无缺陷 |
| T1.2 | `TC-T12-EG-003` | 1 | `EG` | 信息矛盾 | 脏库状态直接调 `render_and_publish` | 抛 `DocSyncConsistencyError` 且零远端上传 | 阻断脏清单发布 | Pass | 无缺陷 |
| T1.2 | `TC-T12-ST-001` | 4 | `ST` | 服务超时 | 逐一对 `catalog.json` 与 3 份 `.md` 注入步骤③超时（模拟范围：内存 `FakeStorageAdapter` 模拟超时，不涉真实网盘） | 4/4 抛 `pending_doc_sync=True`，解除超时后补偿同步恢复 | 4/4 补偿恢复通过 | Pass | 无缺陷 |
| T1.2 | `TC-T12-ST-002/003` | 2 | `ST` | 服务超时 | 步骤①实体超时阻断写清单 + 发布→删除→重建闭环；删除步骤③超时验证 4 文档已先清死链（模拟范围：`FakeStorageAdapter` 内存桩） | 步骤①超时零清单写入；步骤③超时时网盘 4 文档均已移除死链 | 2/2 均通过 | Pass | 无缺陷 |
| T2.1 | `TC-T21-EP-001/002` | 2 | `EP` | 正常输入 | 校验 22 源注册表全覆盖；OpenAlex 拉取落库 `PAPERS` 并推进 `SYNC_CURSORS` | 22 个顶会/顶刊全部在册；论文与 `next_cursor` 落库一致 | 全部断言通过 | Pass | Red 期因 `paper_fetcher.py` 为空触发 `ImportError`，实现后通过 |
| T2.1 | `TC-T21-EP-003/004` | 4 | `EP` | 正常输入 | OpenReview v2（ICLR/ICML/NeurIPS）与 CrossRef（ECCV）正式论文拉取 | 准确提取 PDF、GitHub 仓库、DOI 与游标 | 4/4 通过 | Pass | 无缺陷 |
| T2.1 | `TC-T21-BVA-001/002` | 3 | `BVA` | 正常/缺失 | 空结果集返回；未知 `source_key` 或空 `keywords=[]` | 空集零崩溃；未知源/空词直接抛 `ValueError` | 3/3 通过 | Pass | 无缺陷 |
| T2.1 | `TC-T21-EP-005/006` | 2 | `EP` | 信息缺失 | OpenAlex 缺 doi/pdf/abstract、OpenReview 缺 pdf 字段 | 原样保留 `None`/`""`，严禁编造假链接 | 2/2 保留原样空值 | Pass | 无缺陷 |
| T2.1 | `TC-T21-DT-001/002` | 12 | `DT` | 信息矛盾 | OpenAlex 6 文献类型 × OpenReview 6 录用态（含 Withdrawn/Rejected/Submitted/空）判定表 | 仅正式录用保留，预印本与拒撤稿 100% 剔除 | 12/12 精准命中 | Pass | 无缺陷 |
| T2.1 | `TC-T21-DT-003` | 1 | `DT` | 信息矛盾 | CrossRef 含预印本、同 DOI 标题/年份冲突、归一化同标题重复 | 预印本剔除，冲突记入 `conflicts`，同标题去重 | 通过 | Pass | **捕获真实缺陷**：原 `shared/normalizer.py` 未剥离英文 `!`/`?` 及中文标点导致 `Informer - Long Sequence!` 漏判重；扩充标点字符集后全绿 |
| T2.1 | `TC-T21-ST-001` | 1 | `ST` | 信息矛盾 | 二次增量拉取命中数据库已有论文 | 100% 跳过不重复写库 | `skipped_duplicates==1` | Pass | 无缺陷 |
| T2.1 | `TC-T21-EG-001/002` | 2 | `EG` | 异常输出 | 单条坏数据混入合法批次；上游返回 HTML 限流页 | 坏记录记入 `errors` 不中断合法论文；HTML 抛 `PaperFetchError` | 2/2 通过 | Pass | 无缺陷 |
| T2.1 | `TC-T21-BVA-003/ST-002` | 3 | `BVA/ST` | 服务超时 | 模拟 `ReadTimeout`/`429`/`503` 恢复与持续 3 次超时（模拟范围：`respx` 模拟 OpenAlex HTTP 超时，不涉公网） | 瞬时故障重试恢复；持续超时精确 3 次后报错且绝不推进 `last_cursor` | 3/3 通过 | Pass | 无缺陷 |
| T2.2 | `TC-T22-EP-001/002` | 3 | `EP` | 正常输入 | 《计算机学报》《软件学报》强制直连解析相对 PDF；闭源论文经 arXiv 补 PDF | 断言仅走 `("domestic", None)`；arXiv 高相似度精准补 PDF | 3/3 通过 | Pass | 无缺陷 |
| T2.2 | `TC-T22-EP-003/004` | 4 | `EP` | 正常输入 | `.bib` 落库与二次去重；`.csv` 兼容 UTF-8 / UTF-8-BOM / GB18030 与知网中文列名 | 全部准确归一化入库，二次导入 100% 跳过 | 4/4 通过 | Pass | 无缺陷 |
| T2.2 | `TC-T22-BVA-001/002` | 4 | `BVA` | 正常/矛盾 | 空 `.bib`/仅表头 `.csv`；arXiv 相似度临界阈值 `0.85` vs `0.99` | 空文件返回 0；阈值精准放行/拒配 | 4/4 通过 | Pass | 无缺陷 |
| T2.2 | `TC-T22-EP-005/006` | 2 | `EP` | 信息缺失 | arXiv 零命中；CSV 缺年份条目与缺 DOI/PDF 条目 | arXiv 返回空串；缺年份记 `errors` 不造假年份，缺 DOI 留 `None` | 2/2 通过 | Pass | 无缺陷 |
| T2.2 | `TC-T22-DT-001/002` | 2 | `DT` | 信息矛盾 | arXiv 标题无关拒绝配对；CSV 同 DOI 不同标题冲突 | 拒绝错配并记录 `conflict_reason` / `conflicts` | 2/2 精准拦截 | Pass | 无缺陷 |
| T2.2 | `TC-T22-EG-001~003` | 3 | `EG` | 异常输出 | 中文官网 GBK 与改版残缺 HTML、损坏 BibTeX、非法格式 `xml`、arXiv 损坏 XML | 均安全降级或抛规范错，不崩溃 | 3/3 通过 | Pass | 无缺陷 |
| T2.2 | `TC-T22-ST-001` | 1 | `ST` | 服务超时 | 中文官网与 arXiv 连续 3 次超时（模拟范围：`respx` 模拟目标站点超时，不访问真实官网） | 均精确重试 3 次，中文源抛 `PaperFetchError`，arXiv 优雅降级返回错误摘要 | 通过 | Pass | 无缺陷 |
| T2.3 | `TC-T23-EP-001/004` | 2 | `EP` | 正常输入 | 真实 PyMuPDF 双栏带超链接 PDF 流式下载验真解析；中文期刊 PDF 强制直连 | SHA256 精确、左栏先于右栏、隐藏 URI 提取完整、中文 PDF 无代理 | 2/2 通过 | Pass | 调试期实测压缩后 5KB 触发 10KB 门槛，夹具加入真实 Figure 1 图像达到 >15KB 后全绿 |
| T2.3 | `TC-T23-BVA-001~003` | 5 | `BVA` | 边界/缺失 | 最小字节数边界 `min-1`/`min`、无链接 PDF、可读字符门槛 `199` vs `999999` | 临界精准放行/拦截，无链接返回空列表 | 5/5 通过 | Pass | 无缺陷 |
| T2.3 | `TC-T23-EP-002/003` | 2 | `EP` | 信息缺失 | 纯图扫描版 PDF；缺失 `pdf_url` 或本地文件不存在 | 扫描版标 `is_readable=False` 不造文本；缺失抛 `InvalidPdfError` | 2/2 通过 | Pass | 无缺陷 |
| T2.3 | `TC-T23-DT-001/002` | 3 | `DT` | 信息矛盾 | 伪装 `application/pdf` 的 2 种 HTML 错页；`<10KB` 截断 PDF | 100% 拦截且自动删除 `.part` 零脏文件 | 3/3 拦截成功 | Pass | 无缺陷 |
| T2.3 | `TC-T23-EG-001~003` | 3 | `EG` | 异常输出 | 带 `%PDF-` 头的损坏脏字节、AES-256 加密 PDF、HTTP 404 下载 | 均被 `pymupdf`/下载器拦截且零 `.part` 残留 | 3/3 通过 | Pass | 改用 `import pymupdf` 消除 `fitz` 弃用警告 |
| T2.3 | `TC-T23-ST-001/002` | 2 | `ST` | 服务超时 | PDF 流式下载前 2 次超时恢复 & 连续 3 次超时清理 `.part`（模拟范围：`respx` 模拟流超时，不涉公网） | 瞬时故障第 3 次恢复；持久超时 3 次后清理 `.part` 抛 `PdfDownloadError` | 2/2 通过 | Pass | 无缺陷 |
| T2.4 | `TC-T24-EP-001~003` | 5 | `EP` | 正常输入 | 英文 `Datasets/Appendix`、中文 3 种标题白名单、真实 PDF 端到端 `extract_sections` | 正文有效压缩、剔除引言、完整保留超链接与 README | 5/5 通过 | Pass | 无缺陷 |
| T2.4 | `TC-T24-BVA-001/002` | 4 | `BVA` | 边界/异常 | 50,000+ 字符正文按 `24000/4000/1500` 硬裁剪及小文本零截断 | 严格 `<= max_chars` 且优先保 `Datasets` 与全部超链接 | 4/4 通过 | Pass | 无缺陷 |
| T2.4 | `TC-T24-DT-001~003` | 3 | `DT` | 缺失/矛盾 | 无标题触发 ±500 滑窗、无信号/扫描 PDF 不编造、正文与附录同名冲突 `Datasets` 双保留 | 滑窗兜底命中、无信号不造假、冲突双章节全保留标注 | 3/3 通过 | Pass | 无缺陷 |
| T2.4 | `TC-T24-EG-001~003` | 3 | `EG` | 异常/超时 | 控制符与畸形标题清洗、30,000 字符超大 README 防抢占预算、30 万字符极端文本线性切分（模拟范围：纯内存耗时断言，不涉外网） | 控制符剔除、核心章节不丢、30 万字切分耗时 < 0.5s | 3/3 通过 | Pass | 无缺陷 |
| T3.1 | `TC-T31-EP-001/002` | 2 | `EP` | 正常输入 | 连续调用 2 篇不同论文验证 `len(messages)==2` 零历史泄漏；嵌入超链接表 URL 通过零幻觉核验 | 2 篇严格隔离互不串味，隐藏 URI 获放行 | 2/2 通过 | Pass | Red 期因 `ai_extractor.py` 为空触发 `ImportError`，实现后通过 |
| T3.1 | `TC-T31-EP-003/004` | 2 | `EP` | 信息缺失 | 缺 API Key 构造客户端报错；无链接私有数据集与无数据集理论论文不编造链接 | 缺 Key 抛 `MissingConfigError`，无链接留 `""` | 2/2 通过 | Pass | 无缺陷 |
| T3.1 | `TC-T31-DT-001` | 2 | `DT` | 信息缺失 | 扫描不可读与空章节包进入提取器 | 零 AI 调用（`calls == []`），直接返回 `has_dataset=False` | 2/2 零 Token 跳过 | Pass | 无缺陷 |
| T3.1 | `TC-T31-EG-001/002` | 2 | `EG` | 信息缺失 | 模型编造原文不存在 URL（1 次回喂修正成功 vs 连续 3 次均编造） | 代码门禁 100% 拦截幻觉 URL，超限抛 `AIValidationError` | 2/2 精准拦截 | Pass | 确定性子串校验杜绝模型记忆幻觉链接 |
| T3.1 | `TC-T31-DT-002/003` | 2 | `DT` | 信息矛盾 | 标注 `direct_download` 却指向裸 Git 仓库根；同论文同数据集提取出两处冲突 URL | 均显式写入 `result.conflicts` 提示人工/下游确认 | 2/2 冲突检出 | Pass | 无缺陷 |
| T3.1 | `TC-T31-EG-003/BVA-001` | 6 | `EG/BVA` | 异常输出 | 4 类畸形输出（坏 JSON/占位符 URL/非法枚举/缺字段）回喂修正；`max_retries=1/3` 边界耗尽 | 瞬时错格式回喂修正成功；耗尽边界抛 `AIValidationError` | 6/6 通过 | Pass | 无缺陷 |
| T3.1 | `TC-T31-ST-001/002` | 3 | `ST` | 服务超时 | 瞬时 `ReadTimeout`/`TimeoutError` 恢复与连续 3 次超时（模拟范围：`FakeStructuredAIClient` 内存模拟，不耗 API 额度） | 瞬时故障第 3 次恢复；持续 3 次抛 `AIServiceTimeoutError` | 3/3 通过 | Pass | 无缺陷 |
| T3.2 | `TC-T32-EP-001/002` | 7 | `EP` | 正常/矛盾 | 新候选入库并刷新清单，6 种已有主名/别名变体 100% 跳过建库且补 `PAPER_DATASETS` 溯源，全库复检 `clean` | 100% 精准去重，N:M 论文溯源完整，清单同步写入 | 7/7 通过 | Pass | 无缺陷 |
| T3.2 | `TC-T32-BVA-001` | 4 | `BVA` | 正常输入 | 待下载数边界 `0 / 4 / 5 / 6` 触发满 5 份批次判定 | `0/4` 为 `False`，`5/6` 为 `True` 且精准返回升序前 5 个 ID | 4/4 精准命中 | Pass | 无缺陷 |
| T3.2 | `TC-T32-EP-003/004` | 2 | `EP` | 信息缺失 | 缺别名与链接候选登记为 `manual_or_unknown`；空提取结果无操作 | 不编造假链接，空提取零写入 | 2/2 通过 | Pass | 无缺陷 |
| T3.2 | `TC-T32-DT-001~003` | 7 | `DT` | 信息矛盾 | 命中主干但 URL/分支冲突保留主干并报冲突；运行/暂停锁定批次阻断触发；全库复检检出人为冲突 | 冲突不覆盖权威主干，锁定批次绝不误触发，全库复检报 `duplicates_found` | 7/7 通过 | Pass | 无缺陷 |
| T3.2 | `TC-T32-EG-001` | 1 | `EG` | 异常输出 | 同批内重复变体、空白别名与纯符号名 `---` 混入合法候选 | 非法项标 `skipped_invalid`，同批重复跳重，合法项干净入库 | 通过 | Pass | 无缺陷 |
| T3.2 | `TC-T32-ST-001` | 1 | `ST` | 服务超时 | 临时 SQLite 持有 `EXCLUSIVE` 写锁超时（模拟范围：本地双连接锁竞争，不涉外网） | 事务原子回滚，释放锁后 `DATASETS` 与 `DATASET_ALIASES` 均为零残留 | 通过 | Pass | 无缺陷 |
| T3.3 | `TC-T33-EP-001~003` | 4 | `EP` | 正常输入 | `POST /api/papers/upload-pdf`、`POST /api/papers/import`（`.bib`/`.csv`）、`POST /api/papers/fetch`（202）、`GET /api/papers`、`POST /api/datasets/dedup-check` | 完整走通切分/提取/去重/入库与 202 受理 | 4/4 通过 | Pass | 无缺陷 |
| T3.3 | `TC-T33-BVA-001/EP-004` | 2 | `BVA/EP` | 边界/缺失 | 分页边界与不存在 `paper_id` 返回 404；缺上传文件返回 422；无数据集纯理论 PDF 零入库 | 404/422 符合 RFC 9457，纯理论 PDF `no_dataset_signal` 零 AI 调用 | 2/2 通过 | Pass | 补齐 `no_dataset_signal` 跳过 AI 门禁并修正纯理论夹具用词后全绿 |
| T3.3 | `TC-T33-DT-001~003` | 3 | `DT` | 信息矛盾 | PDF 命中主干 URL 冲突回显已有 ID 与冲突说明；重复导入统计跳过；未知学术源 422；全库复检 `duplicates_found` | 3/3 精确回报冲突与状态 | 3/3 通过 | Pass | 无缺陷 |
| T3.3 | `TC-T33-EG-001/002` | 2 | `EG` | 异常输出 | 伪装 HTML PDF 返回 400 `invalid-pdf`；非法导入后缀 `.xml` 与 AI 连续 3 次错格式均返回 422 | 均按 RFC 9457 `application/problem+json` 规范拦截 | 2/2 通过 | Pass | 无缺陷 |
| T3.3 | `TC-T33-ST-001/002` | 2 | `ST` | 服务超时/状态 | 上传 PDF 触发 AI 连续 3 次超时返回 504 + `Retry-After`（模拟范围：`TestClient` 注入超时 `FakeAI`）；已存论文重跑提取与状态过滤 | 超时回退 504 不抛 500；重跑去重跳过准确 | 2/2 通过 | Pass | 无缺陷 |
| T4.1 | `TC-T41-EP-001/002` | 2 | `EP` | 正常输入 | 零历史独立规划会话映射 5 份数据集（`httpx`/`gdown`/`huggingface_hub`/`gitpython`）；`LangGraph StateGraph` 导出供 `Dagre.js` 渲染的节点与边 JSON | `len(messages)==2`，4 类工具精准分流，核心 9 节点与 10+ 边完整导出 | 2/2 通过 | Pass | Red 期缺模块触发 `ImportError`，实现后一次通过 |
| T4.1 | `TC-T41-BVA-001` | 4 | `BVA` | 边界值 | 批次输入数量边界 `0 / 1 / 5 / 6` | `1` 与 `5` 通过，`0` 与 `6` 抛出 `BatchPlanningError` | 4/4 通过 | Pass | 无缺陷 |
| T4.1 | `TC-T41-EP-003/EG-001` | 2 | `EP/EG` | 信息缺失 | 缺失 `access_url` 零 AI 调用拒绝；模型编造输入清单之外的 `source_url` 连续 3 次被拦截 | 绝不编造下载地址，篡改 URL 100% 阻断 | 2/2 通过 | Pass | 无缺陷 |
| T4.1 | `TC-T41-DT-001/002` | 2 | `DT` | 信息矛盾 | 批次内重复 `dataset_id` 拒收；裸 Git 仓库错规划为 `direct_download` 判分支冲突 | 均抛 `BatchPlanningConflictError` 明确提示冲突 | 2/2 通过 | Pass | 无缺陷 |
| T4.1 | `TC-T41-EG-002` | 3 | `EG` | 异常输出 | 首轮返回非法 `slug`、越界 `target_mirror_dir`（`/etc/passwd/`）与未知 `download_tool` | Pydantic 校验拦截并驱动次轮回喂修正成功 | 3/3 通过 | Pass | 无缺陷 |
| T4.1 | `TC-T41-ST-001/002` | 2 | `ST` | 服务超时/恢复 | `FakeAI` 连续 3 次 `ReadTimeout` 抛 `BatchPlanningTimeoutError`；本地临时 `SqliteSaver` 在第 2 检查点模拟断电崩溃后凭 `thread_id` 恢复（模拟范围：`FakeAI` + 本地临时 `SqliteSaver`，不涉外网） | 精确重试 3 次回退；断点恢复绝不重跑第 1 检查点，续跑完成整批 | 2/2 通过 | Pass | 无缺陷 |
| T4.2 | `TC-T42-EP-001~003` | 5 | `EP` | 正常输入 | `httpx`/`gdown`/`huggingface_hub` 代理端口透传；合法 `.csv`/`.zip`/`.tar.gz` 产物通过 `verify_checkpoint` 并计算 `file_size` 与 64 位 SHA256 | 代理正确注入，3 类格式均校验通过并产出准确校验和 | 5/5 通过 | Pass | Red 期缺 `acquirers.py`，实现后通过 |
| T4.2 | `TC-T42-BVA-001/EP-004` | 3 | `BVA/EP` | 信息缺失 | 0 字节 vs 1 字节边界文件；产物文件缺失 | 0 字节与缺失文件严拒放行，1 字节通过 | 3/3 通过 | Pass | 无缺陷 |
| T4.2 | `TC-T42-DT-001/002` | 3 | `DT` | 信息矛盾 | 伪装为 `.csv`/`.zip` 的 HTML 登录拦截页；实际扩展名不在预期白名单内 | 精准识别 HTML 拦截与扩展名冲突并判校验失败 | 3/3 通过 | Pass | 无缺陷 |
| T4.2 | `TC-T42-EG-001/002` | 2 | `EG` | 异常输出 | 损坏 `.zip`（`testzip` 失败）与损坏 `.tar.gz`；HTTP 404 及 `gdown` 返回空路径 | 100% 拦截并返回结构化失败原因 | 2/2 通过 | Pass | 无缺陷 |
| T4.2 | `TC-T42-ST-001` | 1 | `ST` | 服务超时 | 模拟范围：`respx` 模拟 `httpx` 流式下载瞬时超时恢复与连续 3 次超时中断，不涉外网 | 瞬时超时自动重试成功；持续超时抛出 `AcquireTimeoutError` 且彻底清理 `.part` 残片 | 通过 | Pass | 无缺陷 |
| T4.3 | `TC-T43-EP-001/002` | 5 | `EP` | 正常输入 | 本地临时 Git 仓库检出→零历史 AI（`len(messages)==2`）输出 `python build.py`→受限沙箱构建产出 CSV 并通过校验；4 类白名单命令全部放行 | 端到端构建落盘并通过 `verify_checkpoint`；4/4 白名单放行 | 5/5 通过 | Pass | **Windows 沙箱缺陷修复**：Git for Windows 本地 `git clone` 调用 MSYS2 `sh.exe` 在 AppContainer 沙箱报 `0xC0000022`，改为对本地已验证 Git 仓库走原生 `git.Repo(path).archive(format='tar')` 检出 HEAD 提交，远端 HTTP(S) 仍走 `git.Repo.clone_from`，修复后全绿 |
| T4.3 | `TC-T43-EP-003` | 1 | `EP` | 信息缺失 | 仓库仅含 `LICENSE`、无 `README.md` 且无 `.py`/`.sh` 构建脚本 | 零 AI 调用直接抛 `AcquireError` 拒绝对盲猜命令放行 | 通过 | Pass | 无缺陷 |
| T4.3 | `TC-T43-DT-001/002` | 2 | `DT` | 信息矛盾 | 构建脚本未生成计划声明的 `data/out.csv`；构建脚本返回非 0 退出码 `2` | 均准确报产出冲突/非 0 退出码错误，不放行残缺产物 | 2/2 通过 | Pass | 无缺陷 |
| T4.3 | `TC-T43-EG-001/002` | 17 | `EG` | 异常输出 | 13 类高危命令/管道注入/盘符越界/`python -c` + 4 类 `working_subdir`/`expected_output_relpath` 路径穿越 | `CommandSafetyGuard.validate` 17/17 全部抛出 `CommandSafetyError` 阻断 | 17/17 通过 | Pass | 无缺陷 |
| T4.3 | `TC-T43-ST-001` | 1 | `ST` | 服务超时 | 模拟范围：本地临时仓库 `time.sleep(10)` Python 子进程 + `timeout_seconds=1`，不涉外网 | 超时强杀子进程并抛出 `AcquireTimeoutError` | 通过 | Pass | 无缺陷 |
| T4.4 | `TC-T44-EP-001~003/BVA-001` | 4 | `EP/BVA` | 正常输入 | 4 成功+1 持续失败 5 份完整批次；双分支混合批次；`record_terminal_failure` 单事务直调；1 份最小批次边界 | 4 份上传入库，失败项精确重试 3 次写入 `FAILURE_LOGS`（非空 `item_id`/`failed_at`）并强同步 3 份 `.md` 与远端 `catalog.json` | 4/4 通过 | Pass | Red 期缺 `BatchRunSummary` 触发 `ImportError`，注意为 `LangGraph` 配置 `recursion_limit=120` 支撑最坏 5×3 次重试回边，实现后一次全绿 |
| T4.4 | `TC-T44-EP-004/BVA-002` | 2 | `EP/BVA` | 信息缺失 | 抛出无消息空异常 `RuntimeError("")`；传入不存在 `dataset_id`/`item_id` | 空异常记录兜底原因与时间戳且 `mirror_path=""` 绝不编造；无效 ID 拒写回滚 | 2/2 通过 | Pass | 无缺陷 |
| T4.4 | `TC-T44-DT-001~003` | 3 | `DT` | 信息矛盾 | 断言 DB/`失败记录.md`/`数据集清单.md`/`数据下载文档.md`/远端 `catalog.json` 五端零矛盾；伪装 HTML 连续 3 次校验失败零上传；`item_id` 归属数据集冲突拒写 | 3/3 精确守卫状态一致性与外键语义 | 3/3 通过 | Pass | 无缺陷 |
| T4.4 | `TC-T44-EG-001/002` | 5 | `EG` | 异常输出 | 4 类异常报文（非法 UTF-8 字节/ANSI 控制符/Markdown 竖线换行/5000 字超长）清洗；第 2 检查点抛未预料 `KeyError` 隔离 | 全部清洗为安全 UTF-8 ≤ 1024 字符且不中断其余 4 份检查点 | 5/5 通过 | Pass | 无缺陷 |
| T4.4 | `TC-T44-ST-001~004` | 4 | `ST` | 服务超时 | 模拟范围：`FakeAcquirer` 按调用序号抛 `TimeoutError`/`AcquireTimeoutError` + 内存 `FakeStorageAdapter` 首轮上传故障，不涉外网（含前 2 次超时第 3 次成功、第 1 次超时第 2 次成功、连续 3 次超时、上传瞬时故障恢复） | 前 2 次超时第 3 次恢复零失败记录；连续 3 次超时精确止步 3 次强同步失败；上传故障回滚重试无撕裂 | 4/4 通过 | Pass | 无缺陷 |
| T4.5 | `TC-T45-EP-001/002/BVA-001/002` | 6 | `EP/BVA` | 正常输入 | 满 5 份暂停后清空嵌套目录并保留根目录解锁 `completed`；打通 `/api/staging/status`、`/cleanup`、`/api/batches/trigger`（202）、`GET /api/batches`、`GET /api/failures`；空目录幂等清空；触发边界 `0/>5/不存在 ID`（422/404） | 6/6 全链路与 RFC 9457 边界校验精准通过 | 6/6 通过 | Pass | Red 期缺 `StagingGateError` 触发 `ImportError`，实现后一次全绿 |
| T4.5 | `TC-T45-EP-003/EG-001` | 4 | `EP/EG` | 信息缺失 | 尚未创建的新暂存目录仅建空目录不触碰父目录文件；`None`/空路径/磁盘根目录直接抛 `StagingGateError` | 绝不扫描或误删上级/系统根目录 | 4/4 通过 | Pass | 无缺陷 |
| T4.5 | `TC-T45-DT-001~004` | 4 | `DT` | 信息矛盾 | 残留 1 个文件或 1 个空子目录触发批次返回 RFC 9457 `503 (staging-not-empty)`；`run_batch` 内部闸门零下载拦截；`running` 批次期间禁止提前清空 | 4/4 强拦保护绝不误放行 | 4/4 通过 | Pass | 无缺陷 |
| T4.5 | `TC-T45-EG-002~004` | 3 | `EG` | 异常输出 | 嵌套只读 `.git/objects/pack` 提权删除；符号链接逃逸仅删链接不伤外部目标文件；`/api/failures` 按 `resolved` 精准过滤 | 3/3 安全处理且零越界误删 | 3/3 通过 | Pass | 无缺陷 |
| T4.5 | `TC-T45-ST-001/002` | 2 | `ST` | 服务超时/占用 | 模拟范围：真实 `tmp_path` + `monkeypatch os.unlink` 持续/瞬时抛 `PermissionError`，不影响其他磁盘文件 | 持续占用重试 3 次后保持 `paused_cleanup` & `staging_cleared=False` 且触发仍返 503；第 3 次释放后成功清空解锁 | 2/2 通过 | Pass | 无缺陷 |
| T5.1 | `TC-T51-EP-001~003/BVA-001` | 4 | `EP/BVA` | 正常输入 | 零历史独立 AI 补全 2 条已下载数据集并同步本地与远端 `catalog.json`；二次运行严格幂等（零搜索零 AI 调用）且不扫描 `pending`；`POST /api/enrich/trigger` 返回 200 及未知 ID 返回 RFC 9457 404；`limit=2` 与简介 `35/160` 临界字数 | 4/4 精准通过，代理正确透传给搜索客户端 | 4/4 通过 | Pass | Red 期缺 `enricher.py` 触发 `ImportError`，实现后一次全绿 |
| T5.1 | `TC-T51-EP-004/005` | 2 | `EP` | 信息缺失 | `ddgs` 返回 `[]` 但有论文 `evidence` 时降级仅用论文依据；搜索与论文依据皆为空时确定性降级为 `通用基准` | 有依据时保守生成；双空时零 AI 调用、绝不编造年份/采样率 | 2/2 通过 | Pass | 无缺陷 |
| T5.1 | `TC-T51-DT-001/002` | 2 | `DT` | 信息矛盾 | 同名简称搜索摘要含医疗与电力冲突领域；AI 首轮返回错位 `dataset_id` | 自动检出冲突并提示以论文依据为准；错位 ID 被拦截并次轮修正 | 2/2 通过 | Pass | 无缺陷 |
| T5.1 | `TC-T51-EG-001/002` | 5 | `EG` | 异常输出 | 4 类非法 AI 输出（非 12 项枚举 `"新能源发电"`、过短/过长简介、损坏 JSON）首轮拦截自动修正；连续 3 次非法格式跳过不污染 DB | 4/4 自动修正通过；持续非法格式单条跳过且同批其余正常补全 | 5/5 通过 | Pass | 无缺陷 |
| T5.1 | `TC-T51-ST-001~004` | 4 | `ST` | 服务超时 | 模拟范围：`FakeSearchClient` 与 `FakeAI` 内存抛 `TimeoutError`/`ReadTimeout`，不涉外网（含搜索/LLM 瞬时 2 次超时第 3 次恢复、连续 3 次超时跳过留待下周期） | 瞬时超时 3 次内自动恢复；持续超时跳过保持 `待补全` 不污染 DB | 4/4 通过 | Pass | 无缺陷 |
| T5.2 | `TC-T52-EP-001~003` | 3 | `EP` | 正常输入 | 按 `SYSTEM_SETTINGS` 注册 `paper_fetch_job` 与 `enrich_metadata_job`（`max_instances=1`）；`reload_job_schedule` 热重载触发器并写库；FastAPI `lifespan` 启停调度器 | 3/3 正常注册、热重载持久化与生命周期优雅启停 | 3/3 通过 | Pass | Red 期缺 `scheduler.py` 触发 `ImportError`，实现后一次全绿 |
| T5.2 | `TC-T52-EP-004/BVA-001` | 4 | `EP/BVA` | 信息缺失/边界 | `SYSTEM_SETTINGS` 缺失或空白 Cron 回退默认 `"0 2 * * *"` / `"30 3 * * *"`；3 组边界合法 5 段 Cron 放行 | 4/4 安全回退默认周期与通过边界校验 | 4/4 通过 | Pass | 无缺陷 |
| T5.2 | `TC-T52-DT-001/002` | 2 | `DT` | 信息矛盾 | 作业执行中并发重入触发检测冲突并记录 WARNING 跳过；重载未知 `job_id` 拒收 | 并发重入返回 `skipped_concurrent` 且执行次数严格为 1；未知 ID 抛 `ValueError` | 2/2 通过 | Pass | 无缺陷 |
| T5.2 | `TC-T52-EG-001` | 5 | `EG` | 异常输出 | 5 类非法 Cron（`"99 99 * * *"`、`"* * *"`、非 Cron 字符串、空串、越界小时 `"0 25 * * *"`） | 5/5 抛 `InvalidCronError` 且原触发器与 DB 配置 100% 未被覆盖 | 5/5 通过 | Pass | 无缺陷 |
| T5.2 | `TC-T52-ST-001~003` | 3 | `ST` | 服务超时/隔离 | 模拟范围：本地内存 `BackgroundScheduler` + 短超时阻塞桩（`0.15s`）与首轮抛 `RuntimeError`，不等待长时钟 | 异常与阻塞超时均快速隔离回退，调度器存活且次轮正常执行；`misfire_grace_time=300` 与 `coalesce=True` 生效 | 3/3 通过 | Pass | 无缺陷 |
| T6.1 | `TC-T61-EP-001~003` | 3 | `EP` | 正常输入 | 人工录入 201→别名检索→详情→编辑同步网盘→防撕裂删除 204；`from-url`（201/202）、重下 202 清理未解决失败标记、已下载项 302 跳转 SVIP；代理热修改 7897 + 探活 + 三文档预览 + 发布 + 健康巡检 | 全量 REST 闭环通过，删除顺序严格先覆写清单再删网盘实体 | 3/3 通过 | Pass | **捕获真实缺陷**：`_insert_aliases` 初始将 `norm_main` 放入 `seen` 导致同名变体展示别名 `ETT-h1` 被漏存，改为 `seen=set()` 后全绿 |
| T6.1 | `TC-T61-EP-004/005` | 4 | `EP` | 信息缺失 | `POST /api/datasets` 空体/缺名称/直链缺 URL、`from-url` 缺链接或空白名 | 全部返回 RFC 9457 `422`，零入库不补造默认值 | 4/4 通过 | Pass | 无缺陷 |
| T6.1 | `TC-T61-DT-001~004` | 7 | `DT` | 信息矛盾 | 录入与 `from-url` 命中主干/别名返回 409 Conflict；编辑改名撞库 409 保留原值；4 类不存在 ID 操作返 404；下载未入库项拦截 409 | 7/7 准确返回 RFC 9457 冲突/未找到详情 | 7/7 通过 | Pass | 无缺陷 |
| T6.1 | `TC-T61-BVA-001/EG-001` | 6 | `BVA/EG` | 异常输出 | 非法代理端口 `0/65536/99999/not_a_port` 与协议 `ftp` 返 422 且不破坏原端口 7890；畸形 JSON 返 422、未知 `doc_type` 返 404 | 6/6 规范拦截 | 6/6 通过 | Pass | 无缺陷 |
| T6.1 | `TC-T61-ST-001~003` | 3 | `ST` | 服务超时 | 模拟范围：`respx` 模拟外网代理探活 `ConnectTimeout` + `FakeStorageAdapter` 模拟 OpenList 上传/鉴权超时，不涉外网 | 探活与同步超时优雅返 504/502 不抛 500；`/api/health` 优雅降级 `openlist_ok=False` | 3/3 通过 | Pass | 无缺陷 |
| T6.2 | `TC-T62-EP-001~003` | 3 | `EP` | 正常输入 | `GET /` 渲染极简翻书首屏 `#hero` 与 12 域 `#explorer`（零外网 CDN、零 `ModelScope`）；`/partials/datasets-table` 按别名/领域/分支过滤；离线 `app.css`（官方 DaisyUI 4）与 `ts-mirror.css`（零 `backdrop-filter`）返回 200 | 3/3 布局、主题、按钮、遥测条与离线静态资源完全达标 | 3/3 通过 | Pass | 无缺陷 |
| T6.2 | `TC-T62-EP-004/BVA-001` | 2 | `EP/BVA` | 缺失/边界 | 空库展示空态、缺简介显示 `待补全`；3 条按 `page_size=2` 分页第 1/2 页精准切片 2/1 张卡 | 2/2 通过 | 2/2 通过 | Pass | 无缺陷 |
| T6.2 | `TC-T62-DT-001/002` | 2 | `DT` | 信息矛盾 | 互斥筛选 `domain=气象与气候&q=ETTh1` 与越界页码 `page=99` 返回空态并提供 `清空筛选` 按钮 | 2/2 优雅展示无 500 | 2/2 通过 | Pass | 无缺陷 |
| T6.2 | `TC-T62-EG-001` | 3 | `EG` | 异常输出 | 3 类 XSS 载荷（`<script>`、`<img onerror>`、`<svg onload>`）注入数据集简介与查询参数 | Jinja2 100% 自动 HTML 转义，无原样脚本输出 | 3/3 通过 | Pass | 无缺陷 |
| T6.2 | `TC-T62-ST-001` | 1 | `ST` | 服务超时 | 模拟范围：`TestClient` 注入 OpenList 与 VPN 超时探活桩，不访问真实代理/网盘 | `/partials/status-badges` 优雅降级红色离线灯，首页 200 正常渲染 | 通过 | Pass | 无缺陷 |
| T6.3 | `TC-T63-EP-001~003` | 6 | `EP` | 正常输入 | `GET /datasets/{slug}` 渲染三层 Sticky、8 字段、Markdown、别名、论文与编辑/删除 `<dialog>`；4 子 Tab（`intro`/`files`/`logs`/`lab_code`）均 200；详情页编辑持久化生效 | 6/6 完整通过 | 6/6 通过 | Pass | 无缺陷 |
| T6.3 | `TC-T63-EP-004` | 1 | `EP` | 信息缺失 | 简介/论文/日志均为空的数据集详情与日志 Tab | 显示 `待补全` / `暂无` 空态，不编造数据 | 通过 | Pass | 无缺陷 |
| T6.3 | `TC-T63-DT-001/002` | 2 | `DT` | 信息矛盾 | 不存在 Slug 返回 404；编辑改名为其他数据集已有别名返 409 不覆盖 | 2/2 精准拦截 | 2/2 通过 | Pass | 无缺陷 |
| T6.3 | `TC-T63-EG-001/002` | 2 | `EG` | 异常输出 | 非法子 Tab `tab=unknown` 返 404；Markdown 简介夹带 `<script>` 与 `<img onerror>` | `markdown-it-py(html=False)` 100% 消毒转义 | 2/2 通过 | Pass | 无缺陷 |
| T6.3 | `TC-T63-ST-001` | 1 | `ST` | 服务超时 | 模拟范围：`FakeStorageAdapter` 模拟 `list_dir` 抛 `TimeoutError`，不涉外网 | `files` 子 Tab 优雅展示超时与重试按钮，不阻塞主详情页 | 通过 | Pass | 无缺陷 |
| T6.4 | `TC-T64-EP-001~003` | 3 | `EP` | 正常输入 | `GET /intake` 与 `/partials/intake/preview`；3 通道（PDF 挖掘 / 按链接双分支 / 人工手工）提交落库并呈现 Highlight.js JSON 预览 | 3/3 全链路通过 | 3/3 通过 | Pass | **捕获字段对齐缺陷**：`intake_pdf_partial` 中 `DedupCandidateDetail` 实为 `dedup_status`/`conflict_note` 而非 `action`/`reason`，修正后全绿 |
| T6.4 | `TC-T64-EP-004` | 1 | `EP` | 信息缺失 | 缺必填表单与纯理论无数据集 PDF 提交 | 明确提示缺失/`未提取到数据集` 且零入库 | 通过 | Pass | 无缺陷 |
| T6.4 | `TC-T64-DT-001` | 1 | `DT` | 信息矛盾 | 提交已有别名 `ETT-h1` | 右栏渲染 `409 Conflict` 红卡并附 `/datasets/etth1` 详情跳转 | 通过 | Pass | 无缺陷 |
| T6.4 | `TC-T64-EG-001/002` | 2 | `EG` | 异常输出 | 伪装 HTML 的 `.pdf`；AI 连续 3 次返回非法 JSON | 规范呈现 `400` / `422` 错误卡，零堆栈白屏 | 2/2 通过 | Pass | 无缺陷 |
| T6.4 | `TC-T64-ST-001` | 1 | `ST` | 服务超时 | 模拟范围：`FakeAI` 连续 3 次抛 `ReadTimeout`，不涉真实大模型 | 呈现 `504` 超时可重试告警卡 | 通过 | Pass | 无缺陷 |
| T6.5 | `TC-T65-EP-001~003` | 5 | `EP` | 正常输入 | `/pipeline` 输出 LangGraph `graph_json`（供 `Dagre.js`）且失败日志默认 `<details open`、成功步折叠；三文档只读预览全 200；`/settings` 双栏渲染本机设置 + 实验室 `:8100` 接口/Python/cURL 模板并热保存端口 7897 | 5/5 完整通过 | 5/5 通过 | Pass | 无缺陷 |
| T6.5 | `TC-T65-EP-004` | 1 | `EP` | 信息缺失 | 无运行批次空库访问 `/pipeline` | 清晰展示 `暂无运行批次` 空闲态 | 通过 | Pass | 无缺陷 |
| T6.5 | `TC-T65-DT-001/002` | 2 | `DT` | 信息矛盾 | 暂存目录残留文件时 `/pipeline` 醒目展示空目录闸门锁定红条；不存在 `item_id` 日志返 404 | 2/2 准确拦截提示 | 2/2 通过 | Pass | 无缺陷 |
| T6.5 | `TC-T65-EG-001~003` | 5 | `EG` | 异常输出 | 未知文档类型 404；失败日志含 `<script>` 与 ANSI 序列自动转义；网页设置表单提交非法端口 `0/99999/not_num` 返回红字校验失败并保留原端口 7890 | 5/5 拦截与消毒通过 | 5/5 通过 | Pass | 无缺陷 |
| T6.5 | `TC-T65-ST-001/002` | 2 | `ST` | 服务超时 | 模拟范围：`TestClient` 注入超时 SSE 源与 `respx` 模拟代理探活超时，不涉外网 | SSE 输出 `retry: 3000` 与超时告警事件不崩溃；代理测速回显红字超时不卡死 | 2/2 通过 | Pass | 无缺陷 |
| T7.1 | `TC-T71-EP-001~004` | 4 | `EP` | 正常输入 | `GET /api/datasets` 缓存与 `?refresh=true`、`POST /api/datasets/diff`、`GET /api/datasets/search?q=ETT-h1`（`normalized_alias`）与中文领域检索、多键查询、`/docs`/`/openapi.json`、强制 `127.0.0.1:8100` 及 AST 静态审计零 `pc_app` 导入 | 4/4 精准匹配权威 `catalog.json` 且只读隔离 100% 达标 | 4/4 通过 | Pass | 无缺陷 |
| T7.1 | `TC-T71-EP-005/BVA-001` | 2 | `EP/BVA` | 信息缺失/边界 | 空检索词与无命中查询返空列表；空本地差集返全量可下载项；不存在标识返 RFC 9457 `404` | 2/2 不编造数据并规范报错 | 2/2 通过 | Pass | 无缺陷 |
| T7.1 | `TC-T71-DT-001` | 1 | `DT` | 信息矛盾 | 差集传入同数据集冲突重复别名 `["ETTh1", "ett_h1", "MyCustomSet"]` | 归一化归并为单条 `ETTh1`，显式输出 `duplicate_local_inputs` 与 `unknown_in_mirror` | 通过 | Pass | 无缺陷 |
| T7.1 | `TC-T71-EG-001` | 3 | `EG` | 异常输出 | 远端拉回损坏 JSON / 缺必填字段 / 空字节 `catalog.json` | 3/3 拦截返 RFC 9457 `502` 且完整保留原有有效缓存 | 3/3 通过 | Pass | 无缺陷 |
| T7.1 | `TC-T71-ST-001~003` | 3 | `ST` | 服务超时 | 模拟范围：`FakeOpenList` 模拟拉取 `catalog.json` 超时，不请求真实网盘（含热刷 3 次超时降级缓存、冷启动 3 次超时返 504、第 3 次恢复） | 降级缓存标志清晰、冷启动 504、瞬时故障 3 次内自动恢复 | 3/3 通过 | Pass | 无缺陷 |
| T7.2 | `TC-T72-EP-001~003` | 3 | `EP` | 正常输入 | `.part`→体积与 SHA256 核验→原子落盘与二次幂等秒跳；`GET /download` 全量 200 与 `Range` 断点续传 206；`lab_app` 独立只读首页复用浅黑青灰主题且零外网 CDN | 3/3 全链路与离线样式验收通过 | 3/3 通过 | Pass | 无缺陷 |
| T7.2 | `TC-T72-EP-004` | 1 | `EP` | 信息缺失 | 拉取不存在数据集返 404，空白 `target_dir` 返 422 且不创建任何文件 | 规范拦截且零空文件创建 | 通过 | Pass | 无缺陷 |
| T7.2 | `TC-T72-DT-001~003` | 3 | `DT` | 信息矛盾 | 篡改字节致 SHA256/体积矛盾删 `.part` 返 502；目标已存在不同内容同名文件 `overwrite=False` 返 409、`True` 覆盖；拉取 `pending` 数据集返 409 | 3/3 严防脏文件覆盖与损坏落盘 | 3/3 通过 | Pass | 无缺陷 |
| T7.2 | `TC-T72-EG-001` | 1 | `EG` | 异常输出 | OpenList 流式返回 HTML 报错页（即使 `verify_sha256=False`） | 100% 拦截清理 `.part` 并返 RFC 9457 `502` | 通过 | Pass | 无缺陷 |
| T7.2 | `TC-T72-ST-001/002` | 2 | `ST` | 服务超时 | 模拟范围：`FakeOpenList` 模拟流式传输中途 `ReadTimeout`，不涉外网（持续 3 次超时清理 `.part` 返 504；前 2 次超时第 3 次恢复） | 2/2 精准重试与零 `.part` 脏残片 | 2/2 通过 | Pass | 无缺陷 |
| T7.3 | `TC-T73-EP-001/002` | 2 | `EP/DT` | 三端 E2E / 黄金集 | 完整模拟本机 5 份批次（双分支 + 1 失败 3 次强同步）→清空暂存→AI 补全→**关闭本机数据库**→实验室独立差集/检索/SHA256 原子落盘；15 篇中英文顶会顶刊黄金集离线切分与 URL 零幻觉校验 | 端到端离线解耦与 15 篇黄金集 100% 达标 | 2/2 通过 | Pass | E2E 中 `enricher` 实测检出模拟检索词多领域冲突并前置提示，验证了冲突检测链路有效 |
| T7.3 | `TC-T73-EG-001` | 1 | `EG` | 安全门禁 AC-7 | 审计 `AppSettings`、`run_pc.ps1`、`run_lab.sh` 与全库源码：默认端口回环绑定 `127.0.0.1`、零 `0.0.0.0`、零硬编码凭据、零残留 0 字节业务 Python 文件 | AC-7 全项安全与完整性门禁通过 | 通过 | Pass | 无缺陷 |
| T7.3 | `TC-T73-ST-001` | 1 | `ST` | 服务超时 | 模拟范围：三端共享网盘桩强制读超时，不涉外网 | 实验室端凭本地有效只读缓存持续提供清单查询不中断 | 通过 | Pass | 无缺陷 |
| T8.1 | `TC-T81-EP-001~004` | 4 | `EP` | 正常输入 | `datahugger` 拉取 Zenodo 落地页；UCI `/static/public/<id>/*.zip` 自动提链与 DOI 302 跳转解析；`probe_remote_size` 解析 `Content-Length` 与 Zenodo API 文件体积；`code_build` 优先提取 `README.md` 成品链或调用 `D:\conda_envs\ts_builder\python.exe` 执行构建脚本 | 4/4 全链路拉取与构建精准通过，零伪装 HTML 落盘 | 4/4 通过 | Pass | 调试期修复 3 项真实问题：① `respx` 测试补全真实 302 重定向链；② Windows AppContainer 沙箱下对外部 `ts_builder` 遇 `PermissionError` 回退 `sys.executable`；③ 惰性导入 `datahugger` 并在 `pyproject.toml` 过滤三方 `jsonpath_ng` 弃用警告实现 0 Warnings |
| T8.1 | `TC-T81-EP-005/BVA-001` | 2 | `EP/BVA` | 信息缺失/边界 | 上游无 `Content-Length` 时体积探测如实返回 `None`；流式下载精确放行 `== max_bytes`、超 1 字节即刻中止 | 绝不捏造体积；临界 `max_bytes` 边界精确放行/熔断 | 2/2 通过 | Pass | 无缺陷 |
| T8.1 | `TC-T81-DT-001/002` | 3 | `DT` | 信息矛盾 | `physionet.org` 实名医学库前置拦截（直链与 `probe_remote_size` 双拦截）；单份实测体积突破 `max_bytes` 抛 `CapacityOverflowError` 并清 `.part` | 零浪费下载带宽、不将版本号 `2.0` 误判为非法后缀 | 3/3 精准拦截 | Pass | 无缺陷 |
| T8.1 | `TC-T81-EG-001/002` | 2 | `EG` | 异常输出 | HTML 落地页无有效数据链接且 `datahugger` 抛异常；`datahugger` 返回空产出目录 | 均抛出结构化 `AcquireError` 且清理残片 | 2/2 通过 | Pass | 无缺陷 |
| T8.1 | `TC-T81-ST-001/002` | 2 | `ST` | 服务超时 | 模拟范围：`respx` 模拟 `HEAD` 探测超时、`datahugger` 注入桩模拟超时，不访问公网 | `probe_remote_size` 超时优雅降级返回 `estimated_bytes=None`；下载超时安全报错无脏残片 | 2/2 通过 | Pass | 无缺陷 |
| T8.2 | `TC-T82-BVA-001/EP-001/002` | 3 | `BVA/EP` | 正常输入 | `400B + 450B <= 1000B` 装入本批整批推送网盘，第 3 份 `300B` 溢出延后保持 `pending` 留待下一批且零下载；队总和未满 80 GB 队空自动整批推送；取消 5 份硬上限支持 6 份小数据集同批处理 | 3/3 动态容量切批、延后留存与队空自动推送均精准命中，且 `BATCH_JOBS` 持久化记录 `max_batch_bytes` / `staged_bytes` | 3/3 通过 | Pass | Red 期 `run_batch` 缺 `max_batch_bytes`/`size_prober` 全部失败；设计阶段前置识别“末项失败导致已暂存项漏推”与“离线自定义下载桩不应发真实 `HEAD`”两项关键架构隐患并一次写对，实现后 59/59 一次全绿 |
| T8.2 | `TC-T82-EP-003` | 1 | `EP` | 信息缺失 | 探测返回 `estimated_bytes=None` 时按实测落盘字节累加：第 1 份 `700B` 装入，第 2 份 `400B` 触发超限清理暂存延后至下一批并推送第 1 份 | 未知体积仍严格受 80 GB 容量门控保护 | 通过 | Pass | 无缺陷 |
| T8.2 | `TC-T82-DT-001` | 1 | `DT` | 信息矛盾 | 同批次混入单份超上限（`2000B > 1000B`）、PhysioNet 受限站与正常项 `200B` | 前两项免重试直接记入 `FAILURE_LOGS`（杜绝无限延后死循环），正常项照常推送成功 | 通过 | Pass | 无缺陷 |
| T8.2 | `TC-T82-EG-ST-001/EP-004` | 2 | `EG/ST/EP` | 异常/超时/API | 模拟范围：`FakeStorageAdapter` 模拟整批推送 1 份持续失败 + 1 份瞬时超时后恢复，不涉真实网盘；`POST /api/batches/trigger` 与 `GET /api/batches` 返回 80 GiB 上限及全量可下载队 | 失败项隔离记账不丢失成功项，瞬时超时重试恢复；API 自动选全部 6 份带链项 | 2/2 通过 | Pass | 同步在 `pc_app/db.py` `init_db()` 补齐旧 SQLite 自动 `ALTER TABLE` 补列迁移，确保历史 `mirror.db` 零数据损失升级 |
| T8.3 | `TC-T83-EP-001/002` | 2 | `EP` | UI 集成 | `GET /api/pipeline/state`、`/pipeline`、`/`、`/api/settings` 与 `/settings` 渲染 80.00 GB 暂存容量仪表盘、`probe_capacity` 拓扑节点与 `ts_builder` 解释器路径 | 2/2 前端页面与轮询 API 字段 100% 对齐 v2.0 规范 | 2/2 通过 | Pass | Red 期因缺 `staging_used_bytes`/`max_batch_bytes`/`builder_python` 失败，实现后全绿 |
| T8.3 | `TC-T83-EP-003/ST-001` | 2 | `EP/ST` | UI/断电恢复 | 左侧 15+ 批次项固定高度可滚动（`.batch-items-scroll`）与未运行项显示 `待执行`；`clear_batch_history=True` 彻底清列表并复原失孤失败项；服务重启自动将断电遗留 `running` 转为 `paused_cleanup` | 2/2 侧边栏不撑变形、一键清空即刻消失、断电重启零 503 死锁 | 2/2 通过 | Pass | 修复了 `clear-stale` 仅删 `planning` 批次以及意外断电锁死 `/api/staging/cleanup` 的真实问题 |
| T8.1+ | `TC-HTML-EP-001~004` | 4 | `EP` | 正常输入 | `datahugger` 不支持 UCI DOI 自动回退 `httpx` + UCI 解析；UCI JS 空壳走官方 `/api/dataset?id=`；无后缀语义按钮经 `HEAD` + `Content-Disposition` 识别文件名；NOAA 目录页经独立 AI 2 跳跟进下载 `.tar.gz` | 4/4 全链路解析并校验通过，AI 严格零历史（`len(messages)==2`） | 4/4 通过 | Pass | 补全 `HtmlLinkSelection` 白名单约束与响应头文件名推导，实测修复 UCI `10.24432/C58C86` 漏过回退的问题 |
| T8.1+ | `TC-HTML-EG-001/BVA-001` | 2 | `EG/BVA` | 异常/边界 | AI 编造页面白名单之外的 URL 被代码 100% 拦截；套娃互指 HTML 严格止步 2 跳并防环 | 零幻觉请求、绝不死循环 | 2/2 通过 | Pass | 无缺陷 |
| T8.1+ | `TC-HTML-EP-005/006/DT-001/ST-001` | 4 | `EP/DT/ST` | 论文/HF 兜底与超时 | 原 HTML 失败自动拉取关联论文 `repo_url` 原始 `README.md` 提链下载；HF 公开基准库目录树精准归一化文件名匹配（无关名零误下）；模拟 `respx`/LLM 超时优雅降级 | 4/4 精准命中或安全拒绝，绝不张冠李戴 | 4/4 通过 | Pass | 无缺陷 |
| T8.5 | `AUDIT-BUG-001~008` | 7 | `EP/DT/ST/EG` | 跨层业务审计 | ① 详情页「重下」真正排队执行批次；② 详情页编辑弹窗暴露 `access_url`/`acquisition_type`；③ `from-url` API 与网页 `run_immediately` 真实调度；④ 活跃批次 409 并发互斥锁；⑤ 实验室流式下载禁止 `read_bytes()` 防 GB 级 OOM；⑥ `/intake`、`/settings`、`/pipeline` 静默按钮与旧 `/5` 文案修复；⑦ `PUT` 拒绝清空 `direct_download` URL | 7/7 审计用例先全红再全绿，101/101 关联回归零回归 | 7/7 通过 | Pass | 8 项均为真实端到端业务漏测缺陷，已逐一补全修复并固化为长期防回归审计用例 |
| T8.6 | `TC-DL-EP-001~002/DT-001/BVA-001/UI-001` | 5 | `EP/BVA/DT/ST` | 断点续传与进度条 | 模拟大文件下载中途抛 `ssl.SSLEOFError` 后发 `Range: bytes=<offset>-` 206 无损拼合；不支持 Range 返回 200 时自动截断防双倍拼接；续传总字节严格受 `max_bytes` 门控；`/api/pipeline/state` 与 `/pipeline` 实时暴露下载进度条/网速/ETA | 5/5 全绿（关联 66/66 全绿，0 警告） | 5/5 通过 | Pass | **TDD 捕获真实缓冲缺陷**：`httpx` `iter_bytes(chunk_size=131072)` 会在内部攒满 128KB 才落盘导致异常前尾块丢失，改用默认零缓冲 `iter_bytes()` 后立即修复 |

## 2026-12-31 采集与镜像入库故障回归

现场取证只读访问本机数据库、暂存文件、流水线状态接口和 OpenList 镜像目录。回归用例使用临时 SQLite 和模拟服务，不向真实网盘上传文件。可用 `python -m pytest -q -k incident` 单独复跑。

| 用例 | 技术与类别 | 输入及模拟范围 | 预期 | 实测与处理 |
| --- | --- | --- | --- | --- |
| test_incident_paper_identity_comes_from_source | DT 信息矛盾 | 模拟 AI 返回错误论文 ID 和标题 | 保留本地论文身份 | 通过。修复前返回模型的错误 ID，现以原始论文元数据为准 |
| test_incident_noaa_station_is_not_global_dataset | EG 异常输出 | respx 模拟含多个站点 CSV 的 NOAA 年目录 | 阻止将首个分片当成全集 | 通过。未请求首个站点，提示需要完整归档 |
| test_incident_zenodo_timeout_is_bounded | ST 服务超时 | respx 模拟 Zenodo API 读取超时 | 向外层报告超时，不进入无限等待的备用下载器 | 通过。此前异常被吞掉并转交 datahugger |
| test_incident_failure_sync_does_not_abort_queue[transient] | ST 服务超时 | 模拟存储首次同步失败，下一项为正常 CSV | 后续项发布且网盘有前项失败记录 | 通过。原先中断于 record_failure，现全量发布时补齐记录 |
| test_incident_failure_sync_does_not_abort_queue[persistent] | ST 服务超时 | 模拟网盘始终不可用 | 后续项仍执行，保留文件和失败记录，提示文档待同步 | 通过。无虚假成功，未遗留 running |
| test_incident_interrupted_worker_releases_running_job | EG 异常输出 | 模拟容量探测器抛出异常 | 保存真实失败节点，释放运行锁 | 通过。批次为 failed，页面可识别 probe_capacity |
| test_incident_running_worker_cannot_be_cleared | DT 信息矛盾 | TestClient 带有活动批次及部分下载文件 | 保护运行记录与暂存 | 通过。清历史返回 409，清暂存返回 503。原清理成功用例改用已结束批次 |
| test_incident_stream_upload_rewinds_after_gateway_error | ST 正常输入与重试 | 禁止 Path.read_bytes，respx 首次返回 503，第二次成功 | 两次 PUT 均含完整原始数据 | 通过。修复前整文件读入内存，现逐次打开并流式发送 |
| test_incident_stream_download_cleans_partial_on_disconnect | EG 异常输出 | 模拟流中途断开，目标原有文件 | 保留旧文件并清理下载碎片 | 通过。原子替换仅在完整传输后进行 |

另用现场已通过校验的 UCI 电力 ZIP 副本复放单项计划。用临时文件夹代替网盘，运行 run_batch、LabCatalogService 和 LabPullService。检索、拉取和 SHA-256 核对通过，文件大小 261335609 字节，摘要为 `f6c4d0e0df12ecdb9ea008dd6eef3518adb52c559d04a9bac2e1b81dcfc8d4e1`。该验证不覆盖百度网盘写入、远端实验室网络或真实模型调用。
全量离线回归 648 项通过，1 项 live_llm 未运行，耗时 134.27 秒。首次执行临时 Git 仓库写入触发 Windows 路径过长，改用项目内短路径作为 pytest 独立临时目录后全量通过。

## 2026-12-31 逐份发布与暂存复用

本次修订以每项独立发布为验收条件。队列结束时批次为 `completed`，单项仍可为失败或延后。旧记录中的批次检空和整批失败预期仅适用于旧版本。使用临时 SQLite、临时目录及模拟网络隔离生产数据。

| 用例 ID 与方法 | 前置与输入 | 预期 | 实测与修复 | 结果 |
|---|---|---|---|---|
| TC-T82-BVA-001 边界值 | 1000 B 上限，依次 400、450、300 B | 下载下一项前已发布上一项并释放空间 | 总量超过 1000 B，三项均成功，消除累计上限 | 通过 |
| TC-T82-EP-003 等价类 | 未知大小，700、400 B，上限 1000 B | 重用已释放空间 | 两项已发布 | 通过 |
| test_incident_probe_error_is_isolated 异常推测 | 探测器抛异常 | 单项失败且队列正常结束 | 替代旧 interrupted_worker 用例，异常在探测阶段隔离 | 通过 |
| test_streaming_retained_upload_defer_only_one_then_resume 状态转换 | 模拟 700 B 上传失败，随后 500、300 B | 延后 500 B，发布 300 B，重试复用 700 B | 两轮仅下载三次，最终暂存已清 | 通过 |
| test_streaming_verifier_exception_and_failed_download_leave_next_item_clean 异常推测 | 校验器抛 ValueError，第二项下载超时，第三项正常 | 记录两项失败，第三项发布 | 两项隔离，第三项成功，无残留 | 通过 |
| test_streaming_migrate_legacy_status_preserves_children 状态转换 | 旧 SQLite 状态约束及子表，重复迁移 | 允许 failed，保留外键 | 原子升级后子表保留，外键检查无错误 | 通过 |
| test_streaming_bad_plan_does_not_drop_valid_peer 判定表 | 模拟分组计划中首项非法 | 拆分隔离错误项 | 仅首项失败，第二项发布 | 通过 |
| test_streaming_openlist_retries_temporary_500_on_read 状态转换 | 模拟 HTTP 500 后 200 | 有限重试 | 重读成功 | 通过 |
| test_streaming_ddgs_no_results_falls_back_to_paper_evidence 等价类 | 模拟 DDGS 无结果异常 | 返回空搜索证据 | 不再抛出接口错误，允许沿用论文证据 | 通过 |
| test_streaming_zenodo_resume_uses_record_file_without_redownloading 状态转换 | 部分 ZIP 与模拟 HTTP 206 | 复用先前字节 | 从断点续传并完成文件 | 通过 |

在项目虚拟环境执行 `pytest tests/unit tests/integration -m "not live_llm" -q -p no:cacheprovider`，使用独立短路径临时目录。655 项通过，1 项按标记排除，耗时 122.52 秒。真实模型、百度网盘及本机实验室端的单独验收见[真实业务验收](../真实业务验收.md)。
