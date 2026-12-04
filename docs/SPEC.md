# 快递柜取件入口实验后端契约规范（SPEC）

## 1. 业务目标与数据流

本服务面向末端驿站快递柜取件入口 A-B 实验分析与线上安全控制，按以下顺序处理每个批次：

1. **M1 `locker_layer_registry`**：在 SQLite WAL 中维护实验域（`experiment_domains`）与实验层（`experiment_layers`）。所有时间窗与流量槽均满足半开区间 `[start, end)`，所有变更均须携带 `expected_version` 乐观锁。
2. **M2 `ortho_hash_splitter`**：对每条取件请求强制解析带时区偏移的 ISO-8601 时间戳并归一为 UTC，按 `sha256(layer_id|hash_salt|unit_key|utc_time_bucket)` 映射至 `[0, bucket_modulus)`。若层已处于 `ROLLED_BACK` 状态或超出有效时段，立即回落到 `control_variant_id`。
3. **M3 `mutex_domain_guard`**：校验域继承关系无环（DAG），按 `code_version + domains_digest + upstream_layers_digest` 维护互斥查找缓存。在 `mutex` 域下，同一取件单元命中多个实验组时仅保留哈希槽靠前的层，其余层降级至控制组并输出串流冲突记录；`shared_orthogonal` 域允许正交叠加。
4. **M4 `srm_chi_detector`**：基于稳定 `LogSumExp/Softmax` 计算先验分布，执行 Pearson 卡方与 G-test 检验。零总曝光返回 `EMPTY_EXPOSURE`，存在零曝光活跃桶返回 `ZERO_BUCKET_ANOMALY`，总曝光不足最小阈值返回 `INSUFFICIENT_SAMPLE`，严禁出现 `0/0` 或 `NaN`。
5. **M5 `pickup_guardrail_eval`**：严格仅用 `event_ts_utc < cutoff_utc` 的历史数据拟合特征均值/标准差与温度缩放参数 `T`，在评估窗口中检测 OOD 流量（标准化距离超限或高能量异常）并执行拒识，计算各变体超时率、客诉率、相对控制组升幅与安全 PR-AUC。
6. **M6 `breaker_rollback_ctl`**：当任一启用策略触发（SRM 严重失配、零桶异常、护栏越界、OOD 占比超限、互斥串流）时，以乐观锁将目标层切换为 `ROLLED_BACK`、设置 `forced_variant_id = control_variant_id` 并递增 `version`。若检测到并发陈旧版本，拒绝覆写并返回 `REJECTED_STALE_VERSION`。M8 暂缓（让路凭据未齐 / 总数未对账）的 SRM 结论不参与熔断判定，避免把基线让路误判成真失配。
7. **M8 `exposure_reconciliation_ledger`**：把 M3 在线互斥裁定接入 M4 的 SRM 审计。每条真实曝光以 `sha256(request_id|layer_id|layer_version|config_digest)` 为幂等键落入 SQLite WAL 收据表，同请求重试在同一规则代际内折叠为一条（TRAP-63，丢回执不重复记曝光）；每条收据与让路凭据均绑定 `layer_version + config_digest`，换版后落入新代际，单次曝光不混用新旧规则（TRAP-62）。互斥让路先登记为 `PENDING` 凭据，迟到后可幂等确认；凭据未齐时柜机实曝总数仍可对账平衡，但 SRM 结论暂缓（`PENDING_YIELD_DEFER`），仅保留「照普通基线计算」的临时结果作为排查证据、禁止发布，避免误报（TRAP-61）。对账同时校验柜机实曝总数与请求数是否一致，不一致返回 `TOTAL_MISMATCH_DEFER` 并暂缓 SRM；空账本返回 `EMPTY_LEDGER_DEFER`。
8. **M7 `experiment_decision_log`**：将最终裁决（`CONTINUE_EXPERIMENT` / `HOLD_AND_ROLLBACK` / `DEFER_INSUFFICIENT_DATA` / `CONFLICT_RETRY_REQUIRED` / `DEFER_PENDING_EVIDENCE`）绑定层前后版本号、配置 SHA-256 摘要与完整证据（含 M8 对账结果、可发布结论清单与阻塞原因）写入 `experiment_decisions` 表，支持通过同目录临时文件 + `fsync` + `os.replace` 原子导出带 `sha256_checksum` 的 JSON 快照。

## 2. 核心数据契约

### 2.1 `ExperimentLayer`

- `layer_id` (`str`): 唯一实验层标识，如 `layer_qr_shortcut`。
- `domain_id` (`str`): 所属实验域标识。
- `hash_salt` (`str`): 分桶哈希盐值，不同正交层必须独立配置。
- `effective_start_utc` / `effective_end_utc` (`str`): 规范化 UTC 时间戳，构成半开区间 `[start, end)`。
- `status` (`ACTIVE | PAUSED | ROLLED_BACK | ARCHIVED`): 当前生命周期状态。
- `version` (`int`): 单调递增的乐观锁版本号，起始值 `1`。
- `buckets` (`list[TrafficBucket]`): 互不重叠的半开流量槽 `[bucket_start, bucket_end)`，`expected_ratio` 之和为 `1.0`。

### 2.2 `PickupMetricEvent`

- `event_id`, `layer_id`, `variant_id`, `event_timestamp`（必须包含时区偏移）
- `dwell_hours` (`float`), `parcel_weight_kg` (`float`), `retry_attempts` (`int`): OOD 分布距离检测特征
- `risk_logit` (`float`): 上游风险模型未校准原始 Logit
- `is_timeout` (`bool`), `is_complaint` (`bool`): 超时与客诉真实标签

## 3. HTTP 状态码与错误处理

- `200 OK`：查询、分桶、审计、熔断评估与导出成功。
- `400 Bad Request`：JSON 解析失败、缺少必填字段或非法时间戳格式。
- `404 Not Found`：路由不存在或目标 `layer_id` 未注册。
- `409 Conflict`：乐观锁版本号不匹配（`StaleVersionConflictError`）。
- `422 Unprocessable Entity`：分桶重叠、半开窗非法或域拓扑存在环依赖（`DomainTopologyCycleError`）。

## 4. 持久化与一致性要求

- SQLite 连接初始化强制执行 `PRAGMA journal_mode=WAL;`、`PRAGMA synchronous=NORMAL;`、`PRAGMA foreign_keys=ON;`。
- 所有写操作包裹在 `BEGIN IMMEDIATE` 事务内，避免并发写锁竞争与半提交状态。
- M8 曝光收据以幂等键为主键、让路凭据以 `(yielded_layer_id, yielded_layer_version, request_id)` 唯一索引落库；同请求重试返回既有行（`inserted=False`），计数不重复增加。
- M8 对账审计（`reconciliation_audits`）与 M7 裁决共享同一 WAL 数据库，账本中同时保留临时朴素 SRM（仅供排查）与可发布的调整后 SRM（扣除已确认让路后的随机化池审计）。
- 裁决快照 JSON 导出严禁直接覆写目标文件，必须经同目录临时文件落盘刷新后通过 `os.replace` 原子替换。

## 5. M8 可发布结论裁定语义

| 对账裁决 | 触发条件 | 可发布结论 | 熔断影响 |
|---|---|---|---|
| `HEALTHY_PUBLISHABLE` | 总数平衡且无 `PENDING` 让路，调整后 SRM 健康/低样本 | `EXPOSURE_TOTALS_RECONCILED`、`SRM_HEALTHY_PUBLISHABLE` 或 `SRM_INCONCLUSIVE_LOW_VOLUME_PUBLISHABLE` | 不触发 SRM 熔断 |
| `SRM_MISMATCH_PUBLISHABLE` | 证据齐备后调整后 SRM 命中 `SEVERE_SRM`/`ZERO_BUCKET_ANOMALY` | `EXPOSURE_TOTALS_RECONCILED`、`SRM_MISMATCH_PUBLISHABLE` | 允许触发 SRM 熔断 |
| `PENDING_YIELD_DEFER` | 仍有 `PENDING` 让路凭据（让路凭据可能晚到） | 仅 `EXPOSURE_TOTALS_RECONCILED` + `SRM_WITHHELD_PENDING_YIELD_CREDENTIAL` | SRM 不熔断；M7 记 `DEFER_PENDING_EVIDENCE`（互斥串流本身仍可独立熔断） |
| `TOTAL_MISMATCH_DEFER` | 柜机实曝总数与去重请求数不一致（疑似丢回执） | `EXPOSURE_TOTAL_MISMATCH` + `SRM_WITHHELD_EXPOSURE_TOTAL_MISMATCH` | SRM 不熔断、不发布失配 |
| `EMPTY_LEDGER_DEFER` | 该层代际无任何曝光收据 | `SRM_WITHHELD_EMPTY_LEDGER` | 不发布任何统计结论 |
