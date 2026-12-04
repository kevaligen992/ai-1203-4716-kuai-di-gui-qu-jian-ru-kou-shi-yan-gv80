# 快递柜取件入口实验后端契约规范（SPEC）

## 1. 业务目标与数据流

本服务面向末端驿站快递柜取件入口 A-B 实验分析与线上安全控制，按以下顺序处理每个批次：

1. **M1 `locker_layer_registry`**：在 SQLite WAL 中维护实验域（`experiment_domains`）与实验层（`experiment_layers`）。所有时间窗与流量槽均满足半开区间 `[start, end)`，所有变更均须携带 `expected_version` 乐观锁。
2. **M2 `ortho_hash_splitter`**：对每条取件请求强制解析带时区偏移的 ISO-8601 时间戳并归一为 UTC，按 `sha256(layer_id|hash_salt|unit_key|utc_time_bucket)` 映射至 `[0, bucket_modulus)`。若层已处于 `ROLLED_BACK` 状态或超出有效时段，立即回落到 `control_variant_id`。
3. **M3 `mutex_domain_guard`**：校验域继承关系无环（DAG），按 `code_version + domains_digest + upstream_layers_digest` 维护互斥查找缓存。在 `mutex` 域下，同一取件单元命中多个实验组时仅保留哈希槽靠前的层，其余层降级至控制组并输出串流冲突记录；`shared_orthogonal` 域允许正交叠加。
4. **M4 `srm_chi_detector`**：基于稳定 `LogSumExp/Softmax` 计算先验分布，执行 Pearson 卡方与 G-test 检验。零总曝光返回 `EMPTY_EXPOSURE`，存在零曝光活跃桶返回 `ZERO_BUCKET_ANOMALY`，总曝光不足最小阈值返回 `INSUFFICIENT_SAMPLE`，严禁出现 `0/0` 或 `NaN`。
5. **M5 `pickup_guardrail_eval`**：严格仅用 `event_ts_utc < cutoff_utc` 的历史数据拟合特征均值/标准差与温度缩放参数 `T`，在评估窗口中检测 OOD 流量（标准化距离超限或高能量异常）并执行拒识，计算各变体超时率、客诉率、相对控制组升幅与安全 PR-AUC。
6. **M6 `breaker_rollback_ctl`**：当任一启用策略触发（SRM 严重失配、零桶异常、护栏越界、OOD 占比超限、互斥串流）时，以乐观锁将目标层切换为 `ROLLED_BACK`、设置 `forced_variant_id = control_variant_id` 并递增 `version`。若检测到并发陈旧版本，拒绝覆写并返回 `REJECTED_STALE_VERSION`。
7. **M7 `experiment_decision_log`**：将最终裁决（`CONTINUE_EXPERIMENT` / `HOLD_AND_ROLLBACK` / `DEFER_INSUFFICIENT_DATA` / `CONFLICT_RETRY_REQUIRED`）绑定层前后版本号、配置 SHA-256 摘要与完整证据写入 `experiment_decisions` 表，支持通过同目录临时文件 + `fsync` + `os.replace` 原子导出带 `sha256_checksum` 的 JSON 快照。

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
- 裁决快照 JSON 导出严禁直接覆写目标文件，必须经同目录临时文件落盘刷新后通过 `os.replace` 原子替换。
