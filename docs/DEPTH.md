# 深度设计与模块登记（parcel_locker_ab）

- 领域分类：`AI/ML - 搜索与推荐`
- 交互形态：`CLI/API`（纯后端标准库服务，无 Web 页面）
- 架构拓扑：严格单向 DAG（`M1 -> M2 -> M3 -> M8 -> {M4, M5} -> M6 -> M7`），跨模块仅引用公开门面（`__init__.py` / `contracts.py` / `service.py`），无循环依赖，无通用工具杂烩文件。

## 功能模块

| 模块编号 | 模块名称 | 核心职责 | 核心源码文件 | 独立测试文件 |
|---|---|---|---|---|
| M1 | `locker_layer_registry` | 正交实验层与流量桶 SQLite WAL 持久化、半开生效窗与乐观锁防覆盖 | `src/parcel_locker_ab/locker_layer_registry/contracts.py` `src/parcel_locker_ab/locker_layer_registry/service.py` | `tests/test_locker_layer_registry.py` |
| M2 | `ortho_hash_splitter` | 确定性 SHA-256 盐值哈希分桶、层间正交分配与混合时区统一 UTC 归一 | `src/parcel_locker_ab/ortho_hash_splitter/contracts.py` `src/parcel_locker_ab/ortho_hash_splitter/service.py` | `tests/test_ortho_hash_splitter.py` |
| M3 | `mutex_domain_guard` | 互斥域/共享正交层串流检测、域拓扑环校验与上游配置变更缓存失效 | `src/parcel_locker_ab/mutex_domain_guard/contracts.py` `src/parcel_locker_ab/mutex_domain_guard/service.py` | `tests/test_mutex_domain_guard.py` |
| M4 | `srm_chi_detector` | 样本比例失配 SRM 卡方/G-test 检测、稳定 LogSumExp/Softmax 与零曝光安全语义 | `src/parcel_locker_ab/srm_chi_detector/contracts.py` `src/parcel_locker_ab/srm_chi_detector/service.py` | `tests/test_srm_chi_detector.py` |
| M5 | `pickup_guardrail_eval` | 超时/客诉护栏评估、严格历史窗防未来穿越、温度缩放置信度校准与 OOD 拒识 | `src/parcel_locker_ab/pickup_guardrail_eval/contracts.py` `src/parcel_locker_ab/pickup_guardrail_eval/service.py` | `tests/test_pickup_guardrail_eval.py` |
| M6 | `breaker_rollback_ctl` | 护栏越界/SRM 失配/互斥串流自动熔断回切基线并带版本乐观锁递进 | `src/parcel_locker_ab/breaker_rollback_ctl/contracts.py` `src/parcel_locker_ab/breaker_rollback_ctl/service.py` | `tests/test_breaker_rollback_ctl.py` |
| M8 | `exposure_reconciliation_ledger` | 版本绑定的曝光幂等收据、迟到互斥让路凭据（PENDING/CONFIRMED）、柜机总数对账与 SRM 可发布结论门控 | `src/parcel_locker_ab/exposure_reconciliation_ledger/contracts.py` `src/parcel_locker_ab/exposure_reconciliation_ledger/service.py` | `tests/test_exposure_reconciliation_ledger.py` |
| M7 | `experiment_decision_log` | 绑定实验分层版本与熔断状态的 SQLite WAL 裁决账本与原子 JSON 快照导出 | `src/parcel_locker_ab/experiment_decision_log/contracts.py` `src/parcel_locker_ab/experiment_decision_log/service.py` | `tests/test_experiment_decision_log.py` |

## 深度陷阱登记（TRAP）

| TRAP 编号 | 场景与风险 | 防御实现策略 | 代码处理位置 | 回归测试定位 |
|---|---|---|---|---|
| TRAP-31 | 桶先验 Logits 达到 `±500` 时直接 `exp(x)` 导致上溢 `Inf/NaN` 或下溢 `0/0` | 在 `stable_logsumexp` 与 `stable_softmax` 中减去局部最大值 `max(logits)` 并采用 `math.fsum` 精确求和 | `src/parcel_locker_ab/srm_chi_detector/service.py:18` | `tests/test_srm_chi_detector.py::TestSrmChiDetector::test_trap31_extreme_logits_logsumexp_and_softmax_stability` |
| TRAP-42 | 在线护栏基线统计量与温度参数拟合若混入评估截点之后的未来事件会造成特征穿越 | `fit_historical_baseline` 强制过滤 `event_ts_utc < cutoff_utc` 并统计被剔除的未来记录数，保证未来样本变动零影响 | `src/parcel_locker_ab/pickup_guardrail_eval/service.py:153` | `tests/test_pickup_guardrail_eval.py::TestPickupGuardrailEval::test_trap42_no_future_leakage_in_baseline_stats` |
| TRAP-43 | 空曝光桶、零曝光分桶或全负类（零超时/零客诉）样本导致 `0/0` 除零或指标虚高 | 显式定义 `EMPTY_EXPOSURE`、`ZERO_BUCKET_ANOMALY`、`ZERO_POSITIVE_SAFE` 状态码并计算安全 PR-AUC 与空桶计数 | `src/parcel_locker_ab/srm_chi_detector/service.py:106` `src/parcel_locker_ab/pickup_guardrail_eval/service.py:67` | `tests/test_srm_chi_detector.py::TestSrmChiDetector::test_trap43_zero_exposure_and_empty_bucket_safe_semantics` `tests/test_pickup_guardrail_eval.py::TestPickupGuardrailEval::test_trap43_imbalanced_zero_positive_metrics_safe` |
| TRAP-44 | 过自信原始 Logits 盲目放行与分布外（OOD）异常大件/极端滞留流量误判 | 基于历史验证集黄金分割搜索拟合温度参数 `T` 降低 ECE，并用标准化特征 L2 距离与能量分数显式标记 OOD 拒识 | `src/parcel_locker_ab/pickup_guardrail_eval/service.py:216` | `tests/test_pickup_guardrail_eval.py::TestPickupGuardrailEval::test_trap44_temperature_calibration_and_ood_rejection` |
| TRAP-54 | 实验域依赖成环或上游层盐值/分桶修改后继续复用陈旧互斥矩阵缓存 | 使用 Kahn 拓扑排序拦截域依赖环，并将缓存键绑定 `code_version + domains_digest + upstream_layers_digest` 实现自动失效重算 | `src/parcel_locker_ab/mutex_domain_guard/service.py:34` | `tests/test_mutex_domain_guard.py::TestMutexDomainGuard::test_trap54_cycle_detection_and_config_change_cache_invalidation` |
| TRAP-11 | 快递柜上报混用 UTC `Z` 与东八区 `+08:00` 偏移导致同一时刻落入不同时间桶 | `normalize_utc_datetime` 与 `compute_utc_time_bucket` 统一转换至 UTC 后生成小时/日桶键并参与 SHA-256 哈希 | `src/parcel_locker_ab/ortho_hash_splitter/service.py:27` | `tests/test_ortho_hash_splitter.py::TestOrthoHashSplitter::test_trap11_mixed_timezone_normalizes_to_same_utc_bucket` |
| TRAP-23 | 实验生效时段与分桶边界两端闭区间引起相邻时段/桶重复计入或边界漏算 | 生效时间窗 `[effective_start_utc, effective_end_utc)` 与流量槽 `[bucket_start, bucket_end)` 均严格采用半开区间语义 | `src/parcel_locker_ab/locker_layer_registry/service.py:68` | `tests/test_locker_layer_registry.py::TestLockerLayerRegistry::test_trap23_half_open_window_and_bucket_boundaries` |
| TRAP-26 | 并发运维改配或迟到的熔断回写以旧版本号覆盖最新生效实验层配置 | SQLite `UPDATE ... WHERE layer_id = ? AND version = ?` 乐观锁保护，版本不匹配即拒写并返回冲突详情 | `src/parcel_locker_ab/locker_layer_registry/service.py:224` `src/parcel_locker_ab/breaker_rollback_ctl/service.py:85` | `tests/test_locker_layer_registry.py::TestLockerLayerRegistry::test_trap26_optimistic_lock_rejects_stale_update` `tests/test_breaker_rollback_ctl.py::TestBreakerRollbackCtl::test_trap26_stale_breaker_writeback_rejected` |
| TRAP-61 | 互斥让路到基线后柜机实曝总数对得上，但让路凭据晚到；照普通基线比例计算会把让路造成的基线占比升高误报为 SRM 失配 | 让路先登记 `PENDING` 凭据；凭据未齐时只发布「总数已对账」并暂缓 SRM（`PENDING_YIELD_DEFER`），临时朴素 SRM 仅作排查证据；凭据确认后扣除让路、仅对随机化池跑调整后 SRM 再发布 | `src/parcel_locker_ab/exposure_reconciliation_ledger/service.py:280` | `tests/test_exposure_reconciliation_ledger.py::TestExposureReconciliationLedger::test_trap61_pending_yield_withholds_srm_but_balances_cabinet_totals` `tests/test_exposure_reconciliation_ledger.py::TestExposureReconciliationLedger::test_trap61_late_credential_confirmation_releases_adjusted_srm` |
| TRAP-62 | 互斥配置并发换版时，单次曝光混用新旧两套分桶/盐值规则，污染跨代际 SRM 统计 | 幂等键与让路凭据均绑定 `layer_version + config_digest`；换版后同请求落入新代际独立行，对账按代际分组，收据永不跨版本 | `src/parcel_locker_ab/exposure_reconciliation_ledger/service.py:38` `src/parcel_locker_ab/exposure_reconciliation_ledger/service.py:118` | `tests/test_exposure_reconciliation_ledger.py::TestExposureReconciliationLedger::test_trap62_concurrent_config_swap_never_mixes_rule_generations` |
| TRAP-63 | 分流成功但回执丢失，客户端重试同一请求导致重复记曝光，虚增样本量并扭曲 SRM | 曝光收据以 `sha256(request_id|layer_id|layer_version|config_digest)` 为主键幂等落库，重试返回既有行（`inserted=False`）且计数不增加 | `src/parcel_locker_ab/exposure_reconciliation_ledger/service.py:118` | `tests/test_exposure_reconciliation_ledger.py::TestExposureReconciliationLedger::test_trap63_retried_request_with_lost_receipt_is_not_double_counted` |
