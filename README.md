> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 快递柜取件入口实验后端（parcel_locker_ab）

面向末端驿站产品实验分析师的纯 Python 3.11 标准库后端服务，覆盖快递柜取件入口正交分层实验配置、确定性 SHA-256 分桶、互斥域防串流校验、版本绑定曝光幂等账本与迟到让路凭据、SRM 样本比例失配检测、超时/客诉护栏与 OOD 拒识评估、自动熔断回切基线以及 SQLite WAL 裁决账本导出。

## 领域与形态

- 领域 / 标准子方向：`AI/ML - 搜索与推荐`
- 核心环节：A-B 实验分流与流量互斥熔断
- 交付形态：纯后端（`CLI/API`，标准库 `ThreadingHTTPServer` + `argparse` + `sqlite3` WAL）
- 依赖策略：零第三方依赖（仅使用 Python 3.11 标准库）
- 默认容器映射端口：`18335:8000`

## 目录结构

- `src/parcel_locker_ab/locker_layer_registry/`：M1 正交实验层与流量桶 SQLite WAL 注册表
- `src/parcel_locker_ab/ortho_hash_splitter/`：M2 确定性 SHA-256 盐值正交分桶与 UTC 时区归一
- `src/parcel_locker_ab/mutex_domain_guard/`：M3 互斥域/共享层防串流、拓扑环检测与缓存自动失效
- `src/parcel_locker_ab/exposure_reconciliation_ledger/`：M8 版本绑定曝光幂等收据、迟到互斥让路凭据、柜机总数对账与 SRM 可发布结论门控
- `src/parcel_locker_ab/srm_chi_detector/`：M4 SRM 卡方/G-test 检验、数值稳定 LogSumExp/Softmax 与零曝光安全处理
- `src/parcel_locker_ab/pickup_guardrail_eval/`：M5 超时取件率/客诉率护栏、历史窗防穿越、温度校准与 OOD 拒识
- `src/parcel_locker_ab/breaker_rollback_ctl/`：M6 护栏与 SRM 自动熔断回切基线及乐观锁版本递进
- `src/parcel_locker_ab/experiment_decision_log/`：M7 裁决账本 SQLite WAL 持久化与原子 JSON 快照导出
- `configs/`：`layers_policy.json`、`guardrail_thresholds.json`
- `sample_data/`：正常批次、异常/脏数据批次、历史校准数据、互斥域拓扑样例、在线互斥对账批次（含让路冲突、丢回执重试与迟到凭据）
- `docs/`：`DEPTH.md`、`SPEC.md`
- `tests/`：8 个模块单元测试文件与 1 个端到端集成测试文件（含 TRAP-61/62/63 回归）

## 快速运行

### 1. 运行单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. CLI 运行正常与异常样例批次

```bash
# 正常实验批次（正交层分流健康、护栏通过，维持实验）
PYTHONPATH=src python3 -m parcel_locker_ab --data-dir ./data run-batch \
  --input sample_data/normal_experiment_batch.json \
  --history sample_data/calibration_history.json \
  --export ./data/normal_decision.json \
  --reset-db

# 异常脏数据批次（SRM 失配、护栏越界、OOD 突刺与陈旧版本冲突）
PYTHONPATH=src python3 -m parcel_locker_ab --data-dir ./data run-batch \
  --input sample_data/dirty_srm_guardrail_batch.json \
  --history sample_data/calibration_history.json \
  --export ./data/dirty_decision.json \
  --reset-db

# 查询已持久化裁决账本
PYTHONPATH=src python3 -m parcel_locker_ab --data-dir ./data inspect-ledger --limit 10
```

### 3. 启动 HTTP API 服务

```bash
PYTHONPATH=src python3 -m parcel_locker_ab --data-dir ./data serve --host 127.0.0.1 --port 18335
```

服务启动后可访问：
- `GET /healthz`：健康状态与 SQLite WAL 日志模式检查
- `GET /routes`：可用 HTTP 接口清单
- `GET /v1/layers`：查看当前域与实验层版本配置
- `POST /v1/layers/update`：带乐观锁版本号修改实验层
- `POST /v1/assign`：执行确定性正交哈希分桶
- `POST /v1/srm/audit`：执行 SRM 卡方检测
- `POST /v1/guardrail/evaluate`：执行超时/客诉护栏与 OOD 评估
- `POST /v1/pipeline/evaluate`：端到端执行分流、互斥、曝光对账、SRM、护栏、熔断与裁决落库
- `GET /v1/decisions`：检索裁决账本历史记录
- `POST /v1/decisions/export`：原子导出带 SHA-256 校验摘要的 JSON 裁决快照
- `GET /v1/exposure/receipts`：按层/版本查询幂等去重曝光收据（TRAP-63）
- `GET /v1/exposure/yields`：查询互斥让路凭据（PENDING/CONFIRMED，TRAP-61）
- `POST /v1/exposure/yields/confirm`：确认迟到的让路凭据并释放 SRM 结论
- `POST /v1/exposure/reconcile`：对账柜机实曝总数并裁定可发布的 SRM 结论
- `GET /v1/exposure/audits`：检索已持久化的曝光对账审计
