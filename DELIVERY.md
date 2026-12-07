# 交付说明：Indexed Job 核对 + Pod 清单读取合批优化（Shard Gate）

日期：2026-12-07　分支：`main`（工作区改动，未提交；按约定不主动 commit）

本次在既有「Indexed Job 分片结果放行核对服务」上，新增**同命名空间 Pod 清单读取合批**能力，并补齐对照演示、自测与文档。原有核对规则、响应格式与断连降级保持不变。

## 1. 需求与实现对照

| 需求 | 实现位置 | 状态 |
|---|---|---|
| 优化 GET 与 POST 两个核对接口 | `app/main.py` 的 `GET .../verification` 与 `POST /api/v1/verify` 共用 `_verify`，统一注入同一个 `PodReadBatcher` | ✅ |
| 同命名空间等待取数的不同 Job 可合批，每批共用一次 Pod 清单读取 | `app/batcher.py` `PodReadBatcher`：按命名空间维护批次，窗口内成员共享一次读取；`K8sClient.list_namespace_pods` 发起不带 labelSelector 的命名空间级列举 | ✅ |
| 首批等待凑批时间上限可配置 | `POD_BATCH_MAX_WAIT_SECONDS`（默认 0.2s，`app/config.py`）；另有 `POD_BATCH_MAX_SIZE`（默认 32）凑满提前开读；窗口为 0 关闭合批 | ✅ |
| 已开始读取的批次不再接收新请求 | 批次 `flush_started` 后置位，新请求凭该标志开新批（`test_flushing_batch_rejects_late_member` 覆盖） | ✅ |
| 每笔核对仍读自己的 Job 和暂存摘要 | `app/service.py`：`get_job` 与 `store.list_reports` 逐请求独立执行，仅 Pod 清单走合批 | ✅ |
| 按原 job-name 标签范围和 UID 归属核对 | 共享清单先经 `service.filter_pods_by_job_name` 按 `job-name` 标签过滤（与服务端 labelSelector 等价），再交给未改动的 `reconcile.reconcile`（ownerReference/controller-uid、完成索引注解、Succeeded、digest 一致性） | ✅ |
| 保留原响应格式 | `reconcile` 输出字段一个未改；实测比对顶层/`counts`/`control_plane` 键集合与旧版完全一致 | ✅ |
| 清单读取失败时依赖它的核对返回待核实，其他命名空间照常，后续批次重新取数 | 读取异常经 `_run_as_leader` 回传全批成员 -> `run_verification` 捕获 `ControlPlaneUnavailable` 返回 `pending_verification/UNVERIFIED`；批次按命名空间隔离；失败批次立即清理，下一笔请求开新批重新读取 | ✅ |
| Docker Compose 启动服务和 K8s 样例端 | `docker-compose.yml` 增 `POD_BATCH_*` 环境变量与 `demo-batching` profile；`Dockerfile` 默认 ENV 同步 | ✅ 交付件完成；本沙箱无 Docker 守护进程，未实际 build（见第 4 节） |
| API 演示：同批/错峰实际 Pod 查询次数与拉回 Pod 数对照 | `scripts/demo_batching.py`（35 项断言，仅标准库）+ 双侧计数（`/api/v1/metrics` 与样例端 `/_mock/pod-stats`） | ✅ 本机实测通过 |
| 试跑一次清单读取失败后的恢复 | 样例端新增 `POST /_mock/pod-outage`（仅 Pod 接口 503，Job 仍可读）；演示场景 C 验证同批待核实、隔离与恢复 | ✅ 本机实测通过 |
| 交付前核对改动并自测 | `tests/` 43 用例全绿、两个端到端演示 67+35 断言、curl 演示、YAML/语法校验；本文件、README | ✅ |

## 2. 合批设计要点

- **作用域**：仅合批 Pod 清单读取，且只在同一命名空间内合批；Job 读取、暂存摘要读取、核对纯逻辑均保持逐请求独立。
- **批次生命周期**（`app/batcher.py`）：首个请求建批成为领导者并在条件变量上等待 `max_wait_seconds`；窗口内同命名空间请求入批，凑满 `max_batch_size` 提前唤醒；窗口结束置 `flush_started`（此后拒绝新成员）并执行唯一一次 `list_namespace_pods`；成功则保存列表、失败则保存异常，唤醒全部跟随者，随后从命名空间表移除批次。
- **跟随者**：加入批次后等待 `flush_done`，与领导者拿到同一份列表或同一个异常，不存在跳过/丢请求。
- **内存过滤等价性**：原路径是服务端 `labelSelector=job-name=<job>`；合批路径读取命名空间全量后，用完全相同的标签键值在内存过滤，再进入原 `reconcile`，因此 UID 归属、索引、相位与摘要规则零改动。
- **关闭开关**：`POD_BATCH_MAX_WAIT_SECONDS=0` 走 `_read_through` 直通，行为退回逐请求读取，便于 A/B 对照与应急关闭。
- **观测**：服务端 `PodReadBatcher.metrics()` 经 `GET /api/v1/metrics` 暴露各命名空间读取次数/拉回 Pod 数/失败数；样例端独立记账 `/_mock/pod-stats`，两侧数字互相印证，不参与核对语义。
- **线程模型**：基于 `threading` 条件变量实现，适配 FastAPI 同步路由的线程池执行；`close()` 在应用关闭时唤醒所有等待者，避免悬挂。

## 3. 自测与实测结果（均在本工作区真实执行）

### 3.1 环境

- 沙箱 Debian 12，Python 3.11.2；**无 docker / compose / kubectl / podman**，无 root。
- 系统 Python 无 pip，通过 get-pip 将 `fastapi==0.115.6 / uvicorn==0.34.0 / httpx==0.28.1 / pytest==8.3.4 / pyyaml` 安装到 `/tmp/pylibs`（仅本机自测，仓库 `requirements*.txt` 不变）。

### 3.2 自动化测试

```
$ PYTHONPATH=/tmp/pylibs python3 -m pytest tests/ -q
43 passed, 1 warning in 6.52s
```

新增/改动用例：

- `tests/test_batcher.py`（8 项）：窗口合批、读取中拒绝迟到者、凑满提前开读、跨命名空间独立批次、失败全批待核实且后续批次恢复、窗口 0 直通、metrics 重置、无命名空间列举能力时退回 job 级源。
- `tests/test_batch_api.py`（6 项）：3 个不同 Job 并发 GET 共享 1 次读取且各自只扫到本 Job Pod；GET+POST 混合同批；错峰分批各读一次；pod 读取失败同批 pending 后恢复；另一命名空间失败批次不影响本命名空间成功核对；窗口 0 关闭合批与 meta 开关。
- 原 29 项用例在重构后全部保持通过（`run_verification` 新增可选 `pod_reader` 参数，缺省行为与旧版一致）。
- 并发用例连续重复 4 轮全绿，无时序抖动；所有 Python 文件 `py_compile`、两个 shell 脚本 `bash -n` 通过。

### 3.3 端到端实测（与 Compose 相同的 uvicorn 模块命令直跑两个进程）

- 样例端 `uvicorn mock_k8s.server:app --port 8080`；核对服务 `DB_PATH=... K8S_API_BASE=http://127.0.0.1:8080 POD_BATCH_MAX_WAIT_SECONDS=0.2 POD_BATCH_MAX_SIZE=32 uvicorn app.main:app --port 8000`，两端 `/healthz` 均 200。
- 原核对规则演示 `scripts/demo.py`：**退出码 0，67 项断言全部通过**（迟报补齐 / 重试冲突 / 断连恢复 / gap 与伪造 UID 严格性），证明合批改造未改变既有结论。
- 新合批演示 `scripts/demo_batching.py`：**退出码 0，35 项断言全部通过**。关键实测数字（`all` 场景命名空间内共 10 个 Pod：late 3 + retry 4 + gap 3）：

  | 实验 | 服务端记账读取次数 | 样例端实收 Pod 请求 | 拉回 Pod 数 | 核对结论 |
  |---|---|---|---|---|
  | 同批：3 个不同 Job 窗口内并发 GET | 1 | 1 | 10（共享） | 3 笔均正常，各自 `kubernetes_pods_scanned` 为 3/4/3 |
  | 错峰：3 笔 POST、间隔 0.4s（>窗口 0.2s） | 3 | 3 | 30（每批 10） | 3 笔均正常 |
  | 仅 Pod 接口 503 下并发同批 | 1（failed_reads=1） | 1（failed=1） | 0 | 同批 3 笔全部 `pending_verification/UNVERIFIED`，`error_type=http_503` |
  | 解除 pod-outage 后下一笔核对 | 累计 2（1 失败 + 1 成功） | 2 | 10 | 恢复正常，`control_plane.reachable=true` |

- 附加人工核验：同一 Job 两笔窗口内请求也合并为 1 次读取；共享批次中每笔核对的 `indices[].pods[].name` 均只含本 Job 的 Pod，跨 Job 零串扰；响应顶层、`counts`、`control_plane` 键集合与旧版逐请求读取一致。
- 全量失联（`/_mock/outage`，Job/Pod 均 503）仍返回 `pending_verification/UNVERIFIED`，恢复后 `complete_consistent`；curl 人工脚本退出码 0，结论计数 `complete_consistent×3、conflict×1、incomplete×1、pending_verification×1`，与改造前基线相同。
- Compose 交付件经 PyYAML 解析与语义断言：四服务、api 注入两个 `POD_BATCH_*` 变量、`demo-batching` profile 的 command/环境变量正确、健康依赖与命名卷保留。

### 3.4 自测中真实发现并修正的问题

1. 合批演示初版用全量 `/_mock/outage` 验证“清单读取失败”，但 Job GET 先于 Pod 读取失败，计数里看不到 Pod 请求——这是演示设计问题而非合批缺陷。改为在样例端新增**仅 Pod 接口 503** 的 `/_mock/pod-outage`，精确覆盖“Job 可读、清单读取失败”的目标路径。
2. 演示脚本 `check()` 初版只存二元组却按三元组解包，汇总阶段抛 `ValueError`——修正为统一三元组。
3. 命名空间隔离测试初版两请求并未稳定落入并发批次——改用 `threading.Barrier(2)` 同时释放，并补断言两个命名空间各自独立的成功/失败计数。

## 4. 待完成事项 / 局限（如实说明）

1. **未在本机执行 `docker compose up --build`**：沙箱无 Docker 守护进程。已用与 Compose 完全相同的 uvicorn 命令对同一镜像内代码路径做端到端实测。请在有 Docker 的环境执行：
   ```bash
   docker compose up --build -d
   docker compose --profile demo run --rm demo            # 期望 67 项断言全过
   docker compose --profile demo run --rm demo-batching   # 期望 35 项断言全过
   ```
2. **命名空间全量列举的取舍**：合批把多次带 `job-name` 选择器的小列举换成一次命名空间全量列举，在 Job/Pod 密集的命名空间里显著降低请求数，但单次返回体变大；超大命名空间应结合分页/informer、或调小 `POD_BATCH_MAX_SIZE`、或对超大命名空间关闭合批（窗口设 0）做容量评估。当前客户端未实现 K8s 分页（`continue` token）。
3. **多副本语义**：合批是单进程内的线程级合并，多副本部署时只能合并落到同一副本的请求；跨实例全局合批需外部协调，未在本次范围。
4. **未对接真实集群**：`list_namespace_pods` 走标准 `GET /api/v1/namespaces/{ns}/pods`，需要该命名空间的 `pods list` 权限（README 原有 Role 示例已包含）；真实 RBAC、分页、TLS/版本差异未联调。
5. 其余既有待办不变：上报鉴权/签名、SQLite→PostgreSQL、审计/webhook、Prometheus 化指标与门禁集成。改动目前全部在工作区未提交；如需可按规范建分支提交（含 Co-Authored-By 署名）。

## 5. 复现实验的最短路径

```bash
pip install -r requirements-dev.txt
pytest -q                                                  # 43 passed

# 无 Docker 直跑
pip install -r requirements.txt
bash scripts/run_local.sh                                  # 另开终端：
python3 scripts/demo.py                                    # 67 项核对规则断言
python3 scripts/demo_batching.py                           # 35 项合批/失败恢复断言

# Docker 路径
docker compose up --build -d
docker compose --profile demo run --rm demo-batching
```

服务地址：API `http://127.0.0.1:8000`（Swagger `/docs`、指标 `/api/v1/metrics`），样例 K8s `http://127.0.0.1:8080`（状态 `/_mock/state`、查询计数 `/_mock/pod-stats`）。
