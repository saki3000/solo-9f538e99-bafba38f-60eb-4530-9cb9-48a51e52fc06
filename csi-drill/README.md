# 单 PVC 的 CSI 扩容演练（FastAPI 模拟）

模拟一块 PVC 的**在线扩容**，区分两层容量：

| 层 | 字段 | 含义 |
| --- | --- | --- |
| 云盘（块设备） | `disk_capacity_*` | 云厂商盘扩容后立即生效，但容器看不见 |
| 文件系统 | `fs_capacity_*` | 容器（Pod）实际可写容量；需要第二步 resize |

值班员可以反复调高目标容量，注入每一层的扩容**延迟**与**失败**，观察回执、
两层容量、阻塞步骤与文件系统实际扩容次数，并用带偏移的试写验证 Pod 到底
什么时候能用上新增空间。

## 模拟的业务规则

1. **容量只升不降**：云盘、文件系统、目标容量均单调递增；任何下调请求
   （包括拿旧回执/旧幂等键重放）返回 `409`。
2. **旧回执不能下调当前目标或已生效容量**；更高的新目标会把仍在
   `pending` 的旧回执置为 `superseded`。
3. **两层顺序**：先云盘后文件系统。文件系统永远不能超过底层云盘；若在
   文件系统扩容进行中又调高目标，本次 fs resize 会**封顶在当前云盘大小**，
   等云盘再扩一轮后补齐（见自测里的 12→14 时序）。
4. **文件系统扩容失败时**：云盘已增加的容量保留，`fs_bytes` 不变，
   Pod 仍按原文件系统容量写入；状态停在 `fs_resize_failed`，等待显式重试。
5. **同一目标重试只补未完成的环节**：云盘已到目标就跳过云盘步骤，只跑
   文件系统；`/pvc/expand` 重复提交同目标直接返回原回执，不产生重复工作。
6. **试写按整段判定**：`[offset, offset+length)` 完全落在文件系统容量内
   才收下（`accepted=true`），否则整段拒绝。云盘再大、文件系统没扩，
   越界写一律拒绝；文件系统扩容**结算前**试写始终按旧容量判断。
7. **停启可续办（v1.1 新增）**：全部状态原子落盘到
   `CSI_STATE_DIR/pvc-state.json`，同一进程换新事件循环重开、或整个
   进程/容器重启后，两层已生效容量、原回执（含原 id/时间戳/幂等键）、
   云盘与文件系统的扩容成功次数、故障注入预算、`*_failed` 阻塞步骤都
   原样保留。在途步骤按停机策略处理（见下），重开后只重跑未完成的步骤。

### 停机策略（`CSI_SHUTDOWN_MODE`）

| 策略 | 在途步骤行为 | 故障预算 | 重开后 |
| --- | --- | --- | --- |
| `settle`（默认） | 停机时等待该步按**原时延**结算，真实效果落盘后再退出；超过 `CSI_SHUTDOWN_TIMEOUT_S` 自动降级为 interrupt | 结算即正常消耗 | 只跑剩余步骤 |
| `interrupt` | 立即取消在途步骤：不改任何容量、不增加扩容次数、**不消耗预设失败次数** | 原样保留 | 该步从头重跑 |

被 `SIGKILL` 等硬杀（没有机会走停机流程）时，落盘的 `*_resizing`
在途标记会在下次启动时回滚为 `idle`，语义与 interrupt 一致：效果未生效、
失败预算不消耗、步骤重跑。已报失败的步骤不受影响，重开后仍然停在
`*_failed`，只接受显式 `POST /pvc/retry`。

## 启动（Docker Compose）

```bash
cd csi-drill
docker compose up --build
# API:   http://localhost:8000
# 文档:  http://localhost:8000/docs   （Swagger，可直接 Try it out）
```

状态目录在容器内为 `/var/lib/csi-drill`，compose 用命名卷
`csi-drill-state` 挂载，因此 `docker compose restart`、重建容器甚至
换事件循环重开都不丢状态；删除卷（`docker compose down -v`）才清空演练。
默认 `CSI_STATE_DIR` 不可写时会回退到工作目录下的 `./data`。

延迟通过环境变量调（`docker-compose.yml`），默认每层 3 秒，方便人工
截获中间态：`CSI_DISK_RESIZE_DELAY`、`CSI_FS_RESIZE_DELAY`、
`CSI_INITIAL_GIB`、`CSI_WORKER_POLL_INTERVAL`、`CSI_MAX_WRITE_BYTES`、
`CSI_SHUTDOWN_MODE`、`CSI_SHUTDOWN_TIMEOUT_S`、`CSI_STATE_DIR`。

无 Docker 时本地直接跑：

```bash
pip install -r requirements.txt
CSI_DISK_RESIZE_DELAY=1 CSI_FS_RESIZE_DELAY=1 \
  uvicorn app.main:app --host 127.0.0.1 --port 8000
```

## 在 /docs 里的人工演练流程

1. `POST /pvc/expand`，body `{"target_gib": 12}` → 拿到回执，状态 `pending`。
2. 立刻反复 `GET /pvc`：先看到 `current_step=disk_resizing`；约 3 秒后变成
   **云盘 12 GiB、文件系统仍 10 GiB、`current_step=fs_resizing`**。
3. 在这个窗口再次 `POST /pvc/expand`，body `{"target_gib": 14}` → 新回执；
   旧回执变 `superseded`。观察 fs 先封顶到 12，云盘补到 14 后 fs 再到 14。
4. 用 `POST /pvc/trial-write` 验证写入边界：
   - `{"offset": 10737418240, "length": 4096}`（10 GiB 边界）在 fs 扩完前
     一直 `accepted=false`，两层都到 14 后才 `accepted=true`。
5. `PATCH /config/failures`，body `{"fail_next_fs_expansions":1}`，再
   `POST /pvc/expand` 到 16 GiB：云盘到 16、fs 停在 14 并报
   `fs_resize_failed`；`POST /pvc/retry` 后只补 fs 一步即完成。

## API 一览

| 方法/路径 | 说明 |
| --- | --- |
| `POST /pvc/expand` | 调高目标容量，返回回执；新回执 201，重放/同目标 200；下调 409 |
| `POST /pvc/retry` | 从失败步骤续跑；无阻塞时为无害 no-op |
| `GET /pvc` | 目标、两层容量（GiB+bytes）、当前/阻塞步骤、错误、两层扩容次数、全部回执、阶段历史、试写记录 |
| `POST /pvc/trial-write` | 按 offset/length 试写，整段在 fs 容量内才收下 |
| `GET /config` / `PATCH /config/failures` | 查看时延/停机策略/状态文件路径/注入计数器；武装下 N 次云盘或文件系统失败 |
| `POST /admin/reset` | 恢复到初始 10 GiB 干净状态（同时清空状态文件） |
| `GET /health`、`GET /docs` | 健康检查与 Swagger |

## 自动化自测

```bash
python scripts/selftest.py                 # 业务规则回归（默认 http://127.0.0.1:8000）
python scripts/test_restart.py             # 同进程换事件循环停启续办
python scripts/test_process_restart.py     # 多进程：SIGINT 优雅停机 + SIGKILL 硬杀恢复
```

- `selftest.py` 仅用标准库（urllib），覆盖：边界试写、云盘已扩/fs 未扩
  窗口内调高目标、回执 superseded、单调约束与幂等重放、fs 失败后云盘
  容量保留与重试只补 fs、同目标不重复做功。
- `test_restart.py` 在**同一个 Python 进程**里用线程反复起停 uvicorn，
  每个线程持有全新事件循环：验证 settle 等待原时延、interrupt 不消耗
  失败预算、跨循环保留容量/回执/计数、重开后续跑并能处理新申请、
  失败步骤仍等 `/pvc/retry`、试写在 fs 结算前按旧容量判断。
- `test_process_restart.py` 反复拉起全新 uvicorn **子进程**：优雅停机
  （本沙箱 SIGTERM 送不到 uvicorn 信号处理器，故用同样走 lifespan 的
  SIGINT；容器内 `docker stop` 的 SIGTERM 等效）的 settle/interrupt
  语义、SIGKILL 硬杀后在途标记回滚重跑、跨进程回执与计数连续性。

另有人工补测：云盘层失败路径、`/docs` 与 OpenAPI、入参 422 校验、
settle 超时（`CSI_SHUTDOWN_TIMEOUT_S` 小于在途时延）自动降级 interrupt。

## 实现要点

- `app/store.py`：单把 `asyncio.Lock` 保护全部状态；**单个后台 worker**
  驱动 `idle → disk_resizing → fs_resizing → completed` 状态机，
  失败进入 `*_resize_failed`。扩容耗时用锁外 `asyncio.sleep` 模拟，
  睡眠期间值班员仍可提交更高目标（锁内只改状态，锁外等待）。
- **事件循环无关**：`Lock`/`Event`/worker 任务不再在 `__init__` 里创建，
  而是在 `start()`/首次使用时按当前运行中的循环惰性绑定；同一 store
  实例被旧循环停掉、新循环重开时自动重建原语并恢复 worker。
- **显式停启协议**：`start()` 回滚上次未结算的在途标记并唤醒 worker；
  `stop(mode)` 用 `_worker_done` 事件等 worker 自行退出（settle 不取消
  任务，保证在途睡眠按时延结算），interrupt 才 `cancel()` 并回滚。
- **持久化**：每次状态变更后经临时文件 + `fsync` + `os.replace` 原子
  写入 JSON；损坏的状态文件会改名 `.corrupt` 并以干净 PVC 启动，不让
  演练服务起不来。
- 进行中的步骤用 `_pending_disk_target/_pending_fs_target` 记录落点；
  新目标在锁内折叠进进行中的步骤（云盘直接抬高，fs 封顶在云盘大小）。
- 所有容量内部按字节存储，HTTP 层用整数 GiB 表达，状态接口同时给 bytes。
- 回执状态机：`pending → completed`（fs 达到其目标时结算）/ `superseded`
  （被更高目标取代）。

## 待补项（已知边界）

- 持久化为单机 JSON 文件，没有多副本/分布式协调；多实例共享同一文件
  未做文件锁，定位仍是单机演练工具。
- 没有鉴权，`/admin/reset` 与故障注入不应暴露到非信任网络。
- 时序为固定 sleep 的确定性模拟，未模拟抖动、超时、部分写等真实云行为；
  事件推送靠轮询 `GET /pvc`，没有 WebSocket。
- 只模拟单 PVC；真实 CSI 的 ControllerExpand/NodeExpand 两段调用、
  StorageClass `allowVolumeExpansion`、kubelet 重试队列未建模。
- 本环境无 Docker 守护进程，Compose 文件与 Dockerfile 未经实机构建验证
  （代码已用同版本依赖在本地 uvicorn 实测通过）；CI 中应补
  `docker compose build` 与容器内三个自测脚本。
- 自测为脚本式断言，可再迁到 pytest + httpx 并纳入 CI。
