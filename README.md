# 印厂拼版工位 · NFSv4 风格字节区间锁演练

模拟印厂拼版工位通过**独占字节区间锁**共享一个作业索引样例文件的场景。
FastAPI 提供演练网页与 REST API，SQLite 持久化全部锁状态与排队申请（服务重启不丢）。

## 规则实现

| 规则 | 实现 |
| --- | --- |
| 工位在单个样例文件上申请 / 释放 / 重领区间锁 | `POST /api/locks`、`.../release`、`.../reclaim`，锁按 `[start, start+length)` 字节区间登记 |
| 拿不到锁时可在网页排队 | `POST /api/queue`；`POST /api/locks` 也可带 `queue_if_busy: true`，冲突时返回 202 并排队 |
| 可撤回自己还在等的申请 | `POST /api/queue/{id}/withdraw`，仅原工位、仅 `waiting` 状态可撤回 |
| 整段空闲且没有更早的等候申请与之重叠时才发锁 | 队列分配条件：无跨重启宽限、区间无 `held`/`reclaimable` 锁、且无更早 `waiting` 申请与之重叠 |
| 直接申请也得让过重叠的等候申请 | 直接申请前先分配队列；若仍与更早等候申请重叠则返回 409（或按 `queue_if_busy` 排队） |
| 释放锁 / 撤回申请 / 宽限结束后自动分配 | 释放、撤回、宽限提前结束均在事务内立即分配；另有 0.5s 后台任务兜底 |
| 关掉网页也照常分配 | 后台 housekeeping 协程驱动，不依赖页面轮询 |
| 宽限内可排队，结束后才发新锁 | 宽限激活期间 `waiting` 只入队不发放；宽限结束（到期或提前开放）后自动发放 |
| 重启后保留排队顺序 | `lock_queue` 表在 SQLite 中，`id` 即队列顺序，跨重启保留 |
| 已分到锁的工位按原锁号重领 | 启动时 `held → reclaimable`，原工位 `reclaim` 回同一 `lock_id` |
| 同一份排队申请只发一次锁 | `lock_queue.lock_id` 唯一索引 + `WHERE status='waiting'` 条件更新，申请与锁一一对应 |
| 有效锁覆盖待写区间才能试写 | `POST /api/write` 校验本工位存在 `held` 锁且完全覆盖区间，否则 403 拒绝并留审计记录 |
| 服务重启后旧锁宽限期重领 | 启动时所有 `held` 锁转为 `reclaimable`，仅原 `station_id` 可重领 |
| 宽限内再次重启不丢状态 | 启动只转换 `held → reclaimable`；`released` / `expired` 为终态，永不恢复；排队申请原样保留 |
| 旧锁全部领回或释放则提前开放 | 待领计数归零时立即清除 `grace_deadline`，队列随即自动分配 |
| 宽限到期未领区间可另行分配 | 扫描把 `reclaimable → expired`，区间重新可申请；迟到重领返回 410 |

锁状态机：

```
held ──重启──▶ reclaimable ──原工位 reclaim──▶ held
                 │  ├─ 原工位 release ─▶ released（终态）
                 │  └─ 宽限到期 sweep ─▶ expired（终态，区间可再分配）
held ──release──▶ released（终态）
```

排队申请状态机：

```
waiting ──分配条件满足──▶ granted（link 到唯一 lock_id）
waiting ──原工位 withdraw──▶ withdrawn（终态，可能解锁后续申请）
```

## 快速开始（Docker Compose）

```bash
docker compose up -d --build      # 启动，网页在 http://localhost:8000
docker compose restart lockdrill  # 模拟服务重启 → 进入 60s 宽限期
docker compose down               # 停止（加 -v 同时清空数据卷）
```

SQLite 数据库与样例文件位于命名卷 `lockdata`（容器内 `/data`），重启保留。
宽限时长由环境变量 `GRACE_PERIOD_SECONDS` 控制（默认 60 秒，演练可调小，如 5）。

## 页面与 API

- `GET /` 演练网页：宽限倒计时、排队申请（位置/状态/分到的锁号/撤回）、锁归属表、试写审计，2 秒自动刷新
- `GET /api/state` 全量状态（宽限信息、排队申请、锁清单、最近 20 条试写记录）
- `POST /api/locks` body `{"station_id","start","length","queue_if_busy"?}`
  → 201 直接发锁 / 202 已排队 / 409 冲突（未要求排队）/ 422 越界
- `POST /api/queue` body `{"station_id","start","length"}`
  → 202；响应 `application.status` 为 `granted`（当场有锁）或 `waiting`（已排队）
- `POST /api/queue/{id}/withdraw` body `{"station_id"}`
  → 200（含 `granted` 列表：撤回后自动分出的锁）/ 403 非属主 / 404 不存在 / 409 非 waiting
- `POST /api/locks/{id}/reclaim` body `{"station_id"}` → 403 非原工位 / 410 迟到 / 409 已持有
- `POST /api/locks/{id}/release` body `{"station_id"}`
  → 200（含 `granted` 列表）/ 403 非属主；释放后队列立即分配
- `POST /api/write` body `{"station_id","start","length","pattern"?}` → 200 落盘 / 403 无覆盖锁

## 手动演练流程

```bash
# 1) 工位 A 拿锁并试写
curl -s localhost:8000/api/locks -H 'content-type: application/json' \
  -d '{"station_id":"A","start":0,"length":128}'
curl -s localhost:8000/api/write -H 'content-type: application/json' \
  -d '{"station_id":"A","start":0,"length":64,"pattern":"A"}'

# 2) 工位 B 申请重叠区间 → 409；改为排队
curl -s localhost:8000/api/queue -H 'content-type: application/json' \
  -d '{"station_id":"B","start":64,"length":64}'
# （返回 waiting，记住申请 id；此时直接申请同区间也会让过它 → 409）

# 3) 工位 B 撤回自己的申请 → withdrawn
curl -s localhost:8000/api/queue/1/withdraw -H 'content-type: application/json' \
  -d '{"station_id":"B"}'

# 4) 重新排队后由 A 释放锁 → 响应 granted 中即含 B 的新锁号
curl -s localhost:8000/api/locks/1/release -H 'content-type: application/json' \
  -d '{"station_id":"A"}'

# 5) 重启服务 → 旧锁变 reclaimable，宽限内可继续排队但不发锁
docker compose restart lockdrill
# 6) 原工位重领同一锁号（别的工位 403）；或等宽限到期后队列自动分配
curl -s localhost:8000/api/locks/1/reclaim -H 'content-type: application/json' \
  -d '{"station_id":"A"}'
```

## 自测

两套用例，均可离线运行：

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt httpx
PYTHONPATH=. python tests/selftest.py        # 基础锁/重启/宽限：48 项断言
PYTHONPATH=. python tests/queue_selftest.py  # 排队/撤回/自动分配：46 项断言
```

- `tests/selftest.py`（48 项）：
  - 进程内 TestClient：越界校验、重叠/相邻区间、写覆盖判定、属主校验、模拟重启、错站重领、提前开放
  - 真实 uvicorn 子进程 ×4 次重启：重启持久化、宽限内二次重启（待领保留/已释放不恢复）、
    到期扫描、迟到重领 410、区间再分配、样例文件字节跨重启持久化
- `tests/queue_selftest.py`（46 项）：
  - 进程内：空闲整段立即发锁、忙区间排队、直接申请让过等候申请、`queue_if_busy`、
    释放/撤回触发按队列序分配、越权/重复撤回拒绝、申请与锁一一对应
  - 真实 uvicorn ×3 次重启：排队跨重启保留、宽限内排队但不发锁、提前开放自动分配、
    宽限到期后**不发任何 HTTP 请求**、直接读 SQLite 确认后台任务已完成发放与过期扫描

## 设计说明与边界

- 单 uvicorn worker + 进程内写互斥锁，所有写事务用 `BEGIN IMMEDIATE` + SQLite WAL，
  重叠判定、队列分配与插入在同一事务内原子完成。
- 队列分配条件严格按申请 id 排序；已被更早等候申请“占位”的区间不会跳过它发给后来者。
  同一申请通过 `lock_queue.lock_id` 唯一索引保证最多产生一把锁。
- 后台 housekeeping 协程每 `HOUSEKEEPING_INTERVAL`（默认 0.5s）执行一次：过期扫描、
  宽限结束、队列分配。网页轮询只是展示，不参与分配；关掉页面不影响自动分锁。
- 宽限到期采用惰性扫描 + 后台任务双保险；页面轮询同样会驱动一次扫描。
- 样例文件默认 1 MiB（`SAMPLE_FILE_SIZE` 可调），试写把工位标记字节真实落盘。
- `restart: "no"`：重启是演练动作，需手动 `docker compose restart` 触发。
