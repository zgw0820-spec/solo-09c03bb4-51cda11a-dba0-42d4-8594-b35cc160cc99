# 印厂拼版工位 · NFSv4 风格字节区间锁演练

模拟印厂拼版工位通过**独占字节区间锁**共享一个作业索引样例文件的场景。
FastAPI 提供演练网页与 REST API，SQLite 持久化全部锁状态（服务重启不丢）。

## 规则实现

| 规则 | 实现 |
| --- | --- |
| 工位在单个样例文件上申请 / 释放 / 重领区间锁 | `POST /api/locks`、`.../release`、`.../reclaim`，锁按 `[start, start+length)` 字节区间登记 |
| 只有有效锁覆盖待写区间才能试写 | `POST /api/write` 校验本工位存在 `held` 锁且完全覆盖区间，否则 403 拒绝并留审计记录 |
| 服务重启后原工位可在宽限期重领旧锁 | 启动时所有 `held` 锁转为 `reclaimable`，仅原 `station_id` 可重领 |
| 宽限期拒绝新锁申请 | 宽限激活期间 `POST /api/locks` 一律 409 |
| 宽限内再次重启，待领锁仍可领、已释放不恢复 | 启动只转换 `held → reclaimable`；`released` / `expired` 为终态，永不恢复 |
| 旧锁全部领回或释放则提前开放 | 待领计数归零时立即清除 `grace_deadline`，新申请即刻恢复 |
| 宽限到期未领区间可另行分配 | 惰性扫描把 `reclaimable → expired`，区间重新可申请；迟到重领返回 410 |

锁状态机：

```
held ──重启──▶ reclaimable ──原工位 reclaim──▶ held
                 │  ├─ 原工位 release ─▶ released（终态）
                 │  └─ 宽限到期 sweep ─▶ expired（终态，区间可再分配）
held ──release──▶ released（终态）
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

- `GET /` 演练网页：宽限倒计时、锁归属表（工位/区间/状态/操作）、试写审计，2 秒自动刷新
- `GET /api/state` 全量状态（宽限信息、锁清单、最近 20 条试写记录）
- `POST /api/locks` body `{"station_id","start","length"}` → 201 / 409 冲突 / 422 越界
- `POST /api/locks/{id}/reclaim` body `{"station_id"}` → 403 非原工位 / 410 迟到 / 409 已持有
- `POST /api/locks/{id}/release` body `{"station_id"}` → 403 非属主
- `POST /api/write` body `{"station_id","start","length","pattern"?}` → 200 落盘 / 403 无覆盖锁

## 手动演练流程

```bash
# 1) 工位 A 拿锁并试写
curl -s localhost:8000/api/locks -H 'content-type: application/json' \
  -d '{"station_id":"A","start":0,"length":128}'
curl -s localhost:8000/api/write -H 'content-type: application/json' \
  -d '{"station_id":"A","start":0,"length":64,"pattern":"A"}'
# 2) 重启服务 → 旧锁变 reclaimable，新申请被 409 拒绝
docker compose restart lockdrill
# 3) 原工位重领（别的工位返回 403）
curl -s localhost:8000/api/locks/1/reclaim -H 'content-type: application/json' -d '{"station_id":"A"}'
# 4) 不重领而等宽限到期 → 锁 expired，区间可被他人申请，迟到重领 410
```

## 自测

`tests/selftest.py` 含两套用例（共 48 项断言）：

- 进程内 TestClient：越界校验、重叠/相邻区间、写覆盖判定、属主校验、模拟重启、错站重领、提前开放
- 真实 uvicorn 子进程 ×4 次重启：重启持久化、宽限内二次重启（待领保留/已释放不恢复）、
  到期扫描、迟到重领 410、区间再分配、样例文件字节跨重启持久化、10 并发同区间仅 1 个成功

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt httpx
PYTHONPATH=. python tests/selftest.py
```

## 设计说明与边界

- 单 uvicorn worker + 进程内写互斥锁，所有写事务用 `BEGIN IMMEDIATE` + SQLite WAL，
  重叠判定与插入在同一事务内原子完成；多 worker 部署时数据库层的立即事务仍可保证正确性。
- 样例文件默认 1 MiB（`SAMPLE_FILE_SIZE` 可调），试写把工位标记字节真实落盘。
- 宽限到期采用惰性扫描（任何请求触发），无需后台定时任务；页面轮询同样会驱动扫描。
- `restart: "no"`：重启是演练动作，需手动 `docker compose restart` 触发。
