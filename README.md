# EndpointSlice 重分片转发演练（FastAPI）

用本地 FastAPI 服务复现 Kubernetes 重新分片期间 EndpointSlice 的行为，并把
`GET /` 转发到两台样例后端中的一台。核心目标：

- **同一后端短暂出现在两份 EndpointSlice**：只要任一就绪分片仍把它标为就绪，
  它就能接新请求；轮询中每个地址只算一次。
- **没有就绪地址**：转发返回 `503`。
- **订阅断线后全量重列**：可分多批提交完整分片清单；全部到齐前继续用旧表转发，
  到齐后一次性原子换表。
- **迟到事件隔离**：已断开的订阅再提交事件会被拒绝，且不影响当前转发表。
- **可视化**：`/docs`（Swagger UI）可直接完成迁片、重列和转发的全部演示；
  `/status` 展示当前分片表、地址来源、轮询位置和计数。

## 目录

```
app/
  main.py        FastAPI 路由（转发、订阅、重列、状态）
  service.py     分片状态机：增量事件、分批全量重列、原子换表
  registry.py    分片 -> 去重就绪地址快照 + 轮询游标
  forwarder.py   对选中后端的 HTTP GET
  backend.py     两台样例后端（返回自身身份）
  schemas.py     请求/响应模型与地址校验
scripts/demo.sh  端到端演练脚本（真实 HTTP，带断言）
tests/           pytest 用例（stub 掉出站请求）
Dockerfile.backend / Dockerfile.gateway / docker-compose.yml
```

## 启动

```bash
docker compose up --build -d
docker compose ps            # backend-a / backend-b / gateway 均 healthy
```

- 网关：<http://127.0.0.1:8000>，文档：<http://127.0.0.1:8000/docs>
- 样例后端：`backend-a:9000`、`backend-b:9000`（仅在 compose 网络内暴露）
- 网关启动时用 `DRILL_INITIAL_SLICES` 载入初始分片（见 `docker-compose.yml`），
  两台后端各就绪一条地址。

不想用 Docker 时也可直接本机跑：

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
BACKEND_NAME=backend-a BACKEND_ID=a .venv/bin/uvicorn app.backend:app --port 19001 &
BACKEND_NAME=backend-b BACKEND_ID=b .venv/bin/uvicorn app.backend:app --port 19002 &
.venv/bin/uvicorn app.main:app --port 18000
DRILL_A=http://127.0.0.1:19001 DRILL_B=http://127.0.0.1:19002 \
  ./scripts/demo.sh http://127.0.0.1:18000
```

## 在 `/docs` 演示

下面的顺序与 `scripts/demo.sh` 一致，都可以在 Swagger UI 里逐条点。

1. **载入初始表** — `POST /admin/reset`
   ```json
   {"slices":[{"name":"demo-slice-a","endpoints":[
     {"address":"http://backend-a:9000","ready":true},
     {"address":"http://backend-b:9000","ready":true}]}]}
   ```
2. **迁片** — `POST /subscription` 拿到 `session_id`，再
   `POST /subscription/{id}/events`（Swagger 里已内置示例）：
   ```json
   {"events":[
     {"kind":"upsert","slice_name":"demo-slice-a","endpoints":[
       {"address":"http://backend-a:9000","ready":true},
       {"address":"http://backend-b:9000","ready":true}]},
     {"kind":"upsert","slice_name":"demo-slice-b","endpoints":[
       {"address":"http://backend-a:9000","ready":true}]}]}
   ```
   连续 `GET /`：`backend-a` 与 `backend-b` 仍各占一半；`/status` 的
   `address_sources` 显示 A 同时被两片引用，但 `ready_addresses` 里只出现一次。
3. **就绪 OR / 503** — 把 `demo-slice-a` 里两个地址标成 `ready:false`、只留
   `demo-slice-b` 标 A 就绪：`GET /` 仍命中 A；删除 `demo-slice-b` 后 `GET /`
   返回 `503`（`code=no_ready_endpoint`）。
4. **断线 + 全量重列** — `DELETE /subscription/{id}` 断开订阅；
   再 `POST /resync {"total_batches":2}`，用
   `POST /resync/{rid}/batches` 乱序提交两批。提交第 1 批后 `GET /` 仍用旧表，
   第 2 批到齐时响应里 `complete:true` 并返回新 `ready_addresses`，之后转发才切换。
   未收齐时可用 `DELETE /resync/{rid}` 放弃，旧表保持不变。
5. **迟到事件** — 用断开前拿到的 `session_id` 再提交事件：返回 `409`，
   `GET /status` 显示分片表未变。
6. **观察** — `GET /status` 看 `generation`、`address_sources`、
   `round_robin_cursor`、`selections` 与 `recent_events`。

## 行为约定

| 场景 | 行为 |
| --- | --- |
| 地址在多片中出现 | 是否就绪 = 各分片 `ready` 的 OR；轮询按地址去重 |
| 增量事件 | 整片 `upsert` 替换同名分片；`delete` 删片；一批事件一次提交 |
| 重列提交批次 | 可乱序、可空批；未收齐前转发使用旧快照 |
| 重列收齐 | 合并后一次性构建新快照并整体替换，`generation + 1` |
| 无就绪地址 | `GET /` 返回 `503 no_ready_endpoint` |
| 选中后端不可达 | 返回 `503 upstream_error`（后端有响应但非 200 时为 `502`） |
| 断开订阅 | 转发表保持不变；后续事件 `409`，计数 `events_rejected` |
| 重列期间 | 拒绝开启新订阅和提交增量事件，避免与全量清单互相覆盖 |

实现要点：读路径（选地址、`/status`）只在锁内取一次不可变快照引用，转发本身
不持锁；写路径先构建完整新快照再整体赋值，所以任何时刻读到的都是整张旧表或
整张新表。

## 自测

```bash
.venv/bin/ruff check app tests
.venv/bin/python -m pytest          # 16 passed
./scripts/demo.sh http://127.0.0.1:8000
```

`pytest` 覆盖：多片同址去重、就绪 OR、503、轮询顺序、增量增删、乱序分批重列、
收齐前旧表、收齐后换表、重列放弃、迟到事件拒绝、重列期间拒绝增量、跨批复用
分片名冲突、未知 ID、输入校验、原子换表期间并发读不出现混合表、`/status` 计数。

## 已知边界（余项）

- 状态在进程内存中，单 worker；重启即清空，未做多副本共享或持久化。
- 演练用基础 URL（如 `http://backend-a:9000`）代替 EndpointSlice 里的 IP，
  便于跨容器直连；接入真实集群时需把地址换成 `ip:port` 并配套解析。
- 全量重列目前要求先断开订阅；如果运行期仍有活动订阅，重列接口会返回 `409`。
- 选中后端失败不会自动重试另一台（演练只关心选路与分片表语义）。
