# EndpointSlice 重分片转发与跨区容灾借位演练（FastAPI）

用本地 FastAPI 服务复现 Kubernetes 重新分片期间 EndpointSlice 的行为，并把
`GET /` 转发到两台样例后端中的一台。核心目标：

- **同一后端短暂出现在两份 EndpointSlice**：只要任一就绪分片仍把它标为就绪，
  它就能接新请求；轮询中每个地址只算一次。
- **没有就绪地址**：转发返回 `503`。
- **订阅断线后全量重列**：可分多批提交完整分片清单；全部到齐前继续用旧表转发，
  到齐后一次性原子换表。
- **迟到事件隔离**：已断开的订阅再提交事件会被拒绝，且不影响当前转发表。
- **跨区容灾借位**：`GET /failover?source_zone=a|b` 按来源区选路——本区就绪且有
  空位就留本区，否则只在对区就绪且**有两个空位**时借一个（给对区自己留一个），
  并发借用同样受此约束；没有合适位置直接 `503`。
- **可视化**：`/docs`（Swagger UI）可直接完成迁片、重列、转发和借位的全部演示；
  `/status` 展示当前分片表、地址来源、轮询位置、容灾名额占用与计数。

## 目录

```
app/
  main.py        FastAPI 路由（转发、容灾借位、订阅、重列、状态）
  failover.py    跨区容灾：两区名额账本、借位阈值、租约占用与释放
  service.py     分片状态机：增量事件、分批全量重列、原子换表
  registry.py    分片 -> 去重就绪地址快照 + 轮询游标
  forwarder.py   对选中后端的 HTTP GET
  backend.py     两台样例后端（身份、可延迟应答 /slow、在途观察 /state）
  schemas.py     请求/响应模型与地址校验
scripts/demo.sh          端到端演练脚本（真实 HTTP，带断言）
scripts/failover-demo.sh 跨区容灾演练脚本（含真实并发借位与恢复，带断言）
tests/                   pytest 用例（stub 掉出站请求）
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
- 容灾相关环境变量（同样见 `docker-compose.yml`）：
  - `DRILL_ZONE_A_ADDRESS` / `DRILL_ZONE_B_ADDRESS`：两区后端基础 URL；
  - `DRILL_SLOTS_PER_ZONE`：每区演练名额数（默认 `2`）；
  - `DRILL_DR_FORWARD_PATH`：容灾入口默认转发的后端路径（默认 `/slow?delay=1`，
    让借位请求可见地占住名额）；`/failover` 的 `delay` 查询参数可临时覆盖。
  - 后端侧 `BACKEND_MAX_DELAY` 限制 `/slow` 最大延迟，避免演示请求挂死。

不想用 Docker 时也可直接本机跑：

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
BACKEND_NAME=backend-a BACKEND_ID=a .venv/bin/uvicorn app.backend:app --port 19001 &
BACKEND_NAME=backend-b BACKEND_ID=b .venv/bin/uvicorn app.backend:app --port 19002 &
DRILL_ZONE_A_ADDRESS=http://127.0.0.1:19001 \
DRILL_ZONE_B_ADDRESS=http://127.0.0.1:19002 \
  .venv/bin/uvicorn app.main:app --port 18000
DRILL_A=http://127.0.0.1:19001 DRILL_B=http://127.0.0.1:19002 \
  ./scripts/demo.sh http://127.0.0.1:18000
DRILL_A=http://127.0.0.1:19001 DRILL_B=http://127.0.0.1:19002 \
  ./scripts/failover-demo.sh http://127.0.0.1:18000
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

## 在 `/docs` 演示跨区容灾借位

两台后端各代表一个区（`backend-a` = a 区、`backend-b` = b 区），每区 2 个演练名额，
是否就绪完全以**当前已生效的 EndpointSlice 快照**为准。下面的顺序与
`scripts/failover-demo.sh` 一致，都能在 Swagger UI 里逐条点；`GET /status` 的
`failover` 字段实时展示各区 `ready / capacity / in_flight / free_slots`、
在途租约和计数。

1. **初始留本区** — 两台都就绪时，
   `GET /failover?source_zone=a` 命中 `backend-a`（`borrowed:false`），
   `source_zone=b` 命中 `backend-b`；应答后 `in_flight` 立即归零。
2. **A 区接不了请求 → 借 B 的空位** — 用 `POST /subscription` +
   `upsert zone-slice` 把 A 标成 `ready:false`（或直接 `POST /admin/reset`
   载入 A 不就绪、B 就绪的表）。再调 `GET /failover?source_zone=a`：
   命中 `backend-b` 且 `borrowed:true`；此时 B 自己的
   `GET /failover?source_zone=b` 仍能接到。
3. **两区都不就绪 → 直接 503** — 把两个地址都标成 `ready:false`，
   `GET /failover?source_zone=a` 返回 `503 no_slot_available`，
   `failover.zones.*.in_flight` 保持 0（503 不占任何名额）。
4. **并发借位给对区留一个空位** — A 不就绪、B 就绪时，在 Swagger 里用
   `delay=3` 同时发多个 `GET /failover?source_zone=a&delay=3`：只有第一个
   借到 B（B 的 `in_flight=1, free_slots=1`），其余立刻 `503`；同一时刻
   `source_zone=b` 仍可拿到保留的最后一个名额。请求全部应答后名额释放，
   又可以再借。
5. **后端移除又加回，在途名额不丢** — 先发一个
   `GET /failover?source_zone=a&delay=10` 占住 A 的名额，在它应答前用分片事件
   把 A 标为不就绪再标回就绪：`/status` 里 A 的 `in_flight` 始终是 1，
   直到后端应答后才释放。
6. **后端恢复** — A 重新就绪后，`source_zone=a` 的请求回到 A（`borrowed:false`），
   不再借位。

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
| 容灾：本区可用 | `GET /failover` 本区就绪且有空位 → 留本区，不借位 |
| 容灾：本区不可用 | 仅当对区**就绪且至少有 2 个空位**时才借 1 个；否则 `503 no_slot_available` |
| 容灾：并发借用 | 选路与名额增减在同一把锁内完成；同一时刻对区最多外借 1 个名额，竞争请求直接 503 |
| 容灾：在途占用 | 名额在选路时占用、后端应答或转发失败时释放；期间后端被移出又加回就绪表不影响占用 |
| 容灾：转发失败 | 选中后端不可达同样释放名额（计数 `dr_forward_failed`），后续请求可重新占座 |

实现要点：读路径（选地址、`/status`、容灾就绪判断）只在锁内取一次不可变快照引用，
转发本身不持锁；写路径先构建完整新快照再整体赋值，所以任何时刻读到的都是整张旧表或
整张新表。容灾名额账本（`app/failover.py`）用单独一把锁保护"就绪判断 + 空位计算 +
占用"这一整段决策，保证并发请求不会基于过期的空位计数重复借位。

## 自测

```bash
.venv/bin/ruff check app tests
.venv/bin/python -m pytest          # 28 passed
./scripts/demo.sh http://127.0.0.1:8000
./scripts/failover-demo.sh http://127.0.0.1:8000
```

`pytest` 覆盖：多片同址去重、就绪 OR、503、轮询顺序、增量增删、乱序分批重列、
收齐前旧表、收齐后换表、重列放弃、迟到事件拒绝、重列期间拒绝增量、跨批复用
分片名冲突、未知 ID、输入校验、原子换表期间并发读不出现混合表、`/status` 计数；
容灾部分覆盖本区留路、对区借位、双区 503、借位需两个空位并为对区保留一个、
本区满额且对区借不出时 503、转发失败释放名额、后端移除/加回期间租约保持、
并发借位（含经 HTTP 阻塞转发的端到端并发）、非法来源区 422、reset 清空名额。

## 已知边界（余项）

- 状态在进程内存中，单 worker；重启即清空，未做多副本共享或持久化。容灾名额账本
  也是进程内状态，多副本部署时需要换成共享存储（如 Redis）才能全局计数。
- 演练用基础 URL（如 `http://backend-a:9000`）代替 EndpointSlice 里的 IP，
  便于跨容器直连；接入真实集群时需把地址换成 `ip:port` 并配套解析。
- 全量重列目前要求先断开订阅；如果运行期仍有活动订阅，重列接口会返回 `409`。
- 选中后端失败不会自动重试另一台（演练只关心选路与分片表语义）；容灾入口同样
  不重试——转发失败即释放名额并把 `503/502` 返回给调用方，由调用方决定是否重发。
- 容灾借位固定为两个区、每区名额由 `DRILL_SLOTS_PER_ZONE` 静态配置；未实现动态
  配额或更多区的拓扑。
- `GET /failover` 默认转发到后端 `/slow?delay=1`，是为了让名额占用在演示中可观察；
  生产形态应转发到真实业务路径（可用 `DRILL_DR_FORWARD_PATH` 调整）。
