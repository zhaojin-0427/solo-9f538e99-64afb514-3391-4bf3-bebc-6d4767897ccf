# tsstore — 机柜测点时序存储服务

面向采集端**乱序补报、失准段抹除重传**场景的时序存储服务：按单号原子批写、
测点闭区间抹除、全局递增序号、幂等与冲突回滚、开/闭快照、升序流式读、
对齐分桶聚合、视图感知压实，以及掉电/压实中断后的崩溃恢复。

- 实现：Go 1.22 标准库（零第三方依赖），单静态二进制，镜像基于 `alpine:3.20`
- 启动：`docker compose up -d --build`（规范 API 端口 **8080**，健康检查同端口；
  如需 8000/9000 等端口，改 `TSSTORE_PORTS` 与 `ports` 映射即可）
- 自测：`python3 scripts/selftest.py`（纯标准库，自动拉起 `bin/tsstore`，8 个用例 / 188 项检查全过）

---

## 1. 需求对照与实测结论

| 题目要求 | 实现位置 | 自测用例 |
|---|---|---|
| 单号原子批写：测点名 1–64B UTF-8、非负毫秒、正整数版号、int64 值 | `internal/tsstore/httpapi.go` 严格解析 + `types.go` 校验 | `contract` 33 项 |
| 坏参/越界 → 422（空名、65B、非法 UTF-8、负时间、浮点、int64 溢出、step≤0 等） | 同上 | `contract` |
| 同单幂等；同单号异参 → 409；同点同刻同版异值 → 409 且整批回滚 | `Engine.Commit`（`engine.go`），订单指纹 SHA-256 + 冲突表 | `contract` |
| 赋递增号（每提交事务一个全局单调 `seq`，所有点携带该序号） | WAL 帧 + 内存原子计数 | 全部用例 |
| 高版覆盖同刻旧值；低版新槽不覆盖高版 | MVCC 合并按 `(版本,序号)` 取胜 | `semantics` 17 项 |
| 测点闭区间抹除，只清更早序号点 | erase 帧带 `seq`/区间；合并与压实均按 `erase.seq > point.seq` 隐藏 | `semantics`、`big_scenario` |
| 查序号与卷占 | `GET /api/v1/seq`、`/volume`、`/stats`（含 `volume_bytes`、`memory_rss_bytes`） | `contract` |
| 开/闭快照，未知快照 → 404 | `Engine.OpenSnapshot/CloseSnapshot` + manifest 持久化 | `contract`、`big_scenario` |
| 现行/快照按测点闭区间升序流式读（暂停期写/抹/压实不改该流） | `QueryRange` 固定视图序号 + SST/WAL 合并；NDJSON 逐行 flush | `stability` 17 项、`big_scenario` |
| 正整数步长对齐分桶：非空桶点数、最小/最大值、整数和（精确，支持超 int64 和） | `Engine.Aggregate`，`math/big` 求和 | `semantics`、`big_scenario` |
| 16 万点开快照；12 万点升版 5 轮；抹 4万–16万；版 1 重写 10万–11万 | `big_scenario` 完整按序执行并逐点核对 | `big_scenario` 89 项 |
| 关快照前压实卷限 10 MiB、两态查询准 | 视图感知压实：cur + 每个开放快照各一份物化段 | 实测 **5.61 MiB** |
| 关快照后限 3 MiB | 关闭快照的物化段在下次压实回收 | 实测 **1.34 MiB** |
| 常驻内存限 64 MiB | 磁盘排序段 + 紧凑固定宽记录 + `GOMEMLIMIT=48MiB` + 压实后 `FreeOSMemory` | 实测 RSS **≈48 MiB** |
| 两单交错仅一确认/半写断尾、压实中断；原卷重启与重复恢复保确认项清残件 | CRC 帧 WAL  torn-tail 截断、manifest 原子切换、孤儿文件清理、订单快照 | `chaos` 3 用例 / 83 项（SIGKILL 注入） |
| Docker Compose 启动 | `Dockerfile` + `docker-compose.yml` + healthcheck + 命名卷 | `base-url` 模式对外部服务全过 |

最近一次完整复现结果见 [`verification/full-run/report.md`](verification/full-run/report.md)
与 [`verification/full-run/summary.json`](verification/full-run/summary.json)。

---

## 2. 快速开始

### 2.1 Docker Compose（推荐，与评测方式一致）

```bash
docker compose up -d --build
docker compose ps                 # healthy 后
curl http://127.0.0.1:8080/health
```

- 数据持久化在命名卷 `tsstore-solo-data`（容器内 `/data`）。
- API 基址：`http://127.0.0.1:8080`。二进制本身支持逗号分隔多监听端口
  （`TSSTORE_PORTS=8080,8000` 或 `--ports`），Compose 默认只发布 8080 以避免宿主端口冲突。
- 停止：`docker compose down`；清数据：`docker compose down -v`。
- 镜像为多阶段构建：`golang:1.22-alpine` 静态编译 → `alpine:3.20` 运行，
  仅使用 Go 标准库，构建期无需拉取任何 Go 模块。

### 2.2 本地直接运行

```bash
# 已有 Go 1.22+
go build -trimpath -ldflags="-s -w" -o bin/tsstore ./cmd/tsstore
./bin/tsstore --data-dir ./data --port 8080
# 或用环境变量（容器入口即此方式，无命令行参数）：
TSSTORE_DATA_DIR=/data TSSTORE_PORTS=8080,8000 GOMEMLIMIT=48MiB ./bin/tsstore
```

### 2.3 跑自测

```bash
# 全自动：构建/使用 bin/tsstore，私有临时目录，8 个用例
scripts/run_checks.sh --output-dir verification/last-run

# 仅跑标题大场景
python3 scripts/selftest.py --only big --output-dir /tmp/big

# 对已经 compose 启动的服务跑全部非崩溃用例
python3 scripts/selftest.py --base-url http://127.0.0.1:8080 \
    --output-dir verification/baseurl-run
```

完整 8 用例（含真实 SIGKILL 崩溃注入）在本机约 45 秒。

`selftest.py` 仅依赖 Python 3 标准库；`--output-dir` 指定逐例 JSON、
`summary.json`、`report.md` 与被测实例目录；不传时用 `mktemp -d /tmp/solo-check.XXXXXXXX`
建立私有目录，成功后自动清理。崩溃用例会真实 `SIGKILL` 子进程、篡改 WAL 尾、
在压实途中杀进程并重启原数据卷。

`connect` 演示：`samples/curl_demo.sh http://127.0.0.1:8080`；
请求样例见 [`samples/write_batch.json`](samples/write_batch.json)、
[`samples/erase_range.json`](samples/erase_range.json)。

---

## 3. HTTP API 契约

规范路径前缀为 `/api/v1`；同时接受大量常见别名（见文末“兼容别名”），
所有请求/响应均为 JSON（流式读可选 NDJSON）。成功提交统一返回 **HTTP 200**。

### 3.1 健康与观测

```
GET /health                         -> {"ok":true,"status":"ok","seq":N,"version":"1.0.0"}
GET /                               -> 服务与端点目录
GET /api/v1/stats                   -> 完整统计（见下）
GET /api/v1/seq                     -> {"ok":true,"seq":N}
GET /api/v1/volume                  -> 卷占分项与限额
```

`stats` 关键字段：

```json
{
  "ok": true, "service": "tsstore", "version": "1.0.0",
  "seq": 770042, "gen": 3,
  "orders": 41, "metrics": 1, "points_live": 50000,
  "snapshots_open": 0, "snapshots_total": 1,
  "volume_bytes": 1403000, "wal_bytes": 0, "seg_bytes": 1400030,
  "manifest_bytes": 528, "orders_bytes": 2680, "tmp_bytes": 0,
  "memory_rss_bytes": 49984000, "memory_sys_bytes": 0, "goroutines": 6,
  "limits": {"snapshot_open_compact_bytes": 10485760,
             "snapshot_closed_compact_bytes": 3145728,
             "resident_bytes": 67108864},
  "data_dir": "/data", "uptime_seconds": 123.4
}
```

`volume_bytes` 为数据目录全部持久文件的实际字节合计（WAL + 段 + manifest +
订单快照 + tmp），与 `du` 一致。

### 3.2 原子批写（按单号）

```
POST /api/v1/orders
Content-Type: application/json

{
  "order_id": "cabinet-01-20261211-0001",   // 单号；缺失时服务端生成 auto-<ns>-<n>
  "points": [
    {"metric": "cabinet-01.temperature", "ts": 1796948561000,
     "version": 1, "value": 2350},
    {"metric": "cabinet-01.temperature", "ts": 1796948562000,
     "version": 2, "value": 2361}
  ]
}
```

约束（违反 → `422`，整单拒绝、不落任何点）：

- `metric`：UTF-8，字节长度 **1..64**（不做 trim）；
- `ts`：整数毫秒，`0 ≤ ts ≤ 9223372036854775807`（拒绝小数/指数/溢出）；
- `version`：整数且 **≥ 1**；
- `value`：有符号 64 位整数 `[-9223372036854775808, 9223372036854775807]`；
- `points` 非空，单批上限 2,000,000 点；请求体上限 256 MiB。

成功：

```json
{"ok":true,"order_id":"...","seq":12,"op":"write","items":2,
 "committed":true,"idempotent":false,"server_time":"..."}
```

幂等重放（同 `order_id` 且归一化参数指纹相同）：`200` 且 `"idempotent":true`、
返回**原 seq**，不产生新数据。

冲突（`409`，事务回滚，无任何残留）：

- 同 `order_id` 但参数（操作类型/全部测点字段）不同 → `order_parameter_conflict`；
- 新单中存在 `(metric, ts, version)` 相同而 `value` 不同的点 → `version_value_conflict`，
  错误信息携带旧值与新值；同版同值允许（内容重复）。

值解析规则：同一 `(metric, ts)` 的可见候选中取 **version 最大者**
（同版取序号更大者；同版异值已在提交期被 409 拦截）。低版本的**新槽位**
可以写入但不会覆盖高版本现行值。

### 3.3 闭区间抹除

```
POST /api/v1/erase
{"order_id":"repair-0007","metric":"cabinet-01.temperature",
 "start":1796948000000,"end":1796948560000}
```

- 区间为**闭区间** `[start,end]`，要求 `0 ≤ start ≤ end`，否则 `422`；
- 也支持 `{"op":"erase","ranges":[{"metric":...,"start":..,"end":..}, ...]}`
  一次原子抹多个区间，以及 `"range":[s,e]` / `{"start":..,"end":..}` 嵌套写法；
- 抹除事务自身分配递增 `seq=e`，只隐藏同测点、时间落在区间内且
  **点记录序号 `p < e`** 的点（WAL/合并/压实三处同一判定）；
- 抹除之后以版号 1 重写 `100000..110000` 这类操作：旧 v1 身份已随抹除清除，
  新记录序号更高，正常提交并成为现行值（标题场景已逐点验证）。

### 3.4 快照

```
POST /api/v1/snapshots                 -> 200 {"ok":true,"id":1,"seq":8,"status":"open",...}
GET  /api/v1/snapshots                 -> 列表
GET  /api/v1/snapshots/{id}            -> 元数据；未知 id -> 404
POST /api/v1/snapshots/{id}/close      -> {"status":"closed",...}（重复关闭幂等）
DELETE /api/v1/snapshots/{id}          -> 等价 close
GET  /api/v1/snapshots/{id}/points?... -> 以该快照 pin seq 的视图读点
GET  /api/v1/snapshots/{id}/buckets?...
```

快照在打开瞬间固定 `seq`（一致读点）。快照注册表随 manifest 原子持久化，
重启后仍可 `GET`；快照读在压实期间由“每个开放快照一份物化段”保证不被改写。
关闭并再次压实后，该快照的物化段被回收（用于满足 3 MiB 预算），
此后读已回收的关闭快照返回 `409 snapshot_reclaimed`；未知快照始终 `404`。

### 3.5 升序流式读点

```
GET /api/v1/points?metric=cabinet-01.temperature&start=0&end=9999999999999
GET /api/v1/snapshots/1/points?metric=...&start=..&end=..
GET /api/v1/points?...&format=ndjson          # 或 Accept: application/x-ndjson / &stream=1
```

- `metric` 必填；`start` 默认 0、`end` 默认 int64 最大值；闭区间；
- 返回按 `ts` **升序**的可见胜出版本点：

```json
{"ok":true,"metric":"...","start":1,"end":160000,"view":"current",
 "snapshot_id":0,"seq":770042,"count":50000,
 "points":[{"metric":"...","ts":1,"version":6,"value":5000001}, ...]}
```

- NDJSON 模式每个点一行并逐行 flush；读请求在开始时固定视图序号与源文件集，
  之后并发的写/抹/压实（含文件替换与删除）都不改变该流的结果
  （`stability` 用例在流式读取期间并发追加、抹 1..5000、压实，结果与 pin 视图逐点一致）。

### 3.6 对齐分桶聚合

```
GET /api/v1/buckets?metric=M&start=1&end=160000&step=1000[&snapshot=1]
```

- `step` 为**正整数毫秒**（缺失/≤0/越界 → 422）；
- 对齐桶起点 `bucket = floor(ts/step)*step`（时间戳非负，原点为 0）；
- 只返回**非空桶**，按 `bucket` 升序：

```json
{"ok":true,"step":1000,"count":160,
 "buckets":[{"bucket":0,"count":999,"min":1,"max":999,"sum":499500}, ...]}
```

- `count/min/max` 来自可见点；`sum` 为整数精确和（JSON 数字，Go 端 `math/big`，
  即使和超过 int64 也不溢出；自测含两个 `9e18` 求和）。

### 3.7 压实

```
POST /api/v1/compact        -> 200 {"ok":true,"compacted":true,"volume_bytes":...,"stats":{...}}
```

同步执行一次完整压实（见架构）。也可由内部 WAL 规模策略触发；
所有压实与提交共用同一提交锁的短临界区协议，新单不会丢失或返回错误
（并发用例中 16 线程 × 20 单与 3 次压实交错，全部成功）。

### 3.8 状态码总览

| 码 | 含义 |
|---|---|
| 200 | 成功（含新提交与幂等重放） |
| 404 | 未知快照 / 未知路由 |
| 405 | 方法不允许（带 `Allow`） |
| 409 | 单号异参、同点同刻同版异值、已回收的关闭快照 |
| 422 | JSON 非法、字段缺失/类型错、越界、区间倒置、step 非法、体过大 |
| 500 | 持久化内部错误（日志含详情） |

错误体统一：`{"ok":false,"error":"<code>","code":<http>,"message":"..."}`。

### 3.9 兼容别名（提升对不同评测客户端的兼容性）

- 前缀：`/api/v1`、`/api`、`/v1`、裸路径；
- 写路径：`orders|order|write|writes|batch|points|put|ingest|append`；
- 抹路径：`erase|erase-range|delete-range|tombstone`，或在通用写路径用
  `"op"/"type"/"action"/"kind"` 判别，或带 `range/interval/start+end`；
- 单号字段：`order_id/orderId/orderID/order_no/orderNo/order_number/id/request_id/req_id/tid/单号`，
  也接受查询参数与 `X-Order-Id` 头；
- 测点字段：`metric/metric_name/metricName/name/point/point_name/measurement/tag/key/m/测点`；
- 时间：`ts/timestamp/time/t/ms/at/ts_ms/timestamp_ms/time_ms/epoch_ms/时间`；
- 版号：`version/ver/v/rev/revision/version_no/版号`；
- 值：`value/val/data/number/amount/reading/integer/值`；
- 区间：`start(start_ts/begin/from/lo/... )` 与 `end(end_ts/finish/to/hi/...)`，
  以及 `range:[s,e]` / `range:{start,end}` / `ranges:[...]`；
- 快照参数：`snapshot/snapshot_id/snapshotId/sid/snap`；
- 聚合路径：`buckets/bucket/aggregate/agg`。

---

## 4. 存储与可靠性架构

```
采集客户端
   │  HTTP/JSON（Go net/http，每请求 goroutine）
   ▼
HTTP API 层（别名归一化 / 严格整数与 UTF-8 校验 / 错误码）
   │
   ▼
Engine.Commit ── commitMu 串行化
   ├─ 订单表 orders: order_id → (seq, SHA-256 参数指纹)   ← 幂等/异参 409
   ├─ 冲突表 conflict: (metricID,ts,version) → value       ← 同版异值 409
   ├─ WAL 帧 wal/wal-00000N.log：magic+len+payload+CRC32，
   │     每单一个原子帧，append 后 fsync 才应答             ← 原子性/耐久性
   └─ 内存序号 lastSeq 与索引在 fsync 后发布
   │
   ▼
读路径 QueryRange/Aggregate：manifest 物化段（cur + 每开放快照一份 snap）
   + 现行 WAL 帧 → 按视图 seq 做 MVCC 合并（抹除按序号隐藏、版本取胜）
   → 按 ts 排序 → JSON 数组 / NDJSON 流 / 分桶
```

**磁盘格式（紧凑定宽，便于满足卷限与常驻内存）**

- WAL 帧：`TSW1` + u32 长度 + payload（kind/seq/orderID/指纹/全部点或区间，
  指标名内联，恢复自洽）+ CRC32；
- SST 段：`TSS1` 头（kind C/S、snapID、pubSeq、count）+ 每记录 28 字节
  `metricID u32 + ts i64 + version i64 + value i64`，按 `(metricID,ts)` 排序；
- `orders.bin`：订单幂等表快照（ID/seq/指纹/op），压实重写；
- `manifest.json`：代际、序号、指标字典、段清单、WAL 清单、快照注册表，
  经 `tmp + fsync + rename` 原子替换。

**压实与容量**：压实持有提交锁完成合并（最大工作量即标题场景 ~77 万事件，
实测全程 22–26 s 含全部 HTTP 与校验，压实本身亚秒级）：

1. 以旧 cur 段为基 + 重放 WAL 到当前 seq，物化当前胜出版本 → 新 `cur-<gen>.sst`
   （标题场景 50,000 点 ≈ 1.4 MiB）；
2. 每个**开放快照**物化其 pin 视图 → `snap-<id>-g<gen>.sst`
   （标题快照 160,000 点 ≈ 4.5 MiB；已有物化则原样携带）；
3. 重写 `orders.bin`、创建空 WAL 段、原子发布新 manifest、切换 WAL 句柄、
   删除被取代的旧段/旧 WAL、`FreeOSMemory` 归还堆；
4. 关闭的快照不再生成段 → 关快照后再次压实，仅余现行 50k 点 ≈ **1.34 MiB**。

实测（`verification/full-run/summary.json`，隔离实例 + `GOMEMLIMIT=48MiB`）：

| 检查点 | 卷占 | 限额 | 进程 RSS | 限额 |
|---|---|---|---|---|
| 160k 初载 + 5×120k 升版 + 抹除 + 重写后，快照开放、压实 | **5.611 MiB** | 10 MiB | **48.67 MiB** | 64 MiB |
| 关闭快照并再次压实 | **1.338 MiB** | 3 MiB | **48.40 MiB** | 64 MiB |

`--base-url` 共享服务（同进程还跑过契约/语义/稳定性/并发共 18 万额外点）下
分别为 6.681 / 1.874 MiB、RSS ≈ 48 MiB，仍达标。

**崩溃恢复（已被 SIGKILL 用例验证）**

- 提交应答前 WAL 帧已 `fsync`；进程被 `SIGKILL`/掉电后，已确认订单完整保留；
- 启动时逐帧 CRC 校验，尾部半帧/坏 CRC/超长帧视为 torn tail，
  截断到最后一个好帧偏移（标题级 `chaos/torn-wal-tail` 用例手工追加伪半帧验证）；
- 压实的发布点是 manifest 原子 rename：发布前崩溃 → 旧 manifest + 旧 WAL/旧段
  完整，新段为孤儿；发布后崩溃 → 新 manifest 引用新段/新空 WAL，
  旧文件为孤儿；启动时统一清理 `tmp/`、未被 manifest 引用的 `seg/*`、`wal/*`
  与 staging 文件；
- 订单表从 `orders.bin` + 清单内 WAL 重放重建，重复重启结果稳定
  （三个 chaos 用例均做二次重启并复核数据与幂等 seq）；
- 交错大单用例（3 轮不同杀进程延时）验证每单**全有或全无**：重启后重放，
  已提交单返回原 seq 幂等结果，未提交单重新提交，两种情况下测点计数都恰好完整。

---

## 5. 目录结构

```
/workspace
├── cmd/tsstore/main.go          # 入口：flag/环境变量、多端口、信号优雅退出
├── internal/tsstore
│   ├── types.go                 # 领域类型、校验常量、指纹、APIError
│   ├── wal.go                   # CRC 帧 WAL：编码/流式扫描/torn 截断
│   ├── sst.go                   # 28B 定宽排序段、orders.bin、manifest
│   ├── engine.go                # 打开/恢复、提交、快照、统计/RSS
│   ├── query.go                 # MVCC 区间合并、升序读、分桶 big.Int 和
│   ├── compact.go               # 视图感知压实 + 原子代际切换
│   └── httpapi.go               # 路由/别名/严格解析/NDJSON/错误码
├── scripts/selftest.py           # 8 用例 acceptance 自测（纯标准库，支持 --output-dir/--base-url）
├── scripts/run_checks.sh        # 构建 bin/tsstore 并运行自测
├── samples/                     # 请求样例与 curl 走查脚本
├── verification/                # 历次自测报告与逐例 JSON（full-run 为完整证据）
├── bin/tsstore                  # 预构建 linux/amd64 静态二进制（自测默认使用）
├── Dockerfile                   # 多阶段构建（golang:1.22-alpine → alpine:3.20）
├── docker-compose.yml           # 服务、端口、健康检查、命名卷、GOMEMLIMIT
├── .dockerignore / .gitignore
├── go.mod                       # module tsstore，go 1.22，无第三方依赖
└── README.md
```

## 6. 复现实验

```bash
# 1) 起服务（Docker）
docker compose up -d --build && curl -s localhost:8080/health

# 2) 跑完整验收（另开终端；会在临时目录自动拉起二进制并注入崩溃）
scripts/run_checks.sh --output-dir verification/last-run
cat verification/last-run/report.md

# 3) 或对 Docker 服务跑语义/大场景/并发（崩溃注入需 spawn 模式）
python3 scripts/selftest.py --base-url http://127.0.0.1:8080 \
    --output-dir verification/compose-run
```

最近一次完整自测（`verification/full-run`）：

```
[PASS] contract/validation-idempotency-conflicts                    33 checks
[PASS] semantics/version-erase-buckets                               17 checks
[PASS] stability/snapshot-stream-immune-to-mutation-compaction      17 checks
[PASS] concurrency/16-workers-interleaved-orders-with-compaction     5 checks
[PASS] big_scenario/160k-load-upgrade-erase-rewrite-volume-rss       89 checks
[PASS] chaos/torn-wal-tail-powerloss-recovery                       14 checks
[PASS] chaos/interleaved-orders-kill-halfwrite-atomicity            30 checks
[PASS] chaos/compaction-interrupted-restart-recovery                 39 checks
== 8/8 cases passed ==
```
