# 厂区值班屏 · 设备状态查询代理

按设备号查询设备**在线状态**和**最近心跳**。FastAPI 实现的 HTTP 代理前置在两个
设备状态镜像（主 / 备）之前，做"主路优先、备路补发、统一时限、备路限额"的调度。

## 目录结构

```
proxy/            代理服务
  app.py          调度主逻辑（主路优先、补发、两路竞速、统一时限）
  config.py       环境变量配置
  limiter.py      备路全局在途名额（信号量）
  ops.py          运维按时率 API（/ops/on-time）：接单/发完计时中间件、
                  5 分钟滚动记录仓、三项计数与达标/失约/待定判定
mirror/
  app.py          设备状态镜像（主/备同一份代码，用 MIRROR_ROLE 区分角色），
                  内置慢回包/挂起/截断/错误码等故障注入，用于演示和自测
scripts/
  run_local.sh    无 Docker 时本地直跑三个进程
  demo.sh         慢回包、截断、限额的演示请求
  ops_demo.sh     运维 API 演示：慢请求仍在途时查看按时率判定（含空窗/覆盖不足）
  selftest.py     调度端到端自测（自动拉起三个进程并断言 17 项行为）
  ops_selftest.py 运维 API 端到端自测（自动拉起四个进程并断言 65 项行为）
Dockerfile
docker-compose.yml
requirements.txt
```

## 快速开始

### 方式一：Docker Compose（推荐）

```bash
docker compose up --build
# 代理：     http://localhost:8080
# 主镜像：   http://localhost:8001
# 备镜像：   http://localhost:8002
```

另开一个终端跑演示：

```bash
bash scripts/demo.sh                 # 默认打 http://127.0.0.1:8080
PROXY_BASE=http://localhost:8080 bash scripts/demo.sh
```

运维按时率判定（慢请求仍在途时查 `/ops/on-time`）的演示：

```bash
bash scripts/ops_demo.sh             # 自动制造在途慢请求并展示三态判定/覆盖不足/空窗
```

### 方式二：本地直跑（无需 Docker）

```bash
python3 -m venv --without-pip .venv          # 若系统 venv 缺 ensurepip
.venv/bin/python get-pip.py                   # 引导 pip（可联网时）
.venv/bin/pip install -r requirements.txt
bash scripts/run_local.sh                     # 代理 :8080、主 :8001、备 :8002
```

## 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/devices/{device_id}` | 查询设备状态，返回首个收齐完整 200 JSON 的镜像结果 |
| GET | `/health` | 代理健康检查，含备路名额实时状态 |
| GET | `/ops/on-time` | **运维按时率判定 API**：传入 UTC 整秒时段与目标按时率，返回按时/失约/待定三项计数与判定（别名 `/_internal/on-time`） |
| GET | `/ops/meta` | 运维 API 元信息：服务器 UTC 时钟、本次启动时刻、1.5s SLA、5 分钟保留配置 |
| GET | `/ops/records` | 最近设备请求的接单/发答明细与实时分类（调试用，别名 `/_internal/ops-records`） |
| GET | `/_internal/traces` | 最近 50 次请求的调度轨迹（走了哪条路、补发原因） |

成功响应头：

- `X-Upstream: primary | backup` —— 实际由哪条路返回
- `X-Proxy-Elapsed-Ms` —— 代理从接单到返回的耗时

返回体示例：

```json
{
  "device_id": "dev-1001",
  "online": true,
  "last_heartbeat": "2026-12-01T08:30:00Z",
  "mirror": "primary",
  "served_by": "primary-mirror"
}
```

两路在总时限内都没有完整结果时返回 `504`，并附带两路失败原因的 `trace`。

## 调度策略（与需求逐条对应）

1. **先查主镜像**：每个 GET 立即向主镜像发起回源。
2. **满足条件才补发备路（每请求最多一次）**：
   - 主路报错（连接错误、非 200、正文截断、JSON 解析失败等），或
   - 超过主路等待窗口 `PROXY_PRIMARY_WAIT` 主路仍未收完，
   - 且备路还有在途名额时，向备镜像补发一次。
3. **完整性判定**：只有**完整收齐且能解析的 HTTP 200 JSON** 才算成功。
   响应头先到但正文挂起、正文中途截断、非 200、JSON 不合法都判定该路失败。
   两路竞速，谁先给出完整成功结果就返回谁。
4. **统一时限**：两路共用一个从**接单时刻**起算的 deadline
   （`PROXY_TOTAL_TIMEOUT`），每次回源的 HTTP 超时取该路剩余时间。
   到期仍无完整结果即返回 `504`，并取消仍在途的回源。
5. **备路全局在途上限**：`PROXY_BACKUP_MAX_INFLIGHT` 是进程级信号量，
   所有请求共享。名额在**本地回源结束**（成功 / 失败 / 被取消）后才释放——
   即使客户端已经从主路拿到结果，已在途的备路仍会跑完（或到统一时限被取消），
   期间名额不释放。名额耗尽时新的补发请求排队，但**主路完全不受影响**。

> 实现要点：竞速等待使用 `asyncio.wait(..., return_when=FIRST_COMPLETED)`。
> 默认的 `ALL_COMPLETED` 会等齐两路，导致备路即使先收完也要陪主路等到超时。

## 运维按时率 API（值班屏告警判定）

值班屏开始变慢时，运维需要在**慢请求还没结束前**判断是否该告警。代理为每个
`GET /devices/{device_id}` 记录接单时刻与答复发完时刻（纯 ASGI 中间件包装
`send`，在最后一个响应体消息真正发出时打戳，度量的是代理发完答复，而非上游
回包完成或响应头到达），并提供判定接口：

```
GET /ops/on-time?start=<UTC整秒>&end=<UTC整秒>&target=<目标按时率>
```

### 入参

| 参数 | 说明 |
| --- | --- |
| `start` | 窗口起点，UTC 整秒、**含**。支持 Unix epoch 秒整数（`1796191240`）或 UTC ISO8601（`2026-12-02T06:00:40Z`）。别名 `start_time`/`from`/`begin`/`since` |
| `end` | 窗口终点，UTC 整秒、**不含**（半开区间 `[start, end)`）。别名 `end_time`/`to`/`until` |
| `target` | 目标按时率：`0.9` 这样的小数，或 `90` / `90%` 这样的百分数；缺省 `0.95`。别名 `target_rate`/`target_pct`/`rate`/`sla` |

只统计**在 `start` 及之后、`end` 之前接单**的设备 GET；`/health`、`/ops/*`、
`/_internal/*`、404 等都不计入。

### 三项计数口径（分母为窗口内接单总数 `counts.total`，三者之和恒等于 total）

| 计数 | 判定条件（查询时刻实时计算） |
| --- | --- |
| `on_time` 按时 | 接单后 **1.5 秒内**由代理**发完**有效的 HTTP 200 答复（状态码 200 且响应体完整发出） |
| `missed` 失约 | ① 已失败：代理发完了非 200 答复（设备查询只会是 200 或 504）；② **迟到的 200**：有效 200 发完时已超过 1.5s；③ **到时仍没发完有效答复**：查询时请求仍在途，但距接单已到/过 1.5s——不用等 3s 总时限或请求结束，慢请求在途即计失约 |
| `pending` 待定 | 其余：查询时仍在途、且距接单不足 1.5s，仍有可能按时 |

### 判定规则（`verdict`，同时给出中文 `verdict_zh` 与 `alarm`）

1. `total == 0` → `no_traffic`（无流量）；
2. `on_time / total >= target` → `met`（达标）；
3. 即使待定全部按时也不够：`(on_time + pending) / total < target` → `breached`（失约，`alarm=true`，应告警）；
4. 否则 → `pending`（待定，继续观察）。

比较用 Decimal 精确计算（如 19/20 对 0.95 恰好达标），不受浮点误差影响。
响应同时返回 `rates`、`classification_reasons`（`on_time`/`late_200`/
`failed_status`/`deadline_breached`/`pending` 各多少）和 `decision`
（需要的按时数、当前数、待定全按时的上限），便于大屏与告警系统直接消费。

### 覆盖范围（数据保留与进程启动）

- 记录只保留**最近 5 分钟**（`PROXY_OPS_RETENTION_SECONDS=300`），过期记录
  在查询/写入时滚动清理，并设条数硬上限；
- 所查窗口起点**早于本次代理进程启动时刻**（原因码 `before_startup`），或
  **早于 5 分钟保留下界**（`outside_retention`）时，返回 HTTP 200 但
  `coverage="insufficient"`、`verdict="coverage_insufficient"`、`counts=null`，
  并给出 `earliest_covered_start`（可调整到的最早起点）；
- 参数缺失/不可解析、`start >= end`、`target` 越界返回 HTTP 400。

> 覆盖不足是"接口如实报告无法判定"的结果，不是请求语法错误，因此返回 200 +
> 显式 `coverage`/`verdict` 标记，方便轮询脚本统一解析；调用方按
> `coverage` 字段分支即可。

### 用 Docker Compose 操作：慢查询仍在途时查看判定

```bash
docker compose up --build -d          # 代理 :8080、主镜像 :8001、备镜像 :8002
docker compose ps                      # 三个服务均 healthy
```

开一个终端制造慢流量（两路镜像都挂起，代理要 3s 才回 504，但 1.5s SLA 一过
就已失约）：

```bash
# 后台发一个"两路只回响应头、正文挂 6s"的设备查询
curl -sS -m 10 -o /dev/null -w 'slow http=%{http_code} time=%{time_total}s\n' \
  'http://localhost:8080/devices/ops-slow?primary_hang=6&backup_hang=6' &
# 再发一个约 2s 才回的迟到 200（通用 delay 同时作用于两路）
curl -sS -m 10 -o /dev/null -w 'late http=%{http_code} time=%{time_total}s\n' \
  'http://localhost:8080/devices/ops-late?delay=2.2' &
sleep 2                                # 关键：此时两个慢请求都还在途
```

另开终端，用 UTC 整秒构造覆盖"最近 2 分钟且不早于启动"的窗口并查询：

```bash
BASE=http://localhost:8080
STARTED=$(curl -sS "$BASE/ops/meta" | python3 -c \
  'import json,sys,math; print(math.ceil(json.load(sys.stdin)["started_at"]))')
START=$(python3 -c 'import time; print(max(int(time.time())-120, int('"$STARTED"'))')
END=$(date +%s)
curl -sS "$BASE/ops/on-time?start=$START&end=$END&target=0.9" | python3 -m json.tool
```

在上述 `sleep 2` 后的查询中，两个在途慢请求都已越过 1.5s，会立刻计入
`missed`（细因 `deadline_breached`），响应形如：

```json
{
  "coverage": "full",
  "counts": {"total": 2, "on_time": 0, "missed": 2, "pending": 0},
  "classification_reasons": {"deadline_breached": 2},
  "verdict": "breached",
  "verdict_zh": "失约",
  "alarm": true,
  "message": "窗口内接单 2 笔：按时 0、失约 2、待定 0；按时率 0.0% 低于目标 90%，且待定全部按时最多 0/2=0.0% 仍不够，判定失约，应告警。"
}
```

即：**慢请求还没结束（504/迟到 200 都要 2~3s 后才发生），值班屏已能拿到
`breached + alarm=true` 的告警依据。** 等请求结束后再查，同一批记录的细因会
从 `deadline_breached` 变为 `failed_status`（504）或 `late_200`，计数不变。

一键完整演示（自动制造 6 笔混合流量，在 t≈2.1s 于在途状态查询，并展示空窗、
覆盖不足、三态判定与逐请求明细）：

```bash
bash scripts/ops_demo.sh                 # 默认 http://127.0.0.1:8080
PROXY_BASE=http://localhost:8080 bash scripts/ops_demo.sh
```

## 配置（环境变量）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `PROXY_TOTAL_TIMEOUT` | `3.0` | 两路共用、接单起算的总时限（秒） |
| `PROXY_PRIMARY_WAIT` | `1.0` | 主路等待窗口（秒），超时未收完即补发备路 |
| `PROXY_BACKUP_MAX_INFLIGHT` | `2` | 备路全局在途名额上限 |
| `PROXY_UPSTREAM_HTTP_TIMEOUT` | `10.0` | 单次回源 HTTP 超时上限（实际取剩余时限） |
| `PROXY_OPS_ON_TIME_SECONDS` | `1.5` | 运维 API 按时时限：接单后多少秒内发完有效 200 算按时（需求口径固定 1.5s） |
| `PROXY_OPS_RETENTION_SECONDS` | `300` | 运维记录保留时长（秒），即最近 5 分钟 |
| `PROXY_OPS_MAX_RECORDS` | `20000` | 运维记录条数硬上限，防止异常流量下内存增长 |
| `PROXY_OPS_DEFAULT_TARGET` | `0.95` | 调用 `/ops/on-time` 未传 `target` 时的默认目标按时率（小数） |
| `PRIMARY_URL` | `http://primary:8000` | 主镜像地址 |
| `BACKUP_URL` | `http://backup:8000` | 备镜像地址 |

## 镜像故障注入参数（演示/自测用）

镜像支持通过查询参数模拟异常，分**通用名**（`delay` 等，同时作用于两路）和
**角色前缀名**（`primary_delay` / `backup_delay` 等，只作用于对应角色）。
一旦请求里出现角色前缀参数，就按角色严格隔离，通用名不再回退，避免故障参数
从主路漏到备路。

| 参数 | 作用 |
| --- | --- |
| `delay=<秒>` / `{role}_delay` | 延迟后才响应（慢回包） |
| `hang=<秒>` / `{role}_hang` | 先回响应头，正文挂起（测试"头先到不算成功"） |
| `truncate=1` / `{role}_truncate=1` | 发半截 JSON 后断开连接（测试截断） |
| `status=<码>` / `{role}_status` | 返回非 200 |

## 自测

```bash
.venv/bin/python scripts/selftest.py
```

自动拉起主/备镜像和代理（随机本地端口），断言 17 项行为，覆盖：正常走主路、
慢回包补发、主路报错补发、正文截断、只回响应头挂起、两路截断超时、备路限额与
排队、名额在客户端拿到结果后仍占用到回源结束、名额耗尽不影响主路、调度轨迹。

运维 API 另有独立端到端自测（自动拉起主/备镜像、常规代理和一个 2s 短保留期
代理，随机端口，共 65 项断言）：

```bash
.venv/bin/python scripts/ops_selftest.py
```

覆盖：参数解析与 400 校验、空窗 `no_traffic`、早于启动/超出 5 分钟保留的
`coverage_insufficient`、1.5s 内发完 200 计按时、两路 hang 在途 1.8s 即判
`missed(deadline_breached)`（请求 3s 后才 504）、迟到 200 计 `late_200`、
0.7s 回包在 0.25s 时查为 `pending` 随后转 `on_time`、4 按时+1 待定在
target=0.9 下判 `pending` 而待定完成后转 `met`、并发 3 慢请求在途判
`breached/alarm=true`、路径过滤、`/_internal/on-time` 别名与 ISO/百分数参数、
短保留期代理上记录过期后报 `outside_retention` 且被清理；另含 27 项不依赖
网络的纯函数/分类器单测。

## 演示脚本覆盖的场景

- 正常请求走主路，不补发；
- 主路慢到超过总时限 → 超窗口补发备路 → 走备路；
- 主路 503 → 立即补发备路；
- 主路正文截断 → 不算成功 → 走备路；
- 两路只回响应头 / 两路截断 → 统一时限到期 → 504；
- 并发 3 个慢请求：备路在途达到上限 2、第 3 个排队，结束后名额全部释放；
- 备路名额占满时，主路正常请求不受影响、秒回成功。
