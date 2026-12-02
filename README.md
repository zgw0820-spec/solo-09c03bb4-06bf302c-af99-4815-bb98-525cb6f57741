# 厂区值班屏 · 设备状态查询代理

按设备号查询设备**在线状态**和**最近心跳**。FastAPI 实现的 HTTP 代理前置在两个
设备状态镜像（主 / 备）之前，做"主路优先、备路补发、统一时限、备路限额"的调度。

## 目录结构

```
proxy/            代理服务
  app.py          调度主逻辑（主路优先、补发、两路竞速、统一时限）
  config.py       环境变量配置
  limiter.py      备路全局在途名额（信号量）
mirror/
  app.py          设备状态镜像（主/备同一份代码，用 MIRROR_ROLE 区分角色），
                  内置慢回包/挂起/截断/错误码等故障注入，用于演示和自测
scripts/
  run_local.sh    无 Docker 时本地直跑三个进程
  demo.sh         慢回包、截断、限额的演示请求
  selftest.py     端到端自测（自动拉起三个进程并断言 17 项行为）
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

## 配置（环境变量）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `PROXY_TOTAL_TIMEOUT` | `3.0` | 两路共用、接单起算的总时限（秒） |
| `PROXY_PRIMARY_WAIT` | `1.0` | 主路等待窗口（秒），超时未收完即补发备路 |
| `PROXY_BACKUP_MAX_INFLIGHT` | `2` | 备路全局在途名额上限 |
| `PROXY_UPSTREAM_HTTP_TIMEOUT` | `10.0` | 单次回源 HTTP 超时上限（实际取剩余时限） |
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

## 演示脚本覆盖的场景

- 正常请求走主路，不补发；
- 主路慢到超过总时限 → 超窗口补发备路 → 走备路；
- 主路 503 → 立即补发备路；
- 主路正文截断 → 不算成功 → 走备路；
- 两路只回响应头 / 两路截断 → 统一时限到期 → 504；
- 并发 3 个慢请求：备路在途达到上限 2、第 3 个排队，结束后名额全部释放；
- 备路名额占满时，主路正常请求不受影响、秒回成功。
