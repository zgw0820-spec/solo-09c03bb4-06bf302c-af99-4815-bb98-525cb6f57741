#!/usr/bin/env bash
# 运维按时率 API 演示：值班屏变慢时，在慢请求仍在途期间查看判定。
#
# 前置：已用 `docker compose up --build`（代理 :8080、主镜像 :8001、备镜像 :8002）
#       或 `bash scripts/run_local.sh` 启动三个进程。
# 用法：bash scripts/ops_demo.sh
#       PROXY_BASE=http://localhost:8080 bash scripts/ops_demo.sh
#
# 时间参数为 UTC 整秒 epoch；窗口半开 [start, end)。
set -u

BASE="${PROXY_BASE:-http://127.0.0.1:8080}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PY=python3
[ -x "$ROOT/.venv/bin/python" ] && PY="$ROOT/.venv/bin/python"

TMPD="$(mktemp -d /tmp/ops-demo.XXXXXX)"
trap 'rm -rf "$TMPD"' EXIT

section() { printf '\n========== %s ==========\n' "$1"; }

# 从 stdin 的 JSON 中取字段：jget <key>
jget() { "$PY" -c 'import json,sys; d=json.load(sys.stdin); v=d.get(sys.argv[1]); print("" if v is None else v)' "$1"; }

# 美化 JSON 且不转义中文
pretty() { "$PY" -c 'import json,sys; json.dump(json.load(sys.stdin), sys.stdout, ensure_ascii=False, indent=2); print()'; }

# 打印判定摘要：summary <json-file>
summary() {
  "$PY" - "$1" <<'PYEOF'
import json, sys
d = json.load(open(sys.argv[1]))
if d.get("coverage") == "insufficient":
    print(f"  覆盖不足: {d.get('coverage_reasons')}  {d.get('message','')}")
else:
    c = d["counts"]
    print(f"  窗口 {d['window']['start_utc']} ~ {d['window']['end_utc']} UTC"
          f"  目标 {d['target_rate']:g}")
    print(f"  计数: total={c['total']} on_time={c['on_time']} "
          f"missed={c['missed']} pending={c['pending']}")
    print(f"  判定: {d['verdict']}（{d['verdict_zh']}） alarm={d['alarm']}")
    print(f"  说明: {d['message']}")
PYEOF
}

ops_query() {  # ops_query <name> <start> <end> [target]
  local name="$1" s="$2" e="$3" target="${4:-0.9}"
  local out="$TMPD/ops-$name.json"
  curl -sS -m 10 "$BASE/ops/on-time?start=$s&end=$e&target=$target" -o "$out"
  printf '\n$ curl "%s/ops/on-time?start=%s&end=%s&target=%s"\n' "$BASE" "$s" "$e" "$target"
  pretty < "$out"
  printf '\n--- 摘要 ---\n'
  summary "$out"
}

section "0. 运维 API 元信息（服务器 UTC 时钟 / 本次启动时刻 / 1.5s SLA / 5 分钟保留）"
curl -sS -m 5 "$BASE/ops/meta" | pretty
META="$(curl -sS -m 5 "$BASE/ops/meta")"
STARTED_FLOAT="$(printf '%s' "$META" | jget started_at)"
STARTED_INT="$("$PY" -c 'import math,sys; print(math.ceil(float(sys.argv[1])))' "$STARTED_FLOAT")"
NOW_INT="$(date +%s)"

section "1. 空窗判定：在还没发任何设备请求时，查启动秒那一秒 -> no_traffic（无流量）"
S0="$STARTED_INT"; E0=$((STARTED_INT + 1))
ops_query empty "$S0" "$E0" "0.9"

section "2. 覆盖不足两种情形"
printf '\n$ 窗口起点早于本次启动（start=%s = started_at=%s - 10）\n' "$((STARTED_INT - 10))" "$STARTED_INT"
curl -sS -m 5 "$BASE/ops/on-time?start=$((STARTED_INT - 10))&end=$((STARTED_INT + 30))&target=0.9" \
  | pretty
printf '\n$ 窗口落在 5 分钟保留范围之外（start=%s = now-%s-400）\n' "$((NOW_INT - 400))" "$NOW_INT"
curl -sS -m 5 "$BASE/ops/on-time?start=$((NOW_INT - 400))&end=$((NOW_INT - 390))&target=0.9" \
  | pretty

section "3. 制造一批设备流量（含快请求、迟到 200、两路挂起的慢请求、一个在途待定请求）"
# 批次窗口：最近 120s 且不早于本次启动；终点取当前整秒 +5，覆盖正在走的这一秒
NOW_INT="$(date +%s)"
BATCH_S="$((NOW_INT - 120))"
[ "$BATCH_S" -lt "$STARTED_INT" ] && BATCH_S="$STARTED_INT"
BATCH_E=$((NOW_INT + 5))
echo "批次窗口（UTC 整秒）: [$BATCH_S, $BATCH_E)  =  $(date -u -d "@$BATCH_S" +%FT%TZ) ~ $(date -u -d "@$BATCH_E" +%FT%TZ)"

# 3a. 三笔会按时的：正常主路秒回；主路 503 立即补发备路；通用 delay=0.7 仍在 1.5s 内
( curl -sS -m 20 -o /dev/null -w 'ok-a 正常主路:            http=%{http_code} 耗时=%{time_total}s\n' \
    "$BASE/devices/ops-demo-ok-a" > "$TMPD/ok-a.status" ) &
( curl -sS -m 20 -o /dev/null -w 'ok-b 主路503补发备路:     http=%{http_code} 耗时=%{time_total}s\n' \
    "$BASE/devices/ops-demo-ok-b?primary_status=503" > "$TMPD/ok-b.status" ) &
( curl -sS -m 20 -o /dev/null -w 'ok-c 通用delay=0.7:      http=%{http_code} 耗时=%{time_total}s\n' \
    "$BASE/devices/ops-demo-ok-c?delay=0.7" > "$TMPD/ok-c.status" ) &
# 3b. 迟到的 200：两路都 delay=2.2，主路约 2.2s 才发完（>1.5s -> 失约）
( curl -sS -m 20 -o /dev/null -w 'late 通用delay=2.2:      http=%{http_code} 耗时=%{time_total}s（迟到200）\n' \
    "$BASE/devices/ops-demo-late?delay=2.2" > "$TMPD/late.status" ) &
# 3c. 慢请求：两路只回响应头正文挂 6s，代理 3s 总时限才 504；但 1.5s SLA 一过即失约
( curl -sS -m 20 -o /dev/null -w 'slow 两路hang=6:         http=%{http_code} 耗时=%{time_total}s（约3s后504）\n' \
    "$BASE/devices/ops-demo-slow?primary_hang=6&backup_hang=6" > "$TMPD/slow.status" ) &

echo "已发出 5 个后台请求；等待 1.9s（慢请求已越过 1.5s SLA，但都还没结束）..."
sleep 1.9

# 3d. 临查询前再发一笔 1.0s 回包的请求：查询时它只走了约 0.2s，应列为待定
( curl -sS -m 20 -o /dev/null -w 'fresh 临查前delay=1.0:   http=%{http_code} 耗时=%{time_total}s\n' \
    "$BASE/devices/ops-demo-fresh?delay=1.0" > "$TMPD/fresh.status" ) &
sleep 0.25

section "4. 【关键操作】慢查询仍在途时查看判定（target=0.9）"
echo "此刻：slow/late 仍在途但已过 1.5s -> 已计失约；fresh 在途不足 1.5s -> 待定；"
echo "      3 笔快请求已按时。预期 counts total=6 on_time=3 missed=2 pending=1 -> 失约告警。"
ops_query inflight-90 "$BATCH_S" "$BATCH_E" "0.9"

section "5. 同一窗口换目标按时率 target=0.5（判定随目标变化；计数不变）"
ops_query inflight-50 "$BATCH_S" "$BATCH_E" "0.5"

section "6. 等所有慢请求结束（slow 约 3s 处 504、late 约 2.2s 迟到 200、fresh 约 1s 按时）"
wait
for f in "$TMPD"/*.status; do cat "$f"; done

sleep 0.3
section "7. 全部结束后复查 target=0.9：迟到 200 与 504 均为失约，pending 归零"
ops_query final-90 "$BATCH_S" "$BATCH_E" "0.9"

section "8. 全部结束后 target=0.6：4/6=66.7% >= 60% -> 达标"
ops_query final-60 "$BATCH_S" "$BATCH_E" "0.6"

section "9. 逐请求明细（最近记录的实时分类与代理实际发答耗时）"
curl -sS -m 5 "$BASE/ops/records?limit=12" | pretty

cat <<'EOF'

========== 日常值班用法（滚动最近 2 分钟，UTC 整秒） ==========
# 注意：代理只保留最近 5 分钟、且数据从本次进程启动开始；
# 窗口起点早于 started_at 会得到 coverage=insufficient，所以 start 要做下限钳制。
BASE=http://127.0.0.1:8080
STARTED=$(curl -sS "$BASE/ops/meta" | python3 -c 'import json,sys,math; print(math.ceil(json.load(sys.stdin)["started_at"]))')
START=$(python3 -c 'import time; print(max(int(time.time())-120, int("'$STARTED'")))')
END=$(date +%s)
curl -sS "$BASE/ops/on-time?start=$START&end=$END&target=0.9" | python3 -m json.tool
# 轮询示例（每 5s 一次，查最近 4 分钟，仍受 5 分钟保留与启动时刻约束）：
#   while true; do
#     S=$(python3 -c 'import time; print(int(time.time())-240)')
#     E=$(date +%s)
#     curl -sS "http://127.0.0.1:8080/ops/on-time?start=$S&end=$E&target=0.9"; echo
#     sleep 5
#   done
# 判定字段：verdict = met(达标) / breached(失约, alarm=true 应告警) /
#                    pending(待定) / no_traffic(无流量) / coverage_insufficient(覆盖不足)
EOF
