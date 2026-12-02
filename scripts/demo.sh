#!/usr/bin/env bash
# 演示请求：慢回包、截断、限额。
# 默认打本地代理 :8080（docker compose 或 scripts/run_local.sh 启动后使用）。
set -u

BASE="${PROXY_BASE:-http://127.0.0.1:8080}"

section() {
  printf '\n========== %s ==========\n' "$1"
}

hit() {
  printf '\n$ curl "%s%s"\n' "$BASE" "$1"
  curl -sS -m 10 -w '\n>>> http_code=%{http_code} total=%{time_total}s\n' "$BASE$1"
}

section "0. 健康检查（含备路名额状态）"
hit "/health"

section "1. 正常：主镜像秒回，走主路（X-Upstream=primary，不补发备路）"
hit "/devices/dev-1001"

section "2. 慢回包：主路延迟超过总时限，超等待窗口 1s 后补发备路 -> 走备路"
hit "/devices/dev-1002?primary_delay=5&backup_delay=0"

section "3. 主路报错（503）-> 立即补发备路 -> 走备路"
hit "/devices/dev-1003?primary_status=503"

section "4. 截断：主路正文发一半断开 -> 不算成功，补发备路 -> 走备路"
hit "/devices/dev-1004?primary_truncate=1"

section "5. 响应头先到正文挂起：两路都只回响应头，总时限 3s 内收不齐正文 -> 504 超时"
hit "/devices/dev-1005?primary_hang=5&backup_hang=5"

section "6. 两路都截断 -> 总时限内无完整结果 -> 504 超时（头先到/截断均不算成功）"
hit "/devices/dev-1006?primary_truncate=1&backup_truncate=1"

section "7. 限额演示：备路上限 2，并发 3 个'主路慢'请求"
echo "   补发在 1s 等待窗口后发生；备路回源较慢，第 3 个补发请求需排队等名额。"
for i in 1 2 3; do
  ( curl -sS -m 10 -w " [req$i http_code=%{http_code} time=%{time_total}s]\n" \
      "$BASE/devices/dev-lim-$i?primary_delay=2.4&backup_delay=1.6" ) &
done
# 按真实耗时轮询 2.8s（每 0.3s 一次）：t≈1.1~2.6s 应看到 inflight=2、waiting=1
poll_start=$(date +%s.%N)
while true; do
  now=$(date +%s.%N)
  el=$(awk -v n="$now" -v s="$poll_start" 'BEGIN{printf "%.2f", n-s}')
  state=$(curl -sS "$BASE/health" | sed 's/.*"backup_limiter"://; s/}$//')
  printf 't=%ss 名额状态 %s\n' "$el" "$state"
  [ "$(awk -v e="$el" 'BEGIN{print (e>2.7)}')" = "1" ] && break
  sleep 0.3
done
wait
echo "--- 全部结束后名额应全部释放（inflight=0, waiting=0）---"
curl -sS "$BASE/health"; echo

section "8. 名额用完时主路照常工作：备路被占位请求占满，另一请求主路正常秒回"
# 占住 2 个备路名额：主路慢到超过总时限，备路 hang 住，名额占用到总时限
for i in 1 2; do
  ( curl -sS -m 10 -o /dev/null -w "hold$i http_code=%{http_code}\n" \
      "$BASE/devices/dev-hold-$i?primary_delay=4&backup_hang=4" ) &
done
sleep 1.4
echo "--- 名额已占满（inflight=2）---"
curl -sS "$BASE/health"; echo
echo "--- 新请求主路正常：不依赖备路名额，照常成功且走主路 ---"
curl -sS -m 10 -w '\n>>> http_code=%{http_code} total=%{time_total}s\n' \
  "$BASE/devices/dev-1007"
wait
echo "--- 占位请求结束后 ---"
curl -sS "$BASE/health"; echo

section "9. 调度轨迹（内部观测接口，记录最近请求走了哪条路、补发原因）"
curl -sS "$BASE/_internal/traces" | python3 -m json.tool 2>/dev/null \
  || curl -sS "$BASE/_internal/traces"
echo
