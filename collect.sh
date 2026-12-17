#!/usr/bin/env bash
# 单节点一次性采集（只调 2 次 nvidia-smi，减少对共享 GPU 的打扰）。
echo "===GPUS==="   # index, util%, mem_used, mem_total, uuid, name
nvidia-smi --query-gpu=index,utilization.gpu,memory.used,memory.total,uuid,name --format=csv,noheader,nounits || exit 1
echo "===APPS==="   # gpu_uuid, pid, used_mem
timer=()
if command -v timeout >/dev/null; then timer=(timeout 10); fi
APPS=$("${timer[@]}" nvidia-smi --query-compute-apps=gpu_uuid,pid,used_memory --format=csv,noheader,nounits 2>/dev/null) || exit 1
echo "$APPS"
echo "===PROC==="   # pid  etimes(已运行秒)  user  args(完整命令)  —— pid 直接从 APPS 提取，不再单独查 nvidia-smi
pids=$(echo "$APPS" | awk -F, 'NF>=2{gsub(/ /,"",$2); print $2}' | sort -u | paste -sd, -)
[ -n "$pids" ] && ps -o pid= -o etimes= -o user:32= -o args= -p "$pids" 2>/dev/null
echo "===SYS==="
echo "host=$(hostname)"
echo "cores=$(nproc)"
echo "load=$(awk '{print $1, $2, $3}' /proc/loadavg)"
free -m | awk '/Mem:/{print "mem="$3"/"$2}'
echo "===END==="
