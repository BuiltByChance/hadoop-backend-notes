#!/usr/bin/env bash
set -euo pipefail

mode=${1:-success}
case "$mode" in
  success|failure) ;;
  *) echo "用法: bash labs/yarn.sh [success|failure]" >&2; exit 2 ;;
esac
export LC_ALL=C
: "${HADOOP_HOME:?请先加载单节点实验环境}"
examples="$HADOOP_HOME/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.5.0.jar"
[[ -r "$examples" ]] || { echo "找不到官方示例包 $examples" >&2; exit 1; }
fs=$(hdfs getconf -confKey fs.defaultFS)
[[ "$fs" == hdfs://* ]] || { echo "fs.defaultFS 需要指向实验 HDFS，当前为 $fs" >&2; exit 1; }

api=http://127.0.0.1:8088/ws/v1/cluster
rest() { curl --fail --silent --show-error --max-time 10 -H 'Accept: application/json' "$api/$1"; }
work=$(mktemp -d)
tag="review-$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
base="/tmp/hadoop-review-$(id -un)/$tag"
printf '本地证据 %s\nHDFS 目录 %s\n应用标签 %s\n' "$work" "$base" "$tag"

yarn node -list
yarn queue -status default
rest metrics > "$work/metrics.json"
python3 - "$work/metrics.json" <<'PY'
import json, sys
with open(sys.argv[1]) as source:
    m = json.load(source)["clusterMetrics"]
print(f"activeNodes={m['activeNodes']} totalMB={m['totalMB']} totalVirtualCores={m['totalVirtualCores']}")
if min(m["activeNodes"], m["totalMB"], m["totalVirtualCores"]) < 1:
    sys.exit("ResourceManager 尚未收到可用节点及其资源，请检查 NodeManager")
PY

hdfs dfs -mkdir -p "$base/in"
if [[ "$mode" == success ]]; then
  printf 'GET POST\nGET\n' | hdfs dfs -put - "$base/in/requests.txt"
else
  # TextInputFormat 依据 .gz 后缀选用 gzip 解码器。普通文本会使 map 读取失败。
  printf 'This is deliberately plain text, despite the filename.\n' | hdfs dfs -put - "$base/in/requests.gz"
fi

client_rc=0
hadoop jar "$examples" wordcount \
  -Dmapreduce.framework.name=yarn -Dmapreduce.job.queuename=default \
  "-Dmapreduce.job.tags=$tag" -Dmapreduce.job.reduces=1 \
  -Dmapreduce.job.ubertask.enable=false -Dmapreduce.map.maxattempts=1 \
  "$base/in" "$base/out" > "$work/client.log" 2>&1 || client_rc=$?
tail -n 15 "$work/client.log"

# AM 结束工作与 RM 记录应用终态之间可能隔着一次心跳。
for ((i=0; i<30; i++)); do
  rest "apps?applicationTags=$tag" > "$work/apps.json"
  app_id=$(python3 - "$work/apps.json" <<'PY'
import json, sys
with open(sys.argv[1]) as source:
    apps = (json.load(source).get("apps") or {}).get("app", [])
if len(apps) > 1:
    sys.exit("实验标签匹配到了多个应用")
if apps and apps[0]["state"] in {"FINISHED", "FAILED", "KILLED"}:
    print(apps[0]["id"])
PY
)
  [[ -n "$app_id" ]] && break
  sleep 1
done
[[ -n "$app_id" ]] || { echo "未找到这个标签的终态应用，请检查 $work/client.log 和 $work/apps.json" >&2; exit 1; }
yarn application -status "$app_id"
rest "apps/$app_id" > "$work/app.json"
rest "apps/$app_id/appattempts" > "$work/attempts.json"
python3 - "$work" "$mode" "$client_rc" <<'PY'
import json, sys
from pathlib import Path
folder = Path(sys.argv[1])
app = json.loads((folder / "app.json").read_text())["app"]
attempts = json.loads((folder / "attempts.json").read_text())["appAttempts"]["appAttempt"]
for field in ("id", "state", "finalStatus", "queue", "applicationType", "diagnostics"):
    print(f"{field}={app.get(field)}")
for attempt in attempts:
    print(f"AM attempt={attempt['id']} node={attempt.get('nodeId')} container={attempt.get('containerId')}")
expected = "SUCCEEDED" if sys.argv[2] == "success" else "FAILED"
assert app["finalStatus"] == expected, app
assert (int(sys.argv[3]) == 0) == (expected == "SUCCEEDED"), sys.argv[3]
assert app["applicationType"] == "MAPREDUCE" and app["queue"].split(".")[-1] == "default", app
assert any(a.get("containerId", "").startswith("container_") for a in attempts), attempts
PY

if [[ "$mode" == success ]]; then
  hdfs dfs -test -e "$base/out/_SUCCESS"
  hdfs dfs -cat "$base/out/part-r-00000" > "$work/result.tsv"
  diff -u <(printf 'GET\t2\nPOST\t1\n') "$work/result.tsv"
  cat "$work/result.tsv"
else
  if hdfs dfs -test -e "$base/out/_SUCCESS"; then
    echo "故障作业意外提交了成功标记" >&2
    exit 1
  fi
  # 异常堆栈有时只留在 task 日志中。给 NM 一点时间完成日志聚合。
  signature='not a gzip file|not in gzip format|incorrect header check|ZlibDecompressor\.inflateBytes'
  if ! grep -Eiq "$signature" "$work/client.log" "$work/app.json"; then
    for ((i=0; i<5; i++)); do
      yarn logs -applicationId "$app_id" > "$work/containers.log" 2>&1 || true
      grep -Eiq "$signature" "$work/containers.log" && break
      sleep 2
    done
    grep -Eiq "$signature" "$work/containers.log" || {
      echo "作业失败，但现有日志无法确认压缩格式错误，请检查 $work" >&2
      exit 1
    }
  fi
fi
printf 'PASS yarn %s (%s)\n' "$mode" "$app_id"
