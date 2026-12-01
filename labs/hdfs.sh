#!/usr/bin/env bash
set -Eeuo pipefail
export LC_ALL=C
trap 'printf "HDFS 实验在第 %s 行失败\n" "$LINENO" >&2' ERR

fs_uri=$(hdfs getconf -confKey fs.defaultFS)
case "${fs_uri%/}" in
  hdfs://127.0.0.1:9000|hdfs://localhost:9000) ;;
  *) printf '请加载本仓库的单节点配置，当前 fs.defaultFS=%s\n' "$fs_uri" >&2; exit 1 ;;
esac

work=$(mktemp -d /tmp/hadoop-review-hdfs.XXXXXXXX)
run="/tmp/${work##*/}"
owns_run=false
snapshot_allowed=false
snapshot_created=false
cleanup() {
  local status=$?
  trap - EXIT ERR
  if "$snapshot_created"; then
    hdfs dfs -deleteSnapshot "$run" before >/dev/null || status=1
  fi
  if "$snapshot_allowed"; then
    hdfs dfsadmin -disallowSnapshot "$run" >/dev/null || status=1
  fi
  if "$owns_run"; then
    hdfs dfs -rm -r -skipTrash "$run" >/dev/null || status=1
  fi
  rm -rf -- "$work" || status=1
  exit "$status"
}
trap cleanup EXIT

expect() {
  if [[ $1 != "$2" ]]; then
    printf '期望 <%s>，实际 <%s>\n' "$2" "$1" >&2
    return 1
  fi
  printf '通过 · %s\n' "$3"
}

hdfs dfsadmin -report -live > "$work/report"
grep -Fx 'Live datanodes (1):' "$work/report"
expect "$(hdfs dfsadmin -safemode get)" 'Safe mode is OFF' 'NameNode 接受写入'
hdfs dfs -mkdir -p /tmp
hdfs dfs -mkdir "$run"
owns_run=true
printf '本次 HDFS 目录 %s\n' "$run"

# 先在临时文件名下写完，再一次 rename 到消费者读取的名称。
printf 'GET /orders 200\n' > "$work/access.log"
file="$run/access.log"
hdfs dfs -put "$work/access.log" "$run/access.pending"
hdfs dfs -mv "$run/access.pending" "$file"
hdfs dfs -get "$file" "$work/download.log"
cmp "$work/access.log" "$work/download.log"
printf '通过 · 下载内容逐字节相同\n'

# 覆盖本次客户端创建文件时的块大小和副本数。
head -c 2097153 /dev/zero > "$work/payload"
payload="$run/payload"
hdfs dfs -Ddfs.blocksize=1048576 -Ddfs.replication=1 -put "$work/payload" "$payload"
expect "$(hdfs dfs -stat '%b %o %r' "$payload")" '2097153 1048576 1' '长度、块大小、目标副本数'
hdfs fsck "$payload" -files -blocks -locations > "$work/blocks"
grep -E 'len=[0-9]+ Live_repl=' "$work/blocks"
lengths=$(awk '/Live_repl=1 / { for (i=1; i<=NF; i++) if ($i ~ /^len=/) print substr($i,5) }' "$work/blocks")
expect "$lengths" $'1048576\n1048576\n1' '三个块，最后一个块只有一个字节'

hdfs dfs -setrep 2 "$payload"
expect "$(hdfs dfs -stat '%r' "$payload")" 2 '目标副本数改为 2'
hdfs fsck "$payload" -files -blocks -locations > "$work/replicas"
expect "$(grep -c 'Live_repl=1 ' "$work/replicas")" 3 '每个块只有一份存活副本'
hdfs dfs -setrep 1 "$payload"

mkdir "$work/shards"
for letter in a b c; do
  printf '%s\n' "$letter" > "$work/shards/$letter.txt"
done
cat "$work/shards/"*.txt > "$work/all.txt"
hdfs dfs -mkdir "$run/shards" "$run/merged"
hdfs dfs -put "$work/shards/"*.txt "$run/shards/"
hdfs dfs -put "$work/all.txt" "$run/merged/"
expect "$(hdfs dfs -count "$run/shards" | awk '{print $2, $3}')" '3 6' '三个小文件共六字节'
expect "$(hdfs dfs -count "$run/merged" | awk '{print $2, $3}')" '1 6' '合并后一个文件共六字节'

hdfs dfs -chmod 750 "$run"
hdfs dfs -chmod 640 "$file"
expect "$(hdfs dfs -stat '%A' "$run")" 'rwxr-x---' '目录允许所属组列举和穿越'
expect "$(hdfs dfs -stat '%A' "$file")" 'rw-r-----' '文件允许所属组读取'

hdfs dfsadmin -allowSnapshot "$run"
snapshot_allowed=true
hdfs dfs -createSnapshot "$run" before
snapshot_created=true
printf 'POST /orders 201\n' > "$work/new.log"
hdfs dfs -put -f "$work/new.log" "$file"
expect "$(hdfs dfs -cat "$file")" 'POST /orders 201' '当前版本'
old="$run/.snapshot/before/access.log"
expect "$(hdfs dfs -cat "$old")" 'GET /orders 200' '快照版本'
hdfs dfs -cp "$old" "$run/recovered.log"
hdfs dfs -get "$run/recovered.log" "$work/recovered.log"
cmp "$work/access.log" "$work/recovered.log"
printf '通过 · 从快照恢复的文件与原件逐字节相同\n'
