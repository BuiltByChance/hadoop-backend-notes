#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d /tmp/hadoop-review-publish.XXXXXXXX)
batch="/tmp/${work##*/}"
target="$batch/requests.tsv"
hdfs dfs -mkdir "$batch"
trap 'hdfs dfs -rm -r -skipTrash "$batch" >/dev/null; rm -rf -- "$work"' EXIT
mkdir "$work/classes"
"$JAVA_HOME/bin/javac" --release 17 -classpath "$(hadoop classpath --glob)" \
  -d "$work/classes" "$root/examples/java/PublishBatch.java"
"$JAVA_HOME/bin/jar" --create --file "$work/publish.jar" -C "$work/classes" .
run=(hadoop jar "$work/publish.jar" PublishBatch)
printf '/orders\t201\n' > "$work/input"
# 两个生产者同时尝试提交同一批次。谁先到达 NameNode 不影响结果。
"${run[@]}" "$work/input" "$target" > "$work/first" & first=$!
"${run[@]}" "$work/input" "$target" > "$work/second" & second=$!
wait "$first"
wait "$second"
LC_ALL=C sort "$work/first" "$work/second" > "$work/outcomes"
diff -u <(printf 'ALREADY_PUBLISHED\nPUBLISHED\n') "$work/outcomes"
cat "$work/outcomes"
printf '/orders\t500\n' > "$work/conflict"
rc=0
"${run[@]}" "$work/conflict" "$target" > "$work/conflict.log" 2>&1 || rc=$?
[[ $rc == 3 ]] && grep -Fxq CONFLICT "$work/conflict.log" || { cat "$work/conflict.log" >&2; exit 1; }
hdfs dfs -get "$target" "$work/result"
cmp "$work/input" "$work/result"
[[ $(hdfs dfs -count "$batch" | awk '{print $2}') == 1 ]]
echo 'PASS publish：并发重试得到同一批，冲突返回 3，已发布内容保持完整。'
