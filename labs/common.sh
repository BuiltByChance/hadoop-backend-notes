#!/usr/bin/env bash
set -euo pipefail
work=$(mktemp -d /tmp/hadoop-review-common.XXXXXXXX)
trap 'rm -rf -- "$work"' EXIT
original=$(hdfs getconf -confKey fs.defaultFS)
[[ $original == hdfs://127.0.0.1:9000 ]]
printf 'configured=%s\n' "$original"
printf 'GET /health 200\n' > "$work/access.log"
hadoop fs -fs file:/// -mkdir "$work/archive"
hadoop fs -fs file:/// -put "$work/access.log" "$work/archive/one.log"
hadoop fs -cat "file://$work/archive/one.log" > "$work/from-uri"
cmp "$work/access.log" "$work/from-uri"
[[ $(hdfs getconf -confKey fs.defaultFS) == "$original" ]]
echo 'PASS common：按 URI 读取成功，单次参数只作用于本次客户端。'
