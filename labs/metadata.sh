#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C
root=$(cd "$(dirname "$0")/.." && pwd)
source "$root/labs/env.sh"
current="$HADOOP_LAB_DIR/nn/current"
[[ -f $current/VERSION && $(hdfs getconf -confKey fs.defaultFS) == hdfs://127.0.0.1:9000 ]] || {
  echo '请先启动本仓库的单节点实验集群。' >&2; exit 1
}
[[ $(hdfs getconf -confKey dfs.namenode.name.dir) == "file://$HADOOP_LAB_DIR/nn" ]] || {
  echo '当前 NameNode 元数据目录与实验配置不一致。' >&2; exit 1
}
exec 9>"$HADOOP_LAB_DIR/cluster.lock"
flock -n 9 || { echo '请在另一项元数据或集群启停实验结束后运行。' >&2; exit 1; }

work=$(mktemp -d /tmp/hadoop-review-metadata.XXXXXXXX)
marker="/user/$(id -un)/metadata-$(python3 -c 'import uuid; print(uuid.uuid4().hex)').txt"
printf '%s\n' "$marker" > "$work/path"
printf '证据目录 %s\nHDFS 标记 %s\n' "$work" "$marker"
mkdir "$work/before" "$work/after"

# Hadoop 的固定宽度 txid 使文件名字典序与事务顺序相同。过滤掉 .md5 和临时文件。
latest_image() {
  find "$1" -maxdepth 1 -regextype posix-extended -type f -regex '.*/fsimage_[0-9]+' -printf '%f\n' |
    sort | tail -n 1
}
roll() {
  local report txid
  report=$(hdfs dfsadmin -rollEdits)
  txid=$(awk '/New segment starts at txid/ {print $NF}' <<< "$report")
  [[ $txid =~ ^[0-9]+$ ]] || { printf '%s\n' "$report" >&2; return 1; }
  printf '%s\n' "$txid"
}

hdfs dfsadmin -fetchImage "$work/before"
before=$(latest_image "$work/before")
hdfs oiv -p Delimited -i "$work/before/$before" -o "$work/before.tsv"
first=$(roll)
printf 'order=42\n' > "$work/payload"
# 直接写唯一的新路径，让 OP_ADD 和 OP_CLOSE 都带最终文件名。
hdfs dfs -put -d "$work/payload" "$marker"
hdfs dfs -cat "$marker" > "$work/read-back"
cmp "$work/payload" "$work/read-back"
next=$(roll)
printf -v segment 'edits_%019d-%019d' "$first" "$((next-1))"
cp -- "$current/$segment" "$work/"
hdfs oev -p xml -i "$work/$segment" -o "$work/edits.xml"

# 一次性生成 checkpoint 后该进程会退出。直接复制它产出的镜像，保留独立证据。
if ! hdfs secondarynamenode -checkpoint force > "$work/checkpoint.log" 2>&1; then
  cat "$work/checkpoint.log" >&2; exit 1
fi
checkpoint_uri=$(hdfs getconf -confKey dfs.namenode.checkpoint.dir)
checkpoint_dir="${checkpoint_uri#file://}/current"
after=$(latest_image "$checkpoint_dir")
cp -- "$checkpoint_dir/$after" "$work/after/"
hdfs oiv -p Delimited -i "$work/after/$after" -o "$work/after.tsv"

python3 - "$work" "$before" "$after" <<'PY'
import csv
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

work = Path(sys.argv[1])
marker = (work / "path").read_text().strip()
before, after = (int(name.split("_")[1]) for name in sys.argv[2:])

def marker_rows(table):
    with (work / table).open() as stream:
        return [row for row in csv.DictReader(stream, delimiter="\t") if row["Path"] == marker]

events = {}
for record in ET.parse(work / "edits.xml").iterfind("RECORD"):
    if record.findtext("DATA/PATH") == marker:
        op = record.findtext("OPCODE")
        txid = int(record.findtext("DATA/TXID"))
        events[op] = txid
        print(f"{txid} {op} {marker}")
assert before < events["OP_ADD"] < events["OP_CLOSE"] <= after, (before, events, after)
assert not marker_rows("before.tsv"), marker
rows = marker_rows("after.tsv")
assert len(rows) == 1 and int(rows[0]["FileSize"]) == (work / "payload").stat().st_size, rows
print(f"checkpoint txid {before} -> {after}, file size {rows[0]['FileSize']} bytes")
PY
echo 'PASS metadata'
