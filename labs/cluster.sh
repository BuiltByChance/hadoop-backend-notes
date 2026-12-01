#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
source "$root/labs/env.sh"
[[ -f "$HADOOP_CONF_DIR/hdfs-site.xml" ]] || { echo '请先运行 bash labs/setup.sh。' >&2; exit 1; }
daemon() {
  local action=$1 cli=$2 name=$3
  # 3.5.0 的 status 在进程停止时也可能返回 0，需要检查状态文本。
  if "$cli" --daemon status "$name" 2>/dev/null | grep -Fq "$name is running as process "; then
    if [[ $action == stop ]]; then "$cli" --daemon stop "$name"; fi
  elif [[ $action == start ]]; then
    setsid "$cli" --daemon start "$name" </dev/null
  fi
}
nodes_ready() {
  curl -fsS --max-time 3 http://127.0.0.1:8088/ws/v1/cluster/metrics 2>/dev/null |
    python3 -c 'import json, sys; sys.exit(json.load(sys.stdin)["clusterMetrics"]["activeNodes"] < 1)' 2>/dev/null
}
case "${1:-}" in
  start)
    exec 9>"$HADOOP_LAB_DIR/cluster.lock"
    flock -n 9 || { echo '另一启动或停止操作正在进行。' >&2; exit 1; }
    # 子进程不能继承持有锁的描述符，否则第二次启动会误报冲突。
    if [[ ! -f $HADOOP_LAB_DIR/nn/current/VERSION ]]; then
      if [[ -d $HADOOP_LAB_DIR/nn && -n $(ls -A "$HADOOP_LAB_DIR/nn") ]]; then
        echo 'NameNode 目录非空且缺少 VERSION，请检查实验状态目录。' >&2; exit 1
      fi
      hdfs namenode -format -nonInteractive
    fi
    daemon start hdfs namenode 9>&-
    daemon start hdfs datanode 9>&-
    # 启动命令返回时 RPC 端口可能还未监听；同时等待退出初始安全模式。
    timeout 100 bash -c 'until hdfs dfsadmin -safemode get 2>/dev/null | grep -q "Safe mode is OFF"; do sleep 2; done'
    timeout 90 bash -c 'until hdfs dfsadmin -report 2>/dev/null | grep -q "Live datanodes (1)"; do sleep 2; done'
    hdfs dfs -mkdir -p "/user/$(id -un)" /tmp
    hdfs dfs -chmod 1777 /tmp
    daemon start yarn resourcemanager 9>&-
    daemon start yarn nodemanager 9>&-
    daemon start mapred historyserver 9>&-
    for ((i=0; i<60; i++)); do
      if nodes_ready && curl -fsS --max-time 3 http://127.0.0.1:19888/ws/v1/history/info >/dev/null 2>&1; then
        echo 'HDFS、YARN 与 JobHistory Server 就绪。'; exit 0
      fi
      sleep 2
    done
    echo "服务就绪超时，请检查 $HADOOP_LOG_DIR。" >&2; exit 1 ;;
  stop)
    exec 9>"$HADOOP_LAB_DIR/cluster.lock"
    flock -n 9 || { echo '另一启动或停止操作正在进行。' >&2; exit 1; }
    daemon stop mapred historyserver
    daemon stop yarn nodemanager
    daemon stop yarn resourcemanager
    daemon stop hdfs datanode
    daemon stop hdfs namenode ;;
  *) echo "用法: bash labs/cluster.sh start|stop" >&2; exit 2 ;;
esac
