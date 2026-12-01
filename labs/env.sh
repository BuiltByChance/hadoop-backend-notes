#!/usr/bin/env bash
# 从仓库根目录执行 source labs/env.sh，给当前 Bash 设置实验环境。
export HADOOP_LAB_CACHE="${HADOOP_LAB_CACHE:-$HOME/.cache/hadoop-review}"
export HADOOP_LAB_DIR="${HADOOP_LAB_DIR:-$HOME/.local/state/hadoop-review-3.5.0}"
export HADOOP_HOME="$HADOOP_LAB_CACHE/hadoop-3.5.0"
export HADOOP_CONF_DIR="$HADOOP_LAB_DIR/conf"
export HADOOP_COMMON_HOME="$HADOOP_HOME" HADOOP_HDFS_HOME="$HADOOP_HOME"
export HADOOP_MAPRED_HOME="$HADOOP_HOME" HADOOP_YARN_HOME="$HADOOP_HOME"
export YARN_CONF_DIR="$HADOOP_CONF_DIR"
export HADOOP_LOG_DIR="$HADOOP_LAB_DIR/logs" HADOOP_PID_DIR="$HADOOP_LAB_DIR/pids"
export YARN_LOG_DIR="$HADOOP_LOG_DIR" YARN_PID_DIR="$HADOOP_PID_DIR"
if [[ -z ${JAVA_HOME:-} ]] && command -v javac >/dev/null; then
  JAVA_HOME=$(dirname "$(dirname "$(readlink -f "$(command -v javac)")")")
  export JAVA_HOME
fi
export PATH="$HADOOP_HOME/bin:$HADOOP_HOME/sbin:${JAVA_HOME:-/usr}/bin:$PATH"
