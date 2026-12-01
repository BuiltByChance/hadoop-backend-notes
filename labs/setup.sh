#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
source "$root/labs/env.sh"
if ! "${JAVA_HOME:-/missing}/bin/javac" -version 2>&1 | grep -Eq '^javac 17([. ]|$)'; then
  echo '请安装 JDK 17，并让 JAVA_HOME 指向该 JDK。' >&2
  exit 1
fi
case "$(uname -m)" in
  x86_64) archive=hadoop-3.5.0.tar.gz; digest=04ab94496cc00c8b7a28d03f6308eff8d2a4e7f37a9da5e8e086e4d6fc990e7a94d661908f6a6136039536efb362614b8aecdef185b5fb8ed588f0b152c7aa16 ;;
  aarch64|arm64) archive=hadoop-3.5.0-aarch64.tar.gz; digest=feaa20fea4709050ee993aae23b05720383a0d65aeda97c68d042e52564e8e77a83196a5a6973abdc690a1e600a73308ade56ccf9baeec231d1cf0810703430f ;;
  *) echo '本实验提供 Linux x86_64 与 aarch64 二进制包。' >&2; exit 1 ;;
esac
mkdir -p "$HADOOP_LAB_CACHE" "$HADOOP_CONF_DIR" "$HADOOP_LOG_DIR" "$HADOOP_PID_DIR"
# 防止两个终端同时安装同一份发行包。
exec 9>"$HADOOP_LAB_CACHE/setup.lock"
flock 9
if [[ ! -x $HADOOP_HOME/bin/hadoop ]]; then
  stage=$(mktemp -d "$HADOOP_LAB_CACHE/install.XXXXXXXX")
  trap 'rm -rf -- "$stage"' EXIT
  if [[ -f $HADOOP_LAB_CACHE/$archive ]]; then
    tarball="$HADOOP_LAB_CACHE/$archive"
  else
    tarball="$stage/$archive"
    release=hadoop/common/hadoop-3.5.0
    curl -fL --retry 2 --connect-timeout 15 "https://downloads.apache.org/$release/$archive" -o "$tarball" ||
      curl -fL --retry 2 --connect-timeout 15 "https://archive.apache.org/dist/$release/$archive" -o "$tarball"
  fi
  printf '%s  %s\n' "$digest" "$tarball" | sha512sum -c -
  mkdir "$stage/distribution"
  tar -xzf "$tarball" --strip-components=1 -C "$stage/distribution"
  mv -T "$stage/distribution" "$HADOOP_HOME"
fi
cp -a "$HADOOP_HOME/etc/hadoop/." "$HADOOP_CONF_DIR/"
cp "$root"/conf/*-site.xml "$HADOOP_CONF_DIR/"
hadoop version
echo '环境已准备好。在当前 Bash 运行 source labs/env.sh。'
