# 运行模式与配置 · 一行日志到底写到哪里

## 准备独立实验环境

使用 Linux x86_64 或 aarch64、Bash、JDK 17（含 `javac` 与 `jar`）、Python 3、curl、tar、GNU coreutils、grep、awk、diff 与 flock。Ubuntu 可执行 `sudo apt-get install openjdk-17-jdk-headless curl python3 util-linux diffutils`。建议给练习环境留 8 GiB 内存和 5 GiB 可用磁盘。x86_64 的 Hadoop 压缩包约 555 MiB。第一次安装需要连接 Apache 下载站，随后可重复使用本地发行包。[官方下载与校验](https://hadoop.apache.org/releases.html)

在克隆的仓库根目录运行以下命令，后续各章沿用同一 Bash。JDK 并存时，先把 `JAVA_HOME` 指向 17；脚本也可从当前 `javac` 推导安装位置。

```bash
bash labs/setup.sh
source labs/env.sh
java -version
hadoop version
hdfs getconf -confKey fs.defaultFS
```

预期看到 Java 17、Hadoop 3.5.0，以及 `hdfs://127.0.0.1:9000`。安装脚本比对固定的 Apache SHA-512 摘要后才解压。已有官方压缩包时可把它放到 `~/.cache/hadoop-review/`。解压后的发行包在该目录的 `hadoop-3.5.0/` 下。配置、PID、日志和 HDFS 数据放在 `~/.local/state/hadoop-review-3.5.0/`，也可在首次安装前设置 `HADOOP_LAB_CACHE` 和 `HADOOP_LAB_DIR` 为独立的绝对路径。[环境变量](../labs/env.sh) · [安装脚本](../labs/setup.sh)

## 1. 同一客户端，根据 URI 选择存储

接口服务中的 `/tmp` 指操作系统目录。在 Hadoop 客户端里，无 scheme 的绝对路径交给 `fs.defaultFS`。指定 `file:///` 会使用客户端所在机器的磁盘，`hdfs://主机:端口/` 会联系相应的 NameNode。下面这个实验在所有守护进程启动之前就能跑。[FileSystem Shell](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/FileSystemShell.html)

```bash
bash labs/common.sh
```

脚本读取本仓库的默认 URI，用 `hadoop fs -fs file:/// -put` 写入临时目录，再用带 `file://` 的完整路径读回。输入为一行 `GET /health 200`，断言逐字节相同。最后重新启动客户端进程查询默认 URI，仍应是 `hdfs://127.0.0.1:9000`。这能区分单条命令的覆盖和配置文件中的默认值。[可执行示例](../labs/common.sh)

## 2. 先选数据位置，再选计算位置

| 组合 | 输入和输出 | 谁执行任务 | 观察方法 |
| --- | --- | --- | --- |
| 本地复习 | `file:///` | 客户端 JVM 内的 LocalJobRunner | `bash labs/mapreduce.sh local`，得到 `job_local…` 和本地结果目录。 |
| 单节点伪分布式 | HDFS | YARN 分配容器运行 AM 和任务 | 启动下面的集群后运行 `bash labs/mapreduce.sh yarn`，得到 `application_…`，HDFS 中出现结果。 |

HDFS 和 YARN 负责不同问题。把日志存入 HDFS 由 `fs.defaultFS` 或显式 URI 决定，把 MapReduce 分给谁执行由 `mapreduce.framework.name` 决定。比较两次 MapReduce 的 `actual.tsv`，其中的路由与计数应完全一致。单节点让这些进程共用一台机器，适合追踪接口；多主机的网络开销与机架故障需要在相应拓扑上测量。[单节点官方指南](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/SingleCluster.html) · [MapReduce 实验](03-mapreduce.md)

## 3. 启动后证明服务可以接活

```bash
bash labs/cluster.sh start
jps -l
hdfs dfsadmin -report -live
yarn node -list
curl -fsS http://127.0.0.1:19888/ws/v1/history/info
```

`jps` 可见 NameNode、DataNode、ResourceManager、NodeManager 和 JobHistoryServer。HDFS 报告 1 个在线 DataNode，YARN 显示 1 个 `RUNNING` 节点，History REST 返回版本等 JSON 信息。进程存在只能说明 JVM 活着；后两条注册信息和一次实际读写才能证明数据、计算通路已就绪。[守护进程启动脚本](../labs/cluster.sh) · [JobHistory REST API](https://hadoop.apache.org/docs/r3.5.0/hadoop-mapreduce-client/hadoop-mapreduce-client-hs/HistoryServerRest.html)

| 配置文件 | 本实验中可以观察的改变 |
| --- | --- |
| [core-site.xml](../conf/core-site.xml) | `hdfs getconf -confKey fs.defaultFS` 显示默认 HDFS URI。 |
| [hdfs-site.xml](../conf/hdfs-site.xml) | `hdfs getconf -confKey dfs.replication` 显示 1；第 2 章把单个文件的目标改成 2。 |
| [mapred-site.xml](../conf/mapred-site.xml) | 默认框架是 `yarn`；本地作业显式设为 `local`，从日志核对 Job ID。 |
| [yarn-site.xml](../conf/yarn-site.xml) | NodeManager 提供 4096 MiB、4 vcores 并启动 shuffle 服务；第 4 章从 RM REST 获取资源总量。 |

脚本直接在一台机器启动各进程，省去了配置 SSH 的步骤。首次启动只格式化全新的实验 NameNode 目录。停止后重新启动会继续使用同一份元数据和块。实验的 simple 身份模式适用于隔离的本机环境；生产集群的身份认证和服务间授权见官方安全模式指南。[Single Node Setup](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/SingleCluster.html) · [Secure Mode](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/SecureMode.html)

```bash
bash labs/cluster.sh stop    # 完成依赖集群的章节后执行
```

**自测。** 正在排查“文件不存在”时，先查 `hdfs getconf -confKey fs.defaultFS`，再列出报告中的完整 URI。排查“进程在，但 Map 一直没启动”时，查 `yarn node -list` 和应用报告；第 4 章用同一个 application ID 串起这些证据。
