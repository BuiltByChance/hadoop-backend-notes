# YARN：从一次提交追到执行它的容器

假设后端提供了一个异步日志统计接口。客户端收到作业编号后，怎样回答“有没有开始跑”“在哪个节点跑”“这份结果能不能交给下游”？本章用同一个 WordCount 程序做两次实验。第一次给它两行请求方法，第二次给它一个扩展名与内容不符的文件。

从仓库根目录执行以下命令。先按首页启动单节点 HDFS、ResourceManager（RM）、NodeManager（NM）和 JobHistory Server，并加载实验环境。脚本还会使用 Bash、curl 和 Python 3 标准库。每次运行都分配新的应用标签、HDFS 路径和本地证据目录。[实验脚本](../labs/yarn.sh)

```bash
bash labs/yarn.sh
bash labs/yarn.sh failure
```

## 1. 把四个角色落到一次请求上

| 角色 | 谁找它、它做什么 | 在实验里查哪里 |
| --- | --- | --- |
| ResourceManager | 客户端提交应用。RM 接收提交，为该应用启动 AM，其调度器按队列和可用资源分配容器。 | `app.json` 里的应用 ID 和队列，`metrics.json` 里的集群资源 |
| NodeManager | 每个工作节点的守护进程向 RM 报告资源，在本机启动、监控和回收容器。 | `yarn node -list` 输出中的节点 ID，在 `attempts.json` 中找同名节点 |
| ApplicationMaster（AM） | MapReduce 为本次应用启动 MRAppMaster。它向 RM 申请资源，联系 NM 启动任务，跟踪任务和重试。 | `attempts.json` 的每条记录代表一次 AM 尝试，其中 `containerId` 属于该 AM |
| Container | YARN 把一定数量的资源分配到一个具体节点。AM 和普通任务都可以在容器中运行。 | `container_…` 标识一次分配，`nodeId` 标识承载它的节点 |

HDFS 的 DataNode 保存输入块和最终输出块。即使它和 NM 位于同一台机器，作业执行与数据存储仍是两套职责。启动本章正常实验后，脚本会同时打印 `yarn node -list` 和 `AM attempt=… node=… container=…`，可以用节点 ID 将两份输出对起来。[Apache YARN 架构](https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-site/YARN.html)

## 2. 分清排队、运行和成功

正常实验把文本 `GET POST\nGET\n` 上传到新 HDFS 目录，再用官方示例 JAR 提交一个 map、一个 reduce 的小作业。脚本显式指定 `mapreduce.framework.name=yarn` 并关闭小作业在 AM 内直接执行的优化。下面三个时刻分别适合向业务侧报“已提交”“处理中”和“可取结果”。

1. 客户端提交配置、切片等信息。RM 给应用分配 `application_…` 标识。`ACCEPTED` 表示应用已被接收，可能还在等 AM 容器或注册。
2. AM 注册后进入 `RUNNING`，它继续为 map 和 reduce 请求资源。此时作业可能仍在等待任务容器。脚本首行输出唯一应用标签，可在第二个终端执行下方命令观察。
3. RM 的 `state` 描述生命周期，`finalStatus` 描述最终结果。成功案例断言 `SUCCEEDED`、HDFS 的 `_SUCCESS` 和实际数据 `GET<TAB>2`、`POST<TAB>1`。这样能区分“框架跑完”与“程序算对”。[ResourceManager 应用 REST API](https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-site/ResourceManagerRest.html#Cluster_Applications_API)

```bash
read -rp '粘贴脚本输出的应用标签: ' TAG
API=http://127.0.0.1:8088/ws/v1/cluster
curl -fsS -H 'Accept: application/json' "$API/apps?applicationTags=$TAG" | python3 -m json.tool
```

观察 `state`、`finalStatus` 和 `runningContainers`。短作业可能在两次查询之间跳过整段中间状态。作业结束后，在第一个终端会看到 `PASS yarn success (application_…)`。脚本也保存应用与 AM 尝试的最终快照，可以用下面的命令复核应用、节点和容器之间的关系。

```bash
read -rp '粘贴本次的本地证据目录: ' WORK
python3 -m json.tool "$WORK/attempts.json"
cat "$WORK/result.tsv"
```

## 3. 用队列和资源解释等待

CapacityScheduler 把集群资源按队列层级组织。队列容量表达共享资源的分配目标，队列可在上限与调度规则允许时借用空闲资源。CapacityScheduler 还可以限制并行应用数及 AM 占用的资源。本实验沿用发行包的 DefaultResourceCalculator，调度器按内存比较资源。看到节点上报 4 个 vcore，不能据此断言最多同时运行 4 个容器；如果换成 DominantResourceCalculator，CPU 等维度也会参与比较。[CapacityScheduler 队列与资源计算器](https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-site/CapacityScheduler.html)

本实验给 NM 配置 4096 MiB 和 4 个虚拟核，AM、map、reduce 各申请 1024 MiB。假设只有 AM 和一个 map 正在运行，仅算这两个容器的内存预算为 2048 MiB。YARN 报告的分配内存与操作系统实测进程 RSS 是两个指标。可在第二终端直接查询本机配置与分配，重复执行 `curl` 一行来比较作业开始前、运行中和结束后的快照。

```bash
yarn queue -status default
yarn node -list
curl -fsS -H 'Accept: application/json' http://127.0.0.1:8088/ws/v1/cluster/metrics |
  python3 -c 'import json,sys; m=json.load(sys.stdin)["clusterMetrics"]; print({k:m[k] for k in ("activeNodes","totalMB","allocatedMB","availableMB","totalVirtualCores")})'
```

单节点空载时预期 `activeNodes=1`、`totalMB=4096`，已经分配给作业的内存为零。运行期间 `allocatedMB` 随容器的分配和回收变化。两个命令也应显示正在运行的默认队列以及一台可用节点。若作业长时间处于 `ACCEPTED`，先定位这三项，再读应用的 `diagnostics` 并检查队列的 AM 资源上限、并发上限等约束。[YARN 命令参考](https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-site/YarnCommands.html) · [集群资源指标](https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-site/ResourceManagerRest.html#Cluster_Metrics_API)

## 4. 复现一次能定位到输入的故障

`bash labs/yarn.sh failure` 会写入名为 `requests.gz` 的普通文本。默认 TextInputFormat 根据后缀选择 gzip 解码器，map 在读取第一条记录时就遇到非法压缩头。脚本把 `mapreduce.map.maxattempts` 设为 1，便于在这一个确定会失败的切片上复现。默认配置下，失败的 task attempt 可以由 AM 重试，业务代码中的外部写入要考虑同一逻辑任务可能执行多次。[MapReduce 教程](https://hadoop.apache.org/docs/r3.5.0/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html) · [TextInputFormat 源码](https://github.com/apache/hadoop/blob/rel/release-3.5.0/hadoop-mapreduce-project/hadoop-mapreduce-client/hadoop-mapreduce-client-core/src/main/java/org/apache/hadoop/mapreduce/lib/input/TextInputFormat.java)

先读本次故障实验打印的证据目录，再按应用 ID 调取日志。

```bash
read -rp '粘贴 failure 实验的本地证据目录: ' WORK
APP=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["app"]["id"])' "$WORK/app.json")
yarn application -status "$APP"
grep -Ein 'gzip|zlib|header check|incorrect header|ZipException' "$WORK/client.log" "$WORK/app.json"
yarn logs -applicationId "$APP" > "$WORK/containers.log"
grep -Ein 'gzip|zlib|header check|incorrect header|ZipException' "$WORK/containers.log"
```

应看到提交客户端以非零状态退出、RM 的 `finalStatus=FAILED`、读输入时的解压异常，且输出目录里没有 `_SUCCESS`。只有这些检查通过，实验脚本自身才以 0 退出并打印 `PASS yarn failure`。日志聚合由 NM 在容器或应用退出后完成，最后两行可以在稍后重跑。压缩异常的具体文字取决于 native zlib 和 JDK。把输入写成真正的 gzip，或为普通文本使用 `.txt` 文件名，就能消除这个失败条件；对照执行正常实验验证后一种修复。[YARN 日志命令](https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-site/YarnCommands.html#logs)

## 合上笔记自测

若 NodeManager 进程存在而资源一直为零，可运行 `yarn node -list -all`，再查看 `curl -fsS http://127.0.0.1:8088/ws/v1/cluster/nodes` 的 `healthReport` 字段。节点可能因本地磁盘使用率超过阈值而被标为不健康，`df -h` 可以核对日志和本地工作目录所在卷的使用量。[NodeManager 磁盘健康检查](https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-site/NodeManager.html)

| 问题 | 用实验结果回答 |
| --- | --- |
| 为什么后端的状态表要保存 application ID？ | 同名 WordCount 可以并发提交。用脚本输出的 ID 查询唯一一次应用的队列、状态、诊断和 AM 尝试。 |
| 能从 AM 尝试数推出 map 重试了几次吗？ | 两种尝试的对象不同。`attempts.json` 列 AM 实例，失败 map 的 task attempt 需查 MapReduce 客户端、任务历史或容器日志。 |
| 应用显示结束，后端何时能把结果标为可取？ | 查 `finalStatus`，确认输出提交成功，对必要的业务不变量做核对。本例同时验证 HTTP 方法计数和成功标记。 |
| 读输入时出现解压异常，增加队列容量会怎样？ | map 已获得资源并开始读文件。修复输入内容与格式，换一条新输出路径重跑；队列调度无法修复数据。 |

查看完证据后，可清理本次留下的数据。将脚本打印的两个路径原样输入，分别指向运行生成的本地临时目录和带唯一标签的 HDFS 目录。

```bash
read -rp '本次 HDFS 目录: ' run_hdfs
read -rp '本次本地证据目录: ' run_local
[[ $run_hdfs == "/tmp/hadoop-review-$(id -un)/review-"* ]] && hdfs dfs -rm -r -skipTrash "$run_hdfs"
[[ $run_local =~ ^/tmp/tmp\.[[:alnum:]]+$ ]] && rm -r -- "$run_local"
```
