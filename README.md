# Hadoop 后端开发复习笔记

如果接口服务每天产生一批访问日志，怎样把它完整交给下游？怎样按路由统计请求量和 5xx，又怎样判断一个失败的作业该从哪里重跑？这套笔记沿着日志进入 HDFS、交给 MapReduce、在 YARN 上执行的顺序回答这些问题。

实验固定使用 **Apache Hadoop 3.5.0、JDK 17、Linux Bash**。官方说明该版本服务端需要 Java 17，仓库中的编译器和客户端也统一使用 17。[Apache Hadoop 3.5.0 官方文档](https://hadoop.apache.org/docs/r3.5.0/)

## 按问题复习

| 顺序 | 学完应能回答 | 可复现的证据 |
| --- | --- | --- |
| 01 · [运行模式与配置](docs/01-runtime.md) | 为什么一个绝对路径可能落在本地，也可能落在 HDFS？怎样确认自己连到了哪个集群？ | 用两种 URI 读回同一行，核对配置和注册节点。 |
| 02 · [HDFS 存储](docs/02-hdfs.md) | NameNode 和 DataNode 各负责什么？目标副本数与存活副本数差在哪？如何恢复误覆盖的日志？ | 观察 2 MiB 加 1 字节的三个块，对照副本与小文件数，从快照取回原文件。 |
| 03 · [MapReduce 计算](docs/03-mapreduce.md) | 一条记录怎样进入某个 reducer？为什么可以合并计数？怎样发现丢弃的输入？ | 用两份固定日志跑 Java 作业，对照四行结果、两个分区和任务计数器。 |
| 04 · [YARN 调度与故障诊断](docs/04-yarn.md) | 如何从 application ID 找到队列、AM、容器和失败原因？ | 在相同队列分别提交有效输入和错误压缩文件，核对终态、输出和异常。 |
| 05 · [Java 客户端与幂等交付](docs/05-java-client.md) | 上传超时后再次提交，会重复写、覆盖旧数据，还是安全确认？ | 两个 JVM 并发提交同一批数据，再用不同内容重试，核对退出码及最终字节。 |
| 06 · [NameNode 元数据与恢复](docs/06-metadata.md) | NameNode 重启后怎样找回新文件？checkpoint、副本与快照各自保存什么？ | 在两个 fsimage 之间新增一份标记文件，解码 edits，对照路径、事务号与文件长度。 |

第一次学习可按顺序执行。第二轮可以遮住表格最后一列，先预测证据，再运行对应章节。排障时直接打开[跨章节复习题与定位表](docs/review.md)。

## 从空环境复现

用装有 JDK 17 的 Linux 普通用户执行下面的命令。已克隆仓库时，进入仓库根目录，从 `bash labs/setup.sh` 开始。Windows 用户可以在 WSL2 的 Ubuntu 终端运行相同命令。[环境依赖与数据目录](docs/01-runtime.md) · [GitHub Actions 实跑记录](https://github.com/BuiltByChance/hadoop-backend-notes/actions/workflows/labs.yml)

```bash
git clone https://github.com/BuiltByChance/hadoop-backend-notes.git
cd hadoop-backend-notes
bash labs/setup.sh
source labs/env.sh

bash labs/common.sh
bash labs/mapreduce.sh local
ROUTE_STATS_COMBINER=false bash labs/mapreduce.sh local

bash labs/cluster.sh start
bash labs/hdfs.sh
bash labs/mapreduce.sh yarn
bash labs/yarn.sh
bash labs/yarn.sh failure
bash labs/publish.sh
bash labs/metadata.sh

bash labs/cluster.sh stop
```

MapReduce 的两个模式应得到同一份四行统计，其中 `/orders` 有 3 次请求、1 次 5xx。YARN 的故障实验会让示例作业失败，脚本只有在确认失败原因后才返回成功。HDFS 和 Java 发布实验会清理自己的数据，MapReduce 和 YARN 实验保留本次诊断材料，清理方式见各章。[固定输入](fixtures/requests/) · [标准结果](fixtures/route-stats.expected.tsv) · [自动验证流程](.github/workflows/labs.yml)
