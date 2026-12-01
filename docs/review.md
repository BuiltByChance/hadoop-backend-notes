# 复习与排障 · 从一个现象找回证据

先说明你预期看到什么，再用“重现”一列检查。所有命令均从仓库根目录运行，HDFS 与 YARN 的题目使用第 1 章的集群。

| 现象或问题 | 第一步查什么 | 重现与判断依据 |
| --- | --- | --- |
| 终端能看到文件，作业却找不到 | 记录输入的完整 URI 和运行用户，查看默认文件系统 | `bash labs/common.sh`。相同路径字符串，在 `file:///` 与 HDFS 下有各自的命名空间。 |
| “目标副本数 2”，为什么仍然只有一份？ | 分开看 NameNode 上的策略和块所在的 DataNode | `bash labs/hdfs.sh`。先看 `stat %r`，再看 `fsck -blocks -locations` 和 `-report -live`。 |
| 一批小日志拖累了作业启动 | 先量文件数、总字节数和实际 map 数 | HDFS 实验用 6 字节比较 3 个文件和 1 个文件；MapReduce 实验的两份小输入产生 2 个 split，再核对计数器。 |
| 日志行数比最终结果大 | 先问结果的计量单位，再跟数据流核对 | `bash labs/mapreduce.sh local`。10 条输入中 2 条无效；8 条有效请求按 4 个路由汇总。 |
| 想求每条路由的错误率，能在 map 端先算百分比吗？ | 思考各个分片的请求量是否相同 | 对照[标准输出](../fixtures/route-stats.expected.tsv)，先分别合并错误数与请求数，再相除。`/orders` 为 1/3。执行关闭 combiner 的命令验证总数。 |
| YARN 已结束，业务批次可以公布了吗？ | 查 `state`、`finalStatus`、应用日志和输出提交标记 | 依次运行 `bash labs/yarn.sh` 与 `bash labs/yarn.sh failure`；前者有正确计数和 `_SUCCESS`，后者可定位到 gzip 解码错误。 |
| 作业重跑报输出目录已存在 | 看旧批次是否完成，核对旧内容与业务批次标识 | MapReduce 本地实验保存 `retry.log` 并断言异常。为新计算选择新的输出目录，以独立步骤发布通过校验的结果。 |
| 上传接口超时，自动重试会覆盖其他请求吗？ | 核对谁拥有批次名、何时发布，以及如何识别冲突 | `bash labs/publish.sh`。两个相同提交均成功返回，改用不同内容会得到退出码 3。 |

## 一次完整的口述练习

从 [node-a.tsv](../fixtures/requests/node-a.tsv) 和 [node-b.tsv](../fixtures/requests/node-b.tsv) 开始，解释 `/orders` 怎样得到 `3 次请求、1 次服务端错误`。按这个顺序给出证据：

1. 两个输入文件怎么成为输入分片？定位 mapper 接到的键和值，指出坏行在哪里进入计数器。
2. 两个 mapper 产生的同一路由如何到达同一个 reducer？说明分区、分区内排序与按键分组各解决哪一步。
3. reducer 如何把两个计数相加？关闭 combiner 再运行，预测哪些指标可能变、哪些结果必须相同。
4. 同一个 JAR 提交给 YARN 后，到哪里看资源、运行状态与输出？把应用 ID、终态、四行结果和计数器对应起来。

[MapReduce 教程](https://hadoop.apache.org/docs/r3.5.0/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html) · [HDFS 架构](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html) · [YARN 架构](https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-site/YARN.html)
