# Java 客户端 · 把重试变成可验证的交付

一个定时任务要发布 `requests.tsv`。第一次请求可能已在 HDFS 成功，但客户端因连接中断没收到回复。第二次提交使用同一个批次名时，服务既要识别相同内容，也要识别调用方误用了批次名的情况。

## 实验 · 两个生产者与一次冲突

先启动第 1 章的 HDFS，在仓库根目录运行：

```bash
source labs/env.sh
bash labs/publish.sh
```

实验用两个 JVM 同时提交字节相同的输入 `/orders<TAB>201<LF>`。随后，第三个 JVM 尝试用 `/orders<TAB>500<LF>` 写到同一路径。脚本还会下载最终文件，与第一份输入逐字节比较，核对目录中只剩一个文件。[Java 源码](../examples/java/PublishBatch.java) · [并发实验与断言](../labs/publish.sh)

| 情况 | 客户端如何判定 | 可观察结果 |
| --- | --- | --- |
| 第一次提交 | 暂存文件关闭后，服务端把它改名为最终文件 | 两个竞争者中恰有一个输出 `PUBLISHED`。 |
| 同名同内容 | 改名发现目标已存在，流式计算已有文件的 SHA-256，与本次上传的摘要比较 | 另一个输出 `ALREADY_PUBLISHED`，两次退出码均为 0。 |
| 同名不同内容 | 两个摘要不同 | 输出 `CONFLICT`，退出码为 3，已提交文件仍是 201 那一行。 |

## 为什么把改名作为边界

1. `FileContext.getFileContext(new Configuration())` 加载当前客户端的配置。实验传入 HDFS 绝对路径，并用 `makeQualified` 确认目标文件系统。打开本地输入用 Java NIO，写入 HDFS 用 `FileContext.create`。交换这两类路径会访问不同的磁盘。
2. 每个调用在同一 HDFS 目录建一个唯一的 `.pending-…` 文件。复制时用 `DigestInputStream` 计算摘要，因此内存占用不随文件长度线性增长。消费者按约定只打开最终批次名。
3. 输出流关闭后调用 `rename(staged, target, Options.Rename.NONE)`。在 HDFS 上，目标名称的竞争由这次原子改名决定。先查 `exists` 再写，中间会留出另一写者抢先提交的时间。[FileContext.create 与 rename](https://hadoop.apache.org/docs/r3.5.0/api/org/apache/hadoop/fs/FileContext.html) · [FileSystem 并发语义](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/filesystem/filesystem.html)
4. 只有“最终目标已存在”进入内容比较分支。网络错误、权限错误等 I/O 异常继续向调用方传播，调用方可保留原批次 ID 再试。已提交的批次按约定只读，业务重算应选新版本的批次名。读回最终文件验证重试的代价是一次顺序读取，数据越大代价越高。

**自测。** 如果进程在写完暂存文件后、改名前被强制终止，下游会读到什么？只读最终名称的下游仍看到旧状态，强制终止可能留下未公布的暂存文件。若在改名成功后丢失回复，再次运行相同批次会进入摘要确认分支。实验用并发写覆盖目标竞争，用冲突输入核对错误分支；应用外部数据库的事务与 HDFS 提交之间仍要单独设计一致性。
