# MapReduce：从两台服务的日志算出每条路由的 5xx 率

接口有 5xx 告警时，分子是这条路由的 5xx 次数，分母是它的请求数。两台服务收到的流量可能相差很多，因此需要汇总两列计数后再相除。本章用同一份 Java 作业在本地和 YARN 上回答这个问题。

## 先在本地得到一份可核对的结果

在 Linux Bash 中进入仓库根目录，设置好 JDK 17 的 `JAVA_HOME`，确保 `hadoop` 在 `PATH`。LocalJobRunner 使用本地文件系统，单进程即可跑通。启动伪分布式集群后，把最后一个参数换成 `yarn`，作业会从 HDFS 读写数据并申请 YARN 容器。[Apache 单节点部署](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/SingleCluster.html)

```bash
bash labs/mapreduce.sh local
# 集群启动后
bash labs/mapreduce.sh yarn
```

两个脚本入口都编译源码、执行作业并比对所有结果。开始时打印 `RUN_DIR=/tmp/hadoop-route-stats.…`。将实际路径赋给当前终端的变量 `R`，以下命令可检查那一次运行；需要 `file://` 输入的实验使用 **local 那一次**的路径。YARN 模式还会打印 `HDFS_DIR` 和 `APPLICATION_ID`，并把应用 ID 保存在 `$R/application-id`。本地日志、JAR、输出分区副本和核对后的 TSV 都保存在 `$R` 内。

```bash
R=/tmp/hadoop-route-stats.XXXXXXXX  # 用实际 RUN_DIR 替换
cat "$R/actual.tsv"
awk -F '\t' '{printf "%-8s %d/%d = %.1f%%\n", $1, $3, $2, 100*$3/$2}' "$R/actual.tsv"
```

| 路由 | 请求数 | 5xx 数 | 5xx 率 |
| --- | ---: | ---: | ---: |
| /cart | 1 | 0 | 0.0% |
| /health | 2 | 1 | 50.0% |
| /orders | 3 | 1 | 33.3% |
| /search | 2 | 1 | 50.0% |

`/cart` 的 404 是有效的请求，仍计入分母。样本已经将路由归一化；若要聚合 `/users/123` 和 `/users/456`，应在采集或清洗环节写入路由模板 `/users/{id}`。[两个输入文件](../fixtures/requests/) · [期望 TSV](../fixtures/route-stats.expected.tsv) · [Java 实现](../examples/java/RouteStats.java) · [实验脚本](../labs/mapreduce.sh)

## 1. 从文件到 map：谁决定并行度，谁决定一条记录

`FileInputFormat` 为输入规划逻辑切片（InputSplit）。每个切片交给一个 map task。对本例的未压缩 TSV，`TextInputFormat` 的 RecordReader 逐行产生 `(文件内字节偏移量, 行文本)`。两份小文件各产生一个切片，共 10 条记录。切片边界可以落在某一行中间，行读取器会处理边界，使完整记录只交付一次。HDFS block 是存储与复制的单位；切片还受格式和作业参数影响。[MapReduce 教程](https://hadoop.apache.org/docs/r3.5.0/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html#Mapper) · [TextInputFormat API](https://hadoop.apache.org/docs/r3.5.0/api/org/apache/hadoop/mapreduce/lib/input/TextInputFormat.html)

```bash
wc -lc fixtures/requests/*.tsv
grep -E '^(SPLITS_READ|MAP_INPUT_RECORDS)=' "$R/job.log"
```

预期 `SPLITS_READ=2`、`MAP_INPUT_RECORDS=10`。第一个是示例在 Mapper.setup 中递增的自定义计数器，第二个来自 Hadoop。把同一份作业的最大切片设成 16 字节，再观察记录是否改变。下面的 `mktemp` 为每次提交创建独立的父目录。

```bash
trial=$(mktemp -d "$R/small-splits.XXXXXX")
hadoop jar "$R/route-stats.jar" RouteStats \
  -Dfs.defaultFS=file:/// -Dmapreduce.framework.name=local \
  -Dmapreduce.input.fileinputformat.split.maxsize=16 \
  "file://$R/input" "file://$trial/output" > "$trial/job.log" 2>&1
grep -E '^(SPLITS_READ|MAP_INPUT_RECORDS)=' "$trial/job.log"
LC_ALL=C sort "$trial/output"/part-r-* | diff -u fixtures/route-stats.expected.tsv -
```

预期切片数大于 2，输入仍为 10 行，最后的 `diff` 为空。增加切片会增加调度和初始化开销。离线服务若每次刷新都产生数千个微小日志文件，即使总体字节数很少，也可能启动大量 map task。

## 2. Map 与计数器：一条坏数据去了哪里

Mapper 接受两列制表符分隔的字段，路由以 `/` 开头，状态码为 100–599 的三位数字。对 `/orders<TAB>500` 输出 `(/orders, (1,1))`；对 `/orders<TAB>204` 输出 `(/orders, (1,0))`。值对象 `Counts` 实现 Hadoop 的 `Writable`，把两个 long 按同样的顺序写入、读出。格式错误的行只递增 `BAD_RECORDS`，不会产生中间记录。[MapReduce 教程的 Mapper 与 Counter](https://hadoop.apache.org/docs/r3.5.0/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html#Mapper) · [Writable API](https://hadoop.apache.org/docs/r3.5.0/api/org/apache/hadoop/io/Writable.html)

```bash
cat fixtures/requests/node-a.tsv fixtures/requests/node-b.tsv
grep -E '^(MAP_INPUT_RECORDS|BAD_RECORDS|MAP_OUTPUT_RECORDS)=' "$R/job.log"
```

找到缺少状态码的 `broken-line` 和状态码为 700 的 `/cart`。应有 `10 = 2 + 8`：读取 10 行，拒收 2 行，产生 8 条中间记录。这里每个有效请求恰好发出一条记录，因此这条等式也可用于检查解析规则的变更。

## 3. Partition、shuffle、sort 和 reduce：跨文件如何汇合

追踪 `/orders`。第一份文件有两条，第二份有一条。默认 HashPartitioner 用中间键的哈希值选择分区，相同键到同一个 reducer。YARN 模式下 reducer 经 shuffle 拉取各 mapper 属于自己分区的数据，同时合并、按键排序并分组；`SumCounts.reduce` 逐组对两个计数分别求和。作业指定两个 reducer，因此默认文本输出产生两个 `part-r-*` 文件。[HashPartitioner API](https://hadoop.apache.org/docs/r3.5.0/api/org/apache/hadoop/mapreduce/lib/partition/HashPartitioner.html) · [Reducer 的三个阶段](https://hadoop.apache.org/docs/r3.5.0/api/org/apache/hadoop/mapreduce/Reducer.html)

```bash
for part in "$R/parts"/part-r-*; do
  echo "$part"
  cat "$part"
  LC_ALL=C sort -c "$part"
done
grep -E '^(REDUCE_INPUT_GROUPS|REDUCE_OUTPUT_RECORDS)=' "$R/job.log"
```

应看到 `/orders  3  1` 只出现一次。每个分区内按路由递增，因为此 reducer 按收到的键顺序各写一行。先拼接分区 0、1 时，`/search` 会出现在 `/orders` 之前；哈希分区无法提供跨文件全局字典序。实验脚本为了比较才对两个结果文件一起排序。四种路由产生 4 组 reducer 输入和 4 行输出。

## 4. Combiner：能在 map 端提前做哪些计算

相同键的 `(请求数, 5xx 数)` 可以逐项相加。相加满足结合律和交换律，结果仍然是相同类型，框架可以执行零次、一次或多次局部合并。两节点分别报告的 `/orders` 错误率为 1/2 和 0/1，直接取平均是 25%；先合并为 `(3,1)` 再相除才得到 33.3%。分区数据量能否下降取决于各 map 内的重复程度。[MapReduce 教程的 Combiner 和 Shuffle 参数](https://hadoop.apache.org/docs/r3.5.0/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html#Mapper)

```bash
ROUTE_STATS_COMBINER=false bash labs/mapreduce.sh local
# S 取本次打印的 RUN_DIR，R 取最初启用 combiner 的那次
S=/tmp/hadoop-route-stats.YYYYYYYY
diff -u "$R/actual.tsv" "$S/actual.tsv"
grep -E '^(COMBINE_INPUT_RECORDS|COMBINE_OUTPUT_RECORDS|REDUCE_INPUT_RECORDS)=' "$S/job.log"
```

预期 `diff` 为空；关闭 combiner 时输入给 combiner 的记录为 0，进入 reducer 的记录为 8。对照 `$R/job.log` 可以观察启用后的中间记录数，它受框架的溢写与合并策略影响。

## 5. 输出目录、重跑与下游消费

默认 FileOutputFormat 在提交时检查目标目录。目录已存在，作业以 `FileAlreadyExistsException` 失败。成功提交输出后，默认 FileOutputCommitter 在结果目录写入 `_SUCCESS`。该标志描述提交状态；数据质量要结合业务计数和输出内容判断。单凭文件存在便消费数据，可能碰上未完成的批次。[FileOutputFormat API](https://hadoop.apache.org/docs/r3.5.0/api/org/apache/hadoop/mapreduce/lib/output/FileOutputFormat.html) · [MapReduce 教程的输出提交](https://hadoop.apache.org/docs/r3.5.0/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html#OutputCommitter)

```bash
# R 取 local 模式的运行目录，脚本已对原路径做过第二次提交
grep 'FileAlreadyExistsException' "$R/retry.log"
ls "$R/output/_SUCCESS"
bash labs/mapreduce.sh local
```

预期能找到异常与成功标志，最后一次运行获得新的 `RUN_DIR` 并输出 `PASS`。同一业务日期需要重算时，可以先写入独立版本目录，校验后再切换下游读取的版本。这个实验的两个运行目录就能用来对比重算前后的四行结果。

## 自测

1. 两台机器分别产出 1 个小文件，是否意味着只有 2 条输入记录？用第 1 节两个计数器分别回答任务数和记录数。
2. 日志集增加一条 `/cart<TAB>503` 时，哪些数会变？手算该行变为 `/cart  2  1`，map 输入与输出各增加 1，reduce 分组数仍为 4。在第 1 节小切片实验前，将样本复制到新目录、追加该行，再把输入 URI 指向副本即可验证。
3. 同一条热门路由占 90% 的请求，多加 reducer 能否把它分散？相同键仍然映射到一个分区。用第 3 节的两个文件确认 `/orders` 的归属，再思考何时可先用 combiner 降低传输量。
4. 作业提交成功后发现报表少算，到哪里区分输入遗漏和解析丢弃？先核对两个输入文件和 `MAP_INPUT_RECORDS`，再核对 `BAD_RECORDS`、`MAP_OUTPUT_RECORDS` 和四行输出。

复盘完一轮实验后，用该轮实际打印的 `RUN_DIR` 清理。YARN 模式的同名目录还保存在 HDFS。下面的检查限定为脚本生成的目录名。

```bash
read -rp '本轮 RUN_DIR: ' R
if [[ $R =~ ^/tmp/hadoop-route-stats\.[[:alnum:]]{8}$ && -d $R ]]; then
  if [[ -f $R/application-id ]]; then hdfs dfs -rm -r -skipTrash "$R"; fi
  rm -r -- "$R"
fi
```
