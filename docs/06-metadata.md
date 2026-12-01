# NameNode 怎样记住一个刚刚关闭的文件

一个订单导出任务写完了 HDFS 文件，值班同事立刻下载 NameNode 的 fsimage，却在里面查不到它。此时该怎样分辨“检查点较旧”和“写入丢失”？本章沿着一个新文件的事务 ID 查证，再用一次在线 checkpoint 把这些变化合入新镜像。

## 1. 让三份证据指向同一条写入

从仓库根目录启动单节点实验集群，以集群启动用户运行以下命令。它需要读取本机 NameNode 的存储目录、滚动日志并生成一次检查点，请与本仓库的其他管理实验串行执行。[实验脚本](../labs/metadata.sh)

```bash
source labs/env.sh
bash labs/metadata.sh
```

脚本下载写入前的镜像，滚动 edits，写入一个内容为 `order=42\n` 的新文件并读回比对。第二次滚动封存了包含该次写入的日志段。本次运行的路径保存在打印的证据目录中。末尾应看到同一路径先出现 `OP_ADD`，再出现 `OP_CLOSE`，最后是 `file size 9 bytes` 和 `PASS metadata`。中间还可能出现块分配等记录。每次运行都会产生新的文件名和事务号。[HDFS 管理命令](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HDFSCommands.html#dfsadmin)

| 读哪份证据 | 怎样取得 | 应观察到什么 |
| --- | --- | --- |
| 写前的 fsimage | `dfsadmin -fetchImage` 下载已保存的镜像，`oiv -p Delimited` 展开 | `before.tsv` 的 `Path` 列没有这个新路径 |
| 已封存的 edits | 两次 `dfsadmin -rollEdits` 之间完成写入，`oev -p xml` 解码该段副本 | `edits.xml` 中同一路径有创建、关闭记录，各自带唯一且递增的 TXID |
| 合并后的 fsimage | `secondarynamenode -checkpoint force` 运行一次检查点，OIV 展开其本地产物 | `after.tsv` 包含新路径、长度 9、目标副本数等元数据 |

复核时可只打印目标路径的记录，避免在其他作业留下的操作里查找。

```bash
read -rp '粘贴本次证据目录: ' WORK
MARKER=$(cat "$WORK/path")
awk -F '\t' -v p="$MARKER" '$1==p {print FILENAME, $0}' "$WORK/before.tsv" "$WORK/after.tsv"
python3 - "$WORK/edits.xml" "$MARKER" <<'PY'
import sys, xml.etree.ElementTree as ET
for record in ET.parse(sys.argv[1]).iterfind("RECORD"):
    if record.findtext("DATA/PATH") == sys.argv[2]:
        print(record.findtext("DATA/TXID"), record.findtext("OPCODE"))
PY
```

预期只有 `after.tsv` 命中。日志段名 `edits_A-B` 表示该已关闭段的首尾事务号，`edits_inprogress_A` 是仍在追加的段。OEV 读取的是脚本复制到证据目录中的已关闭段，读者可以在同一个文件上反复解码。[Offline Edits Viewer](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsEditsViewer.html) · [Offline Image Viewer](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsImageViewer.html)

## 2. 从事务号推导恢复点

fsimage 是某个事务号对应的命名空间状态。后续新建文件、更名和权限变更等操作继续记入 edits。NameNode 启动时加载可用的检查点，按事务号重放之后的日志，从而恢复文件名、属性及文件与块的对应关系。DataNode 通过块报告告诉 NameNode 当前有哪些块副本。[HDFS 架构](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html) · [NameNode 检查点与日志](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsUserGuide.html#Secondary_NameNode)

实验断言 `旧镜像 txid < OP_ADD txid < OP_CLOSE txid ≤ 新镜像 txid`。假设从旧镜像恢复，日志至少要连续覆盖到 `OP_CLOSE` 才能重建本次文件关闭后的状态；从实验生成的新镜像恢复，这次写入已经反映在其中。一次编辑操作可能涉及多个事务。文件长度、块 ID 等元数据能从镜像和日志取得，实际的九个字节要通过 DataNode 读取。运行下面两条命令，分别核对正文与块的位置。

```bash
hdfs dfs -cat "$MARKER"
hdfs fsck "$MARKER" -files -blocks -locations
```

第一条返回 `order=42`，第二条在这个单节点集群中报告一个块和一个存活副本。恢复一份订单文件需要覆盖目标事务的命名空间元数据，也需要 DataNode 上可读的数据块。上面的 checkpoint 步骤保持 NameNode 在线，下面的实验可以再检查一次重启恢复。[HDFS 架构与块报告](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html)

### 可选实验 · 关闭集群后还能读回检查点之后的写入吗

在上一个实验的同一终端中，`WORK` 和 `MARKER` 分别是该轮证据目录及标记路径。结束其他实验后再做这一节，两条启停命令会短暂停止整套练习服务。

```bash
after_checkpoint="$MARKER.after-checkpoint"
printf 'order=43\n' > "$WORK/later"
hdfs dfs -put "$WORK/later" "$after_checkpoint"
bash labs/cluster.sh stop
bash labs/cluster.sh start
hdfs dfs -cat "$after_checkpoint" > "$WORK/later-after-restart"
cmp "$WORK/later" "$WORK/later-after-restart" && echo '重启后可读，字节相同'
```

这份文件创建于刚才的 checkpoint 之后。重启时沿用已有的 NameNode 与 DataNode 数据目录。读取并比较内容同时检验了两件事：NameNode 恢复了文件名到块的映射，DataNode 仍能提供相应的数据。复盘后可用 `hdfs dfs -rm "$after_checkpoint" "$MARKER"` 删除这两份实验文件。只运行前一节时，清理 `"$MARKER"` 即可。

## 3. 哪个机制解决哪种故障

| 遇到的问题 | 机制与可以复核的现象 |
| --- | --- |
| 某块所在的磁盘失效 | 块副本为同一份数据提供多个物理副本。上面的 `fsck` 可以查存活数。本实验的单节点只有一个存活副本，第 2 章还演示了目标副本数与实际副本数的差异。[块与副本实验](02-hdfs.md) |
| 业务误覆盖目录中的文件 | HDFS 快照保留指定目录在某时刻的只读视图，共享未变化的数据块。执行 `bash labs/hdfs.sh`，其中的快照实验从 `.snapshot` 读出覆盖前的内容并逐字节校验。[HDFS 快照](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsSnapshots.html) |
| 元数据日志很长，恢复要重放大量事务 | checkpoint 将一个已有镜像和后续 edits 合并，缩短此后需重放的日志范围。本例的 `secondarynamenode -checkpoint force` 完成后退出，`after.tsv` 里已有本次文件；随后客户端还能通过原 NameNode 读取文件。[SecondaryNameNode](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsUserGuide.html#Secondary_NameNode) |
| 在线提供服务的 NameNode 故障 | 在 QJM 型 HA 中，Active 向多数 JournalNode 写入 edits，Standby 持续跟进这些编辑并承担 checkpoint。自动故障转移还涉及 ZooKeeper、ZKFC 和旧 Active 的隔离。下面两条命令用于识别本实验的实际拓扑，切换验证需要专门配置的 HA 集群。[HDFS HA 与 QJM](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html) |

```bash
hdfs getconf -nnRpcAddresses
jps -l
```

这个单节点环境有一个 NameNode RPC 地址。检查点命令退出后，进程列表里仍有 NameNode 和 DataNode，既没有持续运行的 SecondaryNameNode，也没有 Standby、JournalNode 或 ZKFC。由这个拓扑可以判断，NameNode 停止后，当前集群里没有能自动接管客户端请求的备用 NameNode。

## 合上笔记自测

1. 刚写的文件在 HDFS 能读，为什么下载镜像却查不到？比较 `before.tsv` 与 `edits.xml`，说明“已关闭的写入”和“已纳入检查点”之间的时间差。
2. 运维只执行 `-rollEdits` 后，能少重放哪些事务？滚动划分日志段，已有事务仍需重放到所选恢复点。比较两次滚动的段号和 checkpoint 前后的镜像事务号。
3. 如果已经能用 OIV 展开新镜像，能否据此判断数据块健康？用 `fsck` 的块与位置报告、`-cat` 的内容结果分别回答物理副本和实际读取的问题。
