# HDFS · 一份访问日志从写入到恢复

接口服务把当天的访问日志交给离线作业。生产方需要知道何时可以公布文件，消费方要确认读到的版本，值班同事还要判断数据有没有足够的副本。沿着这条路径，可以把 HDFS 的命名空间、块、副本、权限和快照连起来。

**运行方式。** 在仓库根目录、已启动单节点 HDFS 的 Linux Bash 中执行 `bash labs/hdfs.sh`。脚本生成全部输入，逐项核对结果，退出时清理本次创建的目录和快照。要求一个在线 DataNode，当前用户为启动 NameNode 的用户。[完整实验脚本](../labs/hdfs.sh)

下面也可以手工操作。在**同一个 Bash 会话**中依次执行各节命令，最后执行清理。先准备一次性目录，`work` 在本机，`run` 在 HDFS。

```bash
work=$(mktemp -d /tmp/hadoop-review-hdfs.XXXXXXXX)
run="/tmp/${work##*/}"
file="$run/access.log"
hdfs getconf -confKey fs.defaultFS     # 本仓库为 hdfs://127.0.0.1:9000
hdfs dfsadmin -report -live            # 找到 Live datanodes (1)
hdfs dfsadmin -safemode get            # Safe mode is OFF
hdfs dfs -mkdir -p /tmp
hdfs dfs -mkdir "$run"
```

## 1. 写完一份日志，再让下游发现它

NameNode 保存目录、权限、文件到块的映射，并根据 DataNode 的报告维护各块的位置。写入时，客户端向 NameNode 请求创建文件和分配块，再把数据发送到 DataNode。多副本写入时，第一个 DataNode 继续向下一个传输，确认沿管道返回。读取时，客户端向 NameNode 查询位置，从可用的 DataNode 读取块并校验数据。这解释了为什么目录可见时，客户端仍可能因连不到 DataNode 而下载失败。[HDFS Architecture](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html)

```bash
printf 'GET /orders 200\n' > "$work/access.log"
hdfs dfs -put "$work/access.log" "$run/access.pending"
hdfs dfs -ls "$run"                  # 此时可见 access.pending
hdfs dfs -mv "$run/access.pending" "$file"
hdfs dfs -ls "$run"                  # 现在可见 access.log
hdfs dfs -get "$file" "$work/download.log"
cmp "$work/access.log" "$work/download.log" && echo '内容相同'
```

HDFS 适合持续写入、关闭后由多个任务顺序扫描的大文件。服务端可以给每一批数据分配唯一的最终名称，上传成功并关闭文件以后，在同一 HDFS 目录内用一次重命名公布它。消费者只扫描最终名称。这个例子中的目标尚不存在，重命名是一次原子的命名空间操作。如果发布请求超时，重试前应核对最终名称及该批次的数据，避免覆盖前一次已成功的结果。[FileSystem 的 rename 约定](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/filesystem/filesystem.html) · [FileSystem Shell](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/FileSystemShell.html)

## 2. 用一字节看清块边界

写入一个长 2 MiB 加 1 字节的普通副本文件，创建时把首选块大小改为 1 MiB。参数仅影响这条客户端命令。读结果前先预测，最后一个字节将落在哪个块？

```bash
head -c 2097153 /dev/zero > "$work/payload"
payload="$run/payload"
hdfs dfs -Ddfs.blocksize=1048576 -Ddfs.replication=1 -put "$work/payload" "$payload"
hdfs dfs -stat '%b %o %r' "$payload"
hdfs fsck "$payload" -files -blocks -locations
```

`stat` 的三个字段应为 `2097153 1048576 1`，依次表示逻辑长度、首选块大小、目标副本数。`fsck` 会列出三条块记录，`len` 依次为 `1048576`、`1048576`、`1`，每条都有 `Live_repl=1` 和存储位置。块 ID、主机名、端口依环境变化。尾块只保存一个有效字节。1 MiB 方便用小输入观察边界，Hadoop 3.5.0 的默认块大小为 128 MiB。[HDFS Commands](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HDFSCommands.html) · [HDFS 默认配置](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml)

## 3. 值班时如何判断副本是否补齐

```bash
hdfs dfs -setrep 2 "$payload"
hdfs dfs -stat '%r' "$payload"                         # 2
hdfs fsck "$payload" -files -blocks -locations          # 三个块各自仍为 Live_repl=1
hdfs dfs -setrep 1 "$payload"
```

提高目标副本数后，NameNode 安排异步复制。每个块的不同副本需要放在不同的 DataNode 上。本实验只有一个 DataNode，所以三个块都能读，同时每个块都缺一份目标副本。排查时先用 `-report -live` 看在线节点，再用 `fsck` 看具体块。等待复制完成的 `-setrep -w 2` 在这个环境会一直等待节点条件满足。[FileSystem Shell 的 setrep](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/FileSystemShell.html#setrep) · [HDFS 的副本管理](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html)

## 4. 同样六字节，为什么三个文件的代价更大

```bash
mkdir "$work/shards"
for letter in a b c; do printf '%s\n' "$letter" > "$work/shards/$letter.txt"; done
cat "$work/shards/"*.txt > "$work/all.txt"
hdfs dfs -mkdir "$run/shards" "$run/merged"
hdfs dfs -put "$work/shards/"*.txt "$run/shards/"
hdfs dfs -put "$work/all.txt" "$run/merged/"
hdfs dfs -count "$run/shards" "$run/merged"
```

`-count` 默认输出目录数、文件数、内容字节数、路径。两个目录各自的前三列应为 `1 3 6`、`1 1 6`。每个非空小文件都有自己的文件元数据和至少一个逻辑块。把同一分区中的小日志合批，能减少 NameNode 管理的条目、打开文件的次数。合批间隔则决定了数据多久可供消费。这个实验测量条目数和字节数，运行时间受 JVM 启动和机器负载影响。[HDFS Architecture](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html) · [FileSystem Shell 的 count](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/FileSystemShell.html#count)

## 5. 文件可读时，为何服务账号仍需目录权限

```bash
hdfs dfs -chmod 750 "$run"
hdfs dfs -chmod 640 "$file"
hdfs dfs -stat '%A %u %g %n' "$run" "$file"
```

目录的模式应是 `rwxr-x---`，文件的模式应是 `rw-r-----`。按本例的模式位判断，组成员在各级父目录都有 `x` 时可以按路径访问文件；目录的 `r` 允许列名，文件的 `r` 允许读取字节。删除文件通常取决于父目录的 `w` 和 `x`，带 sticky bit 的目录还有限制。排查 `Permission denied` 时，逐级核对目录的属主、属组和模式，再核对文件。启动 NameNode 的用户是 HDFS 超级用户，因此这里用 `stat` 验证授权配置。生产上的身份认证可结合 Kerberos，再用服务实际身份验证访问结果。[HDFS Permissions Guide](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsPermissionsGuide.html)

## 6. 文件被覆盖后，从快照恢复原版本

```bash
hdfs dfsadmin -allowSnapshot "$run"
hdfs dfs -createSnapshot "$run" before
printf 'POST /orders 201\n' > "$work/new.log"
hdfs dfs -put -f "$work/new.log" "$file"
old="$run/.snapshot/before/access.log"
hdfs dfs -cat "$file"                                    # POST /orders 201
hdfs dfs -cat "$old"                                     # GET /orders 200
hdfs dfs -cp "$old" "$run/recovered.log"
hdfs dfs -get "$run/recovered.log" "$work/recovered.log"
cmp "$work/access.log" "$work/recovered.log" && echo '旧版本恢复成功'
```

管理员允许该目录创建快照后，目录所有者可以创建指定时刻的只读视图。快照记录原文件所引用的块和长度，创建时无需复制所有数据块。副本处理节点失效，快照处理本例中误覆盖造成的逻辑错误。旧块被快照引用期间仍占空间，集群级灾难恢复还需要独立存放的数据副本。[HDFS Snapshots](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsSnapshots.html)

文件快照用于恢复指定版本的用户数据。要观察 NameNode 如何保存目录树并重放后续变更，请接着做 [NameNode 元数据实验](06-metadata.md)。

手工运行各节后，使用本会话原有的 `run` 和 `work` 清理本次数据。

```bash
hdfs dfs -deleteSnapshot "$run" before
hdfs dfsadmin -disallowSnapshot "$run"
hdfs dfs -rm -r -skipTrash "$run"
rm -r -- "$work"
```

## 合上笔记自测

| 问题 | 用实验核对答案 |
| --- | --- |
| 为什么写入时客户端要分别连两类进程？ | 第 1 节中 `-ls` 读取 NameNode 的目录信息，`-get` 还需读取 DataNode 上的数据。 |
| 一个块的目标副本数为 2，文件一定读不出来吗？ | 第 3 节比较目标值和存活值。块仍有一份健康、可访问的副本时可以读取。 |
| 小文件问题是否来自每个文件都占满一个 128 MiB 块？ | 第 2 节检查尾块长度，第 4 节在相同总字节数下比较文件条目数。 |
| 如何证明恢复的是覆盖前的完整内容？ | 第 6 节从快照另存，下载后与保存的原始输入逐字节比较。 |
