# Fluss 与 HBase 第一波性能测试

按 I01 → B04 → P01 → U01 → M01 → M02 顺序执行，每端复用一张表。每端默认 32 个线程，Fluss 每个线程独享一个连接。I01、U01 按行数完成，M01、M02 按请求数完成，B04、P01 默认各预热 2 分钟、正式提交 10 分钟。

仅验证代码时可按 [README](../README.md) 运行离线测试。下文的 `check` 和正式测试都会连接集群并写入数据。

## 六个场景的定义

每行是一条用户事件，主键为 `(uid, seq)`。默认每个用户有 1,000 条事件，`seq` 从 0 到 999。读请求都取最新的完整行。

| ID | 场景 | 默认请求方式与场景专用设置 | 预期结果 |
|---|---|---|---|
| I01 | 新增 Insert | 从空表开始，按打乱的主键顺序写完全部数据 | 每个键只写一次，`rev=0`，比较总耗时和成功写入行/秒 |
| B04 | 持续批量点查 BatchGet | 每个请求随机抽取 500 个不同主键，Fluss 逐键异步提交，HBase 原生批量 Get | 逐键匹配，全部命中 |
| P01 | 前缀扫描 Prefix Scan | 随机选一个用户，Fluss 按单个 `uid` 异步提交前缀 Lookup，由客户端自动合批，HBase 按 RowKey 前缀扫描 | 交付 1,000 行，无遗漏、无重复 |
| U01 | 更新 Update | 将全部已有主键打乱，每个键更新一次，整行覆盖并修改 `rev` 和 `payload` | 总行数不变，每行均为更新后的版本 |
| M01 | 读多写少 | 95% 点查 + 5% 更新 | 默认正式读 9,500 万个键，确认更新 500 万次 |
| M02 | 读写均衡 | 50% 点查 + 50% 更新 | 默认正式读 5,000 万个键，确认更新 5,000 万次 |

- **默认写入模式**。装载、I01、U01 和混合负载中，Fluss 异步调用 `UpsertWriter.upsert`，由客户端自动合批，线程收尾时 `flush()` 并等待全部确认。HBase 同步调用 `Table.put`，每行确认后再继续。压测程序不自行攒批。设置 `WRITE_MODE=sync` 或 `WRITE_MODE=async` 可让两端使用相同模式，对照结果单列。
- **I01 和 U01 均不限时**。默认两端各新增 1 亿行，U01 再各更新 1 亿行。任一端确认数不足或发生错误，本轮作废。在 [workloads/events](../workloads/events) 中指定 `recordcount`，本轮的装载、查询和更新都会使用该行数。小表校验单独使用 `check.recordcount`。
- **B04** 两端共用[批量负载](../workloads/B04.properties)，默认每批 500 个键。Fluss 边抽键边提交 Lookup，客户端自动合批，批次之间可以重叠，收尾时等待全部回调。HBase 一次调用 `Table.get(List<Get>)`。
- **P01** 两端共用[前缀扫描负载](../workloads/P01.properties)。Fluss 在预热和正式阶段均沿用与 B04 相同的 Lookup 默认参数，每次提交一个 `uid`。默认的 120 秒和 600 秒分别限定预热和正式阶段的提交时间。每阶段还需等到已提交的全部前缀返回并通过校验。
- **M01、M02 均不限时**。每端每个场景默认预热 100 万次，再正式运行 1 亿次。每 100 个逻辑操作打乱一次，读一个键或更新一行各算一次。Fluss 每次异步提交一个键，合批由客户端完成。读写可同时在途，收尾等全部结果返回。HBase 逐键 Get。更新仍逐条提交，允许重复命中。

### 共享配置

两种启动脚本都将 [workloads/events](../workloads/events) 交给 YCSB 读取。下面的值均可在文件中修改，按 `键=整数` 填写。

| 参数 | 默认值 | 作用 |
|---|---:|---|
| `threadcount` | 32 | 每端的工作线程数，预热、正式运行和小表校验共用 |
| `recordcount` | 100000000 | 每端一张正式表的总行数，所有线程分摊 |
| `rows.per.user` | 1000 | 每个用户的行数，也是 P01 每次查询的行数 |
| `verifypercent` | 1 | 正式读请求的内容抽验百分比 |
| `seed` | 20261216 | 单端和第一轮使用的随机种子，后续每轮加 1 |
| `warmup.seed.offset` | 100 | 预热种子与本轮正式种子的差值 |
| `check.recordcount` | 1000000 | 小表校验每端装载的总行数 |
| `check.operationcount` | 100 | 小表校验执行的 B04 批数，至少等于线程数 |
| `check.verifypercent` | 100 | 小表校验的内容抽验百分比 |

临时调整时，第一波脚本可用 `export THREADS=8 INSERT_ROWS=20000000`，单端脚本可追加 `-threads 8 -p recordcount=20000000`。覆盖值优先于文件。小表校验沿用线程数，忽略 `INSERT_ROWS`。使用完临时设置后可执行 `unset THREADS INSERT_ROWS`。

### 场景定义在哪里

[第一波脚本](../bin/first-wave.sh)按编号加载下面的文件，两端共用。默认值如下，修改后下一次启动就会生效。

| 场景配置 | 主要参数 | 执行方式 |
|---|---|---|
| [I01.properties](../workloads/I01.properties) | `insertstart=0`、`maxexecutiontime=0` | 从头装载打乱后的全部主键 |
| [B04.properties](../workloads/B04.properties) | `lookup.batch.size=500`、`warmup.seconds=120`、`maxexecutiontime=600` | 每批无放回抽样，批大小为 1 到总行数之间的整数 |
| [P01.properties](../workloads/P01.properties) | `warmup.seconds=120`、`maxexecutiontime=600` | 每次读取一个用户的全部事件 |
| [U01.properties](../workloads/U01.properties) | `operationcount=0`、`maxexecutiontime=0` | 全量更新，操作数为 0 或总行数 |
| [M01.properties](../workloads/M01.properties) | `mixed.read.percent=95`、`warmup.operationcount=1000000`、`operationcount=0` | 默认每 100 次操作有 95 次点查和 5 次更新 |
| [M02.properties](../workloads/M02.properties) | `mixed.read.percent=50`、`warmup.operationcount=1000000`、`operationcount=0` | 默认每 100 次操作有 50 次点查和 50 次更新 |

- **共用同一张表**。每用户行数必须为正整数，能整除 `recordcount`，运行混合场景时还要至少等于线程数。表名后缀随之变化，例如设为 200 时为 `_c200`。调整总行数或每用户行数后，使用新表前缀从 I01 重新开始。
- **调整计时**。B04 和 P01 的 `operationcount=0` 表示按时长运行。要按次数运行，将 `maxexecutiontime` 改为 0，并将 `operationcount` 设为正数。B04 的一次操作是一批键，P01 的一次操作是一个用户。预热使用 `warmup.seconds`。
- **调整混合负载**。`mixed.read.percent` 取 0 到 100 的整数，剩余请求为更新。每 100 次按比例打乱，最后不足 100 次时实际比例可能略有偏差。正式请求数 `operationcount=0` 时取 `recordcount`，也可直接填写请求数。预热使用 `warmup.operationcount`。
- **跳过预热**。将相应的 `warmup.seconds` 或 `warmup.operationcount` 设为 0。预热参数按 `键=整数` 格式填写，仅由第一波脚本读取。单端运行使用 `bin/ycsb.sh`，用 `-P workloads/B04.properties` 或 `-p scenario=B04` 选择场景，追加 `-p lookup.batch.size=200` 即可只改变本次运行。

[WorkloadSettings.java](../benchmark-core/src/main/java/benchmark/core/WorkloadSettings.java) 校验参数。[EventWorkload.java](../benchmark-core/src/main/java/benchmark/core/EventWorkload.java) 生成请求并打乱读写顺序，[BatchLookup.java](../benchmark-core/src/main/java/benchmark/core/BatchLookup.java) 负责批内抽样，[Query.java](../benchmark-core/src/main/java/benchmark/core/Query.java) 计算前缀范围和预期结果。

具体数据库调用见 [FlussBinding.java](../benchmark-fluss/src/main/java/benchmark/fluss/FlussBinding.java) 和 [HBaseBinding.java](../benchmark-hbase/src/main/java/benchmark/hbase/HBaseBinding.java)。

## 表结构与数据量

装载时自动建表。默认正式基线含 10 万用户 × 1,000 行，每行 1,024 B，共 1 亿行，逻辑大小约 102.4 GB。

- **Fluss** 建非分区主键表，所有列均为 `NOT NULL`，主键为 `(uid, seq)`。仅按 `uid` 哈希分为 **90 个 Bucket**，同一用户的事件落在同一个桶内。[建表配置](../conf/fluss.properties)指定 `table.changelog.image=WAL`，日志和 KV 格式均为 `COMPACTED`。
- **HBase** 建单列族 `f`。RowKey 由 8 字节 `uid` 和 4 字节 `seq` 按大端序拼接。沿用户编号均匀设置 89 个切分点，每个切分点取对应用户的第一行 `(uid, 0)`，初始划分为 **90 个 Region**。

| 字段 | Fluss 列类型 | HBase 存储位置 | 长度 | 用途 |
|---|---|---|---:|---|
| `uid` | `BIGINT` | RowKey 前 8 字节 | 8 B | 用户编号，也是前缀查询的键 |
| `seq` | `INT` | RowKey 后 4 字节 | 4 B | 用户内事件序号，决定扫描顺序 |
| `status` | `INT` | `f:status` | 4 B | 事件状态 |
| `score` | `INT` | `f:score` | 4 B | 事件分值 |
| `rev` | `BIGINT` | `f:rev` | 8 B | 初始为 0，更新时写入新的操作编号 |
| `payload` | `BYTES` | `f:payload` | 996 B | 由主键和版本号生成的伪随机内容 |

下表以默认参数的第一轮为例。第二、三轮将正式表名中的 `r1` 换为 `r2`、`r3`。

| 场景 | Fluss 表 | HBase 表 | 测试前的表状态 |
|---|---|---|---|
| 小表校验 | `benchmark.wave1_check_c1000` | `wave1_check_c1000` | 先装载 100 万行，再校验 B04 |
| I01 | `benchmark.wave1_r1_c1000` | `wave1_r1_c1000` | 新建空表，写满后作为本轮基线 |
| B04、P01 | `benchmark.wave1_r1_c1000` | `wave1_r1_c1000` | 共用完整的 1 亿行基线 |
| U01 | `benchmark.wave1_r1_c1000` | `wave1_r1_c1000` | 全部只读测试结束后更新原表 |
| M01、M02 | `benchmark.wave1_r1_c1000` | `wave1_r1_c1000` | M01 接着 U01 运行，M02 接着 M01 运行，保留预热写入 |

## 执行步骤

在独立压测机上用 JDK 17 和 Maven 3.9 构建项目。在 `conf/fluss.local.properties` 填入 `bootstrap.servers`，在 `conf/hbase.local.properties` 填入 `hbase.zookeeper.quorum`。在项目根目录执行以下命令。

**先做一次小表校验。** [第一波脚本](../bin/first-wave.sh)会依次访问两套集群。默认在小表上校验 100 批 B04 的全部结果，共 50,000 次键查询。

```bash
mvn clean verify
bash bin/first-wave.sh check
```

**第一轮测新增，同时准备基线。** I01 成功后，核对两端的 `[INSERT-ACK], Operations` 都等于目标行数，确认数据可见。后续查询和更新直接使用该表，无需再次执行 `baseline`。如果自定义表前缀，后续命令也要传入同一前缀。

```bash
bash bin/first-wave.sh I01 1
```

**先测只读，再测更新。** 只读负载默认先预热 2 分钟，再独立测量 10 分钟。U01 跳过预热，在原表上完整更新一遍。核对两端的 `[UPDATE-ACK], Operations` 都等于 I01 写入的行数。

```bash
for id in B04 P01 U01; do
  bash bin/first-wave.sh "$id" 1 || break
done
```

**最后依次测 M01、M02。** 使用 U01 更新后的表。预热和正式测量分两个进程，分别等待所有写入确认。预热请求不计入正式结果，写入的数据保留在表中。

正式请求数默认与本轮行数一致。可用 `MIXED_OPS` 临时覆盖配置文件的正式请求数，用 `MIXED_WARMUP_OPS` 临时覆盖预热请求数，设为 0 跳过预热。例如 `MIXED_WARMUP_OPS=100000 MIXED_OPS=20000000 bash bin/first-wave.sh M01 1`。

| 读多写少 | 读写均衡 |
|---|---|
| `bash bin/first-wave.sh M01 1` | `bash bin/first-wave.sh M02 1` |

如需单独比较某个混合场景，也可以在新表上重新装载。以 M01 为例，执行 `bash bin/first-wave.sh baseline 1 wave1_r1_m01`，确认数据可见后执行 `bash bin/first-wave.sh M01 1 wave1_r1_m01`。脚本默认追加 `_c1000`。记录初始状态，并将结果与连续运行的结果分开报告。

需要重复测量时，可将命令中的轮次 `1` 改为 `2`、`3`，从 I01 开始重复。脚本按轮次选择表名和随机种子，两端同轮使用同一组参数。

## 验收结果

- **验收每轮**。查看 `outputs/runs/` 下的日志，核对退出码、`[BENCHMARK-DONE]`、`RunTime(ms)` 和 `Return=OK`。定时测试提前结束、基线不完整、请求失败或校验出错的轮次作废。
- **比较吞吐和 P99**。读取 `[OVERALL]` 的 ops/s 和各操作的 P99（微秒除以 1,000 得毫秒）。单轮直接报告实测值，重复三轮时另报中位数。混合场景另报各操作占比。
- **写入统计**。默认日志中 Fluss 为 `[WRITE] mode=async`，HBase 为 `[WRITE] mode=sync`。分别核对 `submitted` 和 `confirmed` 相等。Fluss 的 `INSERT`、`UPDATE` 记录提交耗时，HBase 还包含等待确认的时间。比较确认延迟和吞吐时，使用 `INSERT-ACK`、`UPDATE-ACK` 下的 P99 和 `Throughput(rows/sec)`。吞吐按成功确认行数除以含收尾的 YCSB 实际秒数计算。
- **核对混合请求数**。每阶段核对 `[MIXED]` 的 `reads + updates = completed = expected`，分别按成功读键数与确认更新数计。Fluss 的 `READ` 记录单键提交，`READ-ACK` 记录单键完成。两者的 `Operations` 都应等于 `reads`，用 `READ-ACK` 的 P99 对比 HBase 同步 `READ` 的 P99。
- **比较批量点查**。B04 用 `[BATCH-READ]` 核对 `keys = batches × size`，键/秒等于成功批/秒乘以配置的 `lookup.batch.size`。Fluss 的 `READ-ACK` 记录单键延迟，`BATCH-ACK` 记录整批完成延迟。用后者与 HBase 的 `READ` 对比整批 P99。
- **比较前缀查询**。P01 每次读取一个用户的全部事件。Fluss 连续提交，收尾时等待所有回调。`SCAN` 只计提交，`SCAN-ACK` 计整次完成，后者与 HBase 的 `SCAN` 对比 P99。核对 Fluss 提交数与完成数相等，并汇总两端各自的 `[SCAN-ROWS]`，实收和交付行数都应等于成功请求数乘以 `rows.per.user`。
- **记录运行环境**。核对两端实际副本数和写入持久化方式，在报告中注明差异。每 5 秒采集 CPU、内存、磁盘 I/O 和网络流量。
