# Fluss 与 HBase 的 YCSB 对照测试

使用 YCSB Core 0.17.0 在两套测试集群上按相同顺序执行 6 个场景。每端从空表开始，后续请求复用该表。完整的[场景定义](docs/first-wave.md#六个场景的定义)、[代码入口](docs/first-wave.md#场景定义在哪里)和[验收方法](docs/first-wave.md#验收结果)见第一波测试说明。

| 顺序 | 场景 | 每端默认负载 |
|---|---|---|
| 1 | [I01](workloads/I01.properties) 新增 | 乱序写入 1 亿个唯一主键 |
| 2 | [B04](workloads/B04.properties) 批量点查 | 每批查询 500 个不同主键，正式提交 10 分钟 |
| 3 | [P01](workloads/P01.properties) 前缀扫描 | 每次查一个用户的 1,000 行，正式提交 10 分钟 |
| 4 | [U01](workloads/U01.properties) 全表更新 | 每个已有主键更新一次 |
| 5 | [M01](workloads/M01.properties) 读多写少 | 95% 点查、5% 更新，共 1 亿次 |
| 6 | [M02](workloads/M02.properties) 读写均衡 | 50% 点查、50% 更新，共 1 亿次 |

## 设置线程数和数据量

[workloads/events](workloads/events) 是第一波脚本和单端脚本共用的配置文件。以下是正式测试的默认值。

```properties
threadcount=32
recordcount=100000000
rows.per.user=1000
```

`threadcount` 是每端的工作线程数，`recordcount` 是每张表的总行数，由所有线程分摊。要做小规模测试，可改成 `threadcount=8`、`recordcount=1000000`。总行数应能被 `rows.per.user` 整除。请在 I01 装载前确定数据量，后续场景沿用同一配置。

小表校验 `check` 使用相同线程数，另读 `check.recordcount`、`check.operationcount` 和 `check.verifypercent`，默认写入 100 万行，再校验 100 批 B04 的全部结果。

## 调整场景参数

每个场景在 `workloads/` 下有一份同名配置。首次构建后，修改文件并重新启动脚本即可生效，无需重新编译。两端读取同一份文件。

- 在 [B04.properties](workloads/B04.properties) 中改为 `lookup.batch.size=200`，每批就会抽取 200 个不同主键。批大小不能超过表的总行数。
- 在 [M01.properties](workloads/M01.properties) 中改为 `mixed.read.percent=80`，每 100 次操作将包含 80 次点查和 20 次更新。[M02.properties](workloads/M02.properties) 可以独立修改。读比例取 0 到 100 的整数，更新比例自动补足。
- 每个用户的行数由[共享配置](workloads/events)中的 `rows.per.user=1000` 决定。P01 读取该用户的全部行。改变这个值后，要从 I01 开始重新装载，整轮保持一致。

[第一波脚本](bin/first-wave.sh)按文件配置自动预热。[单端脚本](bin/ycsb.sh)一次只跑一个阶段，用 `-P workloads/M01.properties` 或 `-p scenario=M01` 选择场景。命令行的 `-p` 可以临时覆盖参数。详见[各场景的配置项](docs/first-wave.md#场景定义在哪里)。

## 构建与离线验证

首次使用请准备 JDK 17、Maven 3.9 和 Python 3.8+，并确认 `java`、`mvn`、`python3` 均可用。集群压测脚本需要 Bash 和 Unix 风格的 Java 类路径，适合在 Linux 或 macOS 上运行。

在项目根目录执行 `mvn clean verify` 可编译三个模块并运行 Java 测试。两个 Binding 的 JAR 及各自的 `target/lib/` 会在构建时生成。测试会启动 YCSB Client 并加载测试专用 Binding，无需数据库或本地连接配置。

建议首次运行下面的命令，一次完成构建、Java 测试、[Python 自检](check_cases.py) 和预期键摘要比对。首次构建需要联网下载 Maven 依赖，缓存齐全时可用 `python3 -B scripts/verify.py -o clean`。

```bash
python3 -B scripts/verify.py clean
```

通过后会看到 `BUILD SUCCESS` 和两行 `OK`。如果只想检查查询预期结果，运行 `python3 -B check_cases.py` 即可，只用 Python 标准库。

## 配置集群

以下配置仅用于真实压测。在 `conf/` 中为要测试的数据库新建本地文件，保留仓库中的默认配置。YCSB 会打印命令行，请将凭据写入 Git 已忽略的 `*.local.properties`，不要通过 `-p` 传入。不要提交集群 XML、密钥或原始日志。

| 文件 | 必填项 | 其他配置 |
|---|---|---|
| `conf/fluss.local.properties` | `bootstrap.servers` | `database`、`client.security.*` 等 Fluss 客户端参数 |
| `conf/hbase.local.properties` | `hbase.zookeeper.quorum` | `hbase.*`、`zookeeper.*`，可用 `HBASE_CONF_DIR` 加载集群 XML |

脚本依次加载[共享负载](workloads/events)、对应的 `conf/*.properties`、本地覆盖文件和场景配置。命令行 `-p` 参数优先。一个 YCSB 进程只连接一个集群。

- **Fluss** 的[默认配置](conf/fluss.properties)指定 `fluss.connection.mode=independent`。每个线程独享 `Connection` 和 `Table`，混合负载中同一线程的读写共用该连接。32 线程运行时，日志应各出现 32 次 `[FLUSS-CONNECTION] opened` 和 `[FLUSS-CONNECTION] closed peakWorkers=1`。
- 可用 `-p fluss.connection.mode=shared` 让所有线程共用一个连接。绕过启动脚本且未传入连接模式时，Java Binding 也会使用 `shared`。`shared-read` 仅用于 M01、M02，所有线程共享读连接、独享写连接。
- **HBase** 按需共享一个同步读写连接和一个异步写连接，每个线程独享自己的 `Table` 或 `AsyncBufferedMutator`，最后一个线程释放连接。

## 运行

**先确认目标是专用测试集群，并检查建库、建表、读写权限与可用容量。** 配好两端后，`bash bin/first-wave.sh check` 默认在每端建表、写入 100 万行，再执行 100 批 B04 校验。再次执行请用新的表前缀，例如 `bash bin/first-wave.sh check 1 trial2`。脚本不会自动删除测试表。

### 推荐的单轮对照测试

使用[第一波脚本](bin/first-wave.sh)的第 1 轮参数。每端默认使用 32 个线程，不限速，Fluss 新表使用 WAL + COMPACTED。Fluss 每线程独立连接、异步写入，HBase 同步写入。默认正式种子为 `20261216`，预热种子为 `20261316`。B04 和 P01 使用默认 Lookup 参数，默认预热 120 秒，正式提交 600 秒。运行时间包含等待回调完成的时间。

**按默认配置，以下命令会在每端新建一张表并写入 1 亿行，逻辑数据量约 102.4 GB，另需为副本、日志和快照预留空间。** 先完成上面的小表校验。两端装载完成后，核对各自的 `[WRITE]` 提交数和确认数均等于本轮总行数，并确认数据可见。

```bash
bash bin/first-wave.sh I01 1
```

接着在同一张表上依次执行批量点查、前缀扫描、全表更新和两种混合负载。保留前序操作及预热写入，混合场景默认各预热 100 万次、正式执行 1 亿次。如需临时覆盖默认值，第一波脚本支持 `THREADS` 和 `INSERT_ROWS`，混合负载还支持 `MIXED_WARMUP_OPS` 和 `MIXED_OPS`。同一轮的命令请沿用相同的环境变量。`check` 忽略 `INSERT_ROWS`。

```bash
for id in B04 P01 U01 M01 M02; do
  bash bin/first-wave.sh "$id" 1 || break
done
```

各阶段的文本日志保存在 `outputs/runs/`。报告包含吞吐量、平均延迟、P95、P99 和最大延迟。详见[场景与验收方法](docs/first-wave.md)。

### 单端运行

[单端脚本](bin/ycsb.sh)一次只运行一个阶段。**单端装载默认也会写入 1 亿行。** 下面用 `-p recordcount=1000000` 临时改为 100 万行，线程数沿用 `workloads/events`。需要临时调整线程数时可追加 `-threads 8`。测 HBase 时将两条命令中的 `fluss` 都改为 `hbase2`。使用相同的表前缀、行数、种子和线程数。

```bash
bin/ycsb.sh load fluss -P workloads/I01.properties -p table=trial -p recordcount=1000000 -s
bin/ycsb.sh run fluss -P workloads/B04.properties -p table=trial -p recordcount=1000000 -s
```

I01 使用 `load` 创建新表，默认在表名前缀后加上 `_c1000`。表已存在时会失败。其余五个场景使用 `run`，复用表时保持 `table`、`recordcount` 和 `rows.per.user` 一致。

## Fluss 建表选项

`bin/ycsb.sh load fluss` 和 `bash bin/first-wave.sh` 在新建 Fluss 表时自动读取 [conf/fluss.properties](conf/fluss.properties)，默认使用 WAL + COMPACTED。

```properties
table.changelog.image=WAL
table.log.format=COMPACTED
table.kv.format=COMPACTED
```

本地配置和命令行 `-p` 参数可以覆盖默认值。已有表的格式不会随配置文件改变。要使用新格式，请用新的表前缀重新装载，并核对表元数据。

## 切换写入模式

[单端脚本](bin/ycsb.sh) 和 [第一波脚本](bin/first-wave.sh) 都按数据库选择默认写入模式。[Fluss](conf/fluss.properties) 默认异步，[HBase](conf/hbase.properties) 默认同步。该设置适用于装载、I01、U01 和混合负载中的写入。只读场景不创建写入对象。

| 参数 | Fluss | HBase |
|---|---|---|
| `write.mode=sync` | 每次 Upsert 等待 Future 完成 | 每次调用同步 `Table.put` |
| `write.mode=async` | 连续提交 `UpsertWriter.upsert` | 连续调用 `AsyncBufferedMutator.mutate` |

压测程序每收到一行就调用一次客户端 API，不自行攒批。默认情况下，Fluss 客户端管理缓冲、合批和反压，工作线程只在收尾时调用 `flush()` 并等待全部确认回调。HBase 每次同步调用 `Table.put`，成功返回后才继续。任何写入或收尾错误都会使整轮失败。

单端测试可用 `-p write.mode=sync` 或 `-p write.mode=async` 覆盖默认值。第一波测试如需两端使用相同模式，可显式设置 `WRITE_MODE=sync` 或 `WRITE_MODE=async`。

## 如何读结果

- YCSB 的 `[INSERT]`、`[UPDATE]` 记录 Binding 调用耗时。异步模式下它们表示提交延迟，包含客户端自身的反压时间，`Return=OK` 仅表示提交成功。同步模式还包含等待确认的时间。混合负载的读可能看到更新前的版本。
- `[INSERT-ACK]`、`[UPDATE-ACK]` 由 [WriteTracker](benchmark-core/src/main/java/benchmark/core/WriteTracker.java) 写入 YCSB，记录从调用写入方法到成功确认的耗时，包含客户端合批等待。每条成功写入贡献一个确认样本。比较写入 P99 时用对应的 ACK 指标。
- 默认[文本导出器](benchmark-core/src/main/java/benchmark/core/WriteThroughputExporter.java) 在 ACK 指标下输出 `Throughput(rows/sec)`，等于确认行数 × 1,000 ÷ YCSB 的 `RunTime(ms)`，包含收尾。混合负载中分别按成功返回的读键和已确认的更新行计算。确认样本不会增加 YCSB 的总操作数。核对 `[WRITE]` 中的提交数与确认数一致。
- M01、M02 的 Fluss `[READ]` 记录单键提交耗时，`[READ-ACK]` 记录从调用 Lookup 到收到并解码结果的延迟，包含客户端合批等待。每个键检查命中及主键，按 `verifypercent` 抽验内容。成功时 `READ Operations = READ-ACK Operations = [MIXED] reads`。对比 HBase 的同步 `READ` 延迟时使用 Fluss 的 `READ-ACK`。
- P01 的 Fluss `[SCAN]` 记录提交耗时，`[SCAN-ACK]` 记录从提交到完整前缀解码和校验完成的耗时，与 HBase 同步 `[SCAN]` 对比。每次检查 uid、行数和 seq 唯一性，按 `verifypercent` 抽验内容。成功时 `SCAN Return=OK` 与 `SCAN-ACK Operations` 相等，实收和交付行数均为完成数乘以 `rows.per.user`。
- B04 的 `operationcount` 和 `-target` 按业务批计。Fluss 的 `READ` 记录提交一组键的耗时，`READ-ACK` 记录单键完成延迟，`BATCH-ACK` 记录从首键提交到整组校验完成的延迟。`[BATCH-READ]` 输出成功批数和键数。用 Fluss `BATCH-ACK` 与 HBase 同步 `READ` 对比整批 P99。
- 默认 `verifypercent=1`，约 1% 的读请求在 YCSB 单次操作计时结束后再核对完整结果。联调可设为 100。生成请求和额外校验仍占用整体运行时间。
- 日志位于 `outputs/runs/`。YCSB 的 `[OVERALL]` 报告吞吐，按操作输出延迟，单位为微秒。使用 `-target` 时可对比 `READ` 和 `Intended-READ`。各线程的 `[SCAN-ROWS]` 记录实收行与交付行。需要单独保存 YCSB 报表时可加 `-p exportfile=路径`。
- 以脚本退出码和 YCSB 的 `Return=OK` 数量共同验收。出现 `[BENCHMARK-ERROR]`、操作失败、校验不符或装载不完整时，整轮作废。YCSB 的总运行时间包含工作线程初始化和清理。
