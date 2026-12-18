# GaussDB HCS Connector for Flink CDC 2.3

独立的实验性连接器工程，面向 **HCS GaussDB 透明多写部署**。使用官方
`com.ververica:flink-connector-debezium:2.3.0` 的 `DebeziumSourceFunction`、嵌入式
Debezium 引擎、反序列化接口及 checkpoint/offset 存储，并在底层接入配套 507 JDBC
的 `MultiPrimaryReplicationStream`。不是原 JDBC 连接器仓库中的 `cdc-2.4.x` 模块。

**当前支持增量联调；`initial` 全量＋增量原型因全局读取可见性未确认，首次启动默认关闭。** 真实透明多写实例的消息布局、解码选项、
CMS 切换和节点故障恢复需要在目标 HCS 版本实测。普通 Distributed CN/DN 实例不能替代该验收。

## 版本与构建

- 官方 Flink CDC：2.3.0；目标引擎范围 Flink 1.13–1.16。
- 默认构建：Flink 1.16.3；其他 profile：`flink-1.13`（1.13.6）、`flink-1.14`（1.14.6）、`flink-1.15`（1.15.4）。
- Java 8 字节码，当前构建和测试使用 JDK 11，编译时通过 `--release 8` 限定 Java API。
- 驱动：配套 **507 CloudNative JDK8**，本地 Maven 坐标为 `507.0.0.b071-cloudnative-jdk8`。
  该坐标用于本地构建。源码仓库不存放驱动 JAR，Release 的 fat 包内置配套驱动。
- `2.3` 是 Flink CDC 版本，不是 Flink 引擎版本。

直接使用 Release 包可跳到[选择部署包](#选择部署包)。从源码构建时，先从有权使用的
GaussDB 产品介质取得配套 `gaussdbjdbc.jar`，按以下命令导入本地 Maven 仓库并构建。

```bash
mvn install:install-file -Dfile=/path/to/gaussdbjdbc.jar \
  -DgroupId=com.huaweicloud.gaussdb -DartifactId=gaussdbjdbc \
  -Dversion=507.0.0.b071-cloudnative-jdk8 -Dpackaging=jar -DgeneratePom=true
mvn -Pflink-1.16 clean verify
```

当前验证所用驱动 SHA-256：
`68391de275ff60c4a747d6e0d39df1259439d8fde8bf2c4d2b087790cb6896c2`。
不同配套驱动需重新执行协议测试，不要用 506 驱动替换。

### 选择部署包

从 [GitHub Releases](https://github.com/jarrenL/gaussdb-flink-cdc-2.3/releases) 下载，或在上述构建完成后从 `target/` 选一个。

| 部署包 | 适用环境 | 需要额外部署的驱动 |
| --- | --- | --- |
| `gaussdb-flink-cdc-2.3-0.1.0-SNAPSHOT-fat.jar` | 集群尚未安装 GaussDB JDBC | 无，已内置 507 CloudNative |
| `gaussdb-flink-cdc-2.3-0.1.0-SNAPSHOT-thin.jar` | 集群统一管理 JDBC 驱动 | [`$FLINK_HOME/lib/gaussdbjdbc.jar`](#外置驱动位置) |

两个包都包含官方 CDC 2.3、Debezium、Kafka Connect、Jackson 和重定位的 MVStore。
Flink 引擎及 SLF4J 由运行环境提供。不要同时加载两个包、旧版连接器或重复驱动。
在下载目录可用 `shasum -a 256 -c SHA256SUMS` 校验两个附件。

为兼容旧脚本，本地构建仍生成与 fat 内容相同的 `-all.jar`。无后缀的普通 Maven JAR
只含连接器自身，单独部署时会缺少运行依赖。驱动及其他依赖的许可声明随对应包保留，
见包内的 `META-INF/LICENSE` 和相关 NOTICE 文件。

### 外置驱动位置

使用 **thin 包**时，把另行准备的 **507 CloudNative JDK8** 驱动放到
`$FLINK_HOME/lib/gaussdbjdbc.jar`。例如 Flink 安装在 `/opt/flink` 时，完整路径为
`/opt/flink/lib/gaussdbjdbc.jar`。**fat 包和旧版命名的 `-all.jar` 已内置驱动，无需另放。**

在 Standalone 集群上，提交客户端、JobManager 和**每个 TaskManager** 使用的 Flink
安装目录都要有这份驱动。共用同一目录时复制一次即可。只导入本地 Maven 仓库或把驱动
放在作业 JAR 旁边，无法让集群自动加载它。

```bash
cp /path/to/gaussdbjdbc.jar "$FLINK_HOME/lib/gaussdbjdbc.jar"
```

- 使用 SQL Client 时，把选定的连接器 JAR 也放进上述各处的 `$FLINK_HOME/lib/`。
- 用 `flink run` 提交内置 `HcsSmokeJob` 时，直接指定连接器 JAR，无需再把它复制到 `lib/`。

更新 `lib/` 后重启相关 JobManager 和 TaskManager，并重新打开已启动的 SQL Client。
详见 [Flink 1.16 类加载说明](https://github.com/apache/flink/blob/release-1.16/docs/content/docs/ops/debugging/debugging_classloading.md)。

按 SQL Client 方式部署 thin 包后，可在各节点执行以下命令检查本机驱动，无需连接数据库。

```bash
java -cp "$FLINK_HOME/lib/*" \
  com.ververica.cdc.connectors.gaussdb.examples.HcsConnectionDiagnostics --driver-only
```

确认输出包含 `driver.codeSource.file=gaussdbjdbc.jar`，并核对 `driver.codeSource.sha256`
与上文的驱动校验值一致。

提交或恢复作业后，在 TaskManager 的 INFO 日志搜索 `HCS source starting`。使用原版
Release 包时，`walJarSha256` 和 `deserializerJarSha256` 都应与本次所选连接器 JAR 在
`SHA256SUMS` 中的值一致。无法读取类所在文件时显示 `unavailable`。

## 接入前提

1. 确认实例运行的是 HCS **透明多写**形态，并使用与其配套的 507 驱动。
2. 准备 CMS 入口、租户认证信息、租户数据库名称和数据库账号。
3. 由管理员按目标版本文档开启逻辑复制。`incremental` 模式须预建专用复制槽；
   `initial` 模式可在首次启动时创建缺失的专用槽，恢复时绝不补建丢失的槽。
   连接器不删槽、不修改 HBA 或数据库参数。
   新实例的具体操作记录见[透明多写实例接入前置条件](docs/HCS_INSTANCE_PREREQUISITES.md)。
4. Flink TaskManager 必须能访问配置的 CMS 入口及 CMS 返回的租户节点地址。
5. 源并行度设为 1，开启 checkpoint。初次启动从复制槽可用位置读取，不能把它当成“仅采集启动后数据”。

`scan.startup.mode=initial` 新增有界的首次全量与源端日志合并，首次全量默认在连接数据库和
建槽之前拒绝启动。只允许隔离实验显式设置 `scan.snapshot.allow-unverified-consistency=true`；
该选项不等待或验证全局可见性，不能用于宣称同步正确。原型同时要求专用信号表、
有主键的普通表及源并行度 1。实现、信号表建表 SQL、资源限制与验收条件见
[透明多写在线全量开发说明](docs/HCS_CDC23_INITIAL_SNAPSHOT.md)。默认仍为 `incremental`。
若允许停写维护窗口，
客户可先用普通 JDBC 完成全量，并在**恢复写入之前**创建专用复制槽，再用本连接器
持续采集增量。具体交接顺序、在线方案的边界及只读内网探针见
[HCS 首次全量与增量衔接](docs/HCS_INITIAL_SNAPSHOT_HANDOFF.md)。
通用 Source 与 DRS 迁移模型的区别、去掉信号表的候选路线，以及新增的只读跨会话快照导入探针，
见[Source 方案与快照探针](docs/HCS_GENERIC_SOURCE_STRATEGY.md)。
结合 DRS 的日志保留/进度管理与通用 Source 重叠合并的当前实现、丢失/重复风险及落盘限制，
见[组合方案与落盘合并](docs/HCS_HYBRID_SNAPSHOT.md)。落盘不提供新的读取一致性保证，
也不等于已经实现分块 checkpoint。
针对内网在等待 LOW 时出现的 `Socket is closed`，新增跨快照阶段的复制状态反馈、
关闭流报错和阶段/SQLSTATE 诊断，见[LOW 等待断流分析](docs/HCS_LOW_SIGNAL_SOCKET_FAILURE.md)。
该补丁修正已确认的保活与错误处理缺口，尚未确认该次真机断流的最初关闭原因。
普通 SQL 会话在最后一次 SQL 操作后主动释放：initial 在表定义复核和信号清理后、发布前
关闭；纯增量及 checkpoint 恢复在启动检查后关闭。持续读流、复制状态和 ACK 只用专用
native COPY 连接，见[SQL 会话生命周期与 TLS 中断核查](docs/HCS_SQL_SESSION_LIFECYCLE.md)。
若要在隔离测试 PDB 中验证在线快照与三段位点的边界，可运行
[快照衔接集成实验](docs/HCS_SNAPSHOT_HANDOFF_VERIFICATION.md)。
本实现要求服务端提供按事务排列的 BEGIN、非批量 JSON DML、COMMIT；未知消息或重叠事务使任务失败，
由 Flink 按 checkpoint 恢复，不会回退到 SQL 解码。

## Flink SQL

完整样例见 [`examples/hcs.sql`](examples/hcs.sql)。核心配置：

```sql
CREATE TABLE hcs_changes (event STRING) WITH (
  'connector' = 'gaussdb-cdc',
  'hcs.cms-endpoints' = 'cms-a.example.com:8000,cms-b.example.com:8001',
  'database' = 'your_pdb',
  'username' = 'your_database_user',
  'password' = 'replace_locally',
  'hcs.tenant-name' = 'your_tenant',
  'hcs.tenant-password' = 'replace_locally',
  'slot.name' = 'your_precreated_dedicated_slot',
  'schema-name' = 'public',
  'table-name' = 'cdc_probe',
  'scan.startup.mode' = 'incremental',
  'output.format' = 'json',
  'sslmode' = 'require'
);
```

`hcs.cms-endpoints` 可填一个或多个入口，每项显式写端口，逗号分隔；支持域名、IPv4、
`[IPv6]:port` 和不同端口。这里填写 CMS 入口，不填写普通 CN 的 HA 复制端口。
节点选择及租户节点发现由原厂驱动完成。不需要为每个 CMS 建一个 Flink Source。
透明多写通过 `gs_logical_replication_slot` 检查槽，槽 active/plugin 元数据仍从
`pg_get_replication_slots()` 获取；恢复预检查使用 `gs_logical_replication_slot_stream` 的
三段 restart 边界。复制流使用
`com.huawei.gaussdb.jdbc.Driver` / `jdbc:gaussdb://` 建立独立复制连接。
复制连接配置 `allowConnThreadPool=false`、`replication=database`、
`preferQueryMode=simple` 和 `assumeMinServerVersion=9.4`，由其 `getReplicationAPI()`
启动多写逻辑流。新实例已单独实测这套 GaussDB JDBC 连接参数：返回
`TenantConnection`，`start()` 返回 `MultiPrimaryReplicationStream`，`readPending()`
读到了 BEGIN、JSON INSERT/UPDATE/DELETE、COMMIT 和三段位点。
该测试尚未运行本 Flink 连接器；checkpoint ACK 和故障恢复仍待真机联调。
参见[驱动证据、诊断入口及内网追问](docs/HCS_START_REPLICATION_9049.md)。
CMS 端口按实际部署填写，例如内网部署使用的 `13003`；示例端口不是固定要求。

507.1 开发指南的逻辑解码选项说明确认：显式 `decode-style=j` 会覆盖槽插件的默认格式，
因此 `parallel_binary_decoding` 槽名本身不代表本连接一定收到二进制数据；
`sending-batch` 未设置时默认 `0`（逐条发送）。透明多写章节及官方 JDBC 示例
均未要求设置 `output-order`；新实例也已在未设置它时成功读取增量。因此 HCS
连接器不查询 `confirm_csn`，也不发送 `output-order`。上述解码选项在完整
Flink 任务中的行为仍需真机验证。

`schema-name` 和 `table-name` 按 Java 正则整串匹配。多表 JSON 输出中包含 `source.schema/table`。
`output.format=json` 使用官方 `JsonDebeziumDeserializationSchema`，输出一列 STRING；
`output.format=row`（默认）使用官方 `RowDataDebeziumDeserializeSchema`，输出 INSERT、UPDATE_BEFORE、
UPDATE_AFTER、DELETE。行模式要求 WAL 包含声明字段的完整前后镜像；缺失字段报错，不补造 NULL。
请与管理员确认 REPLICA IDENTITY FULL 及解码配置；异构表采集优先使用 JSON 模式。
JSON 模式下，UPDATE/DELETE 的 `before` 只包含 WAL 实际提供的旧列；若插件只返回主键，
非主键旧值会缺席，不会被填成 NULL。协议明确返回的 NULL 仍保留为 NULL，连接器不会
另查当前表去猜测历史值。HCS 复制报文会严格按 UTF-8 解码，遇到非法字节直接报错。
WAL JSON 使用 Jackson 按字段解码，逗号、双引号、反斜杠和换行按原值传递。
对插件用 SQL 单引号包裹的值，内部成对的单引号只还原一次，例如 `'O''Brien'` 还原为
`O'Brien`。JDBC 全量值不做此转换。
旧包可能产生静默错列或转义失真。若旧任务在含逗号的记录上反复失败，请保留原槽及
checkpoint，见[特殊字符复测、升级与历史对账](docs/HCS_WAL_JSON.md)。

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `hcs.cms-endpoints` | 必填 | CMS `host:port` 列表 |
| `database` / `username` / `password` | 必填 | 目标租户中的数据库与账号 |
| `hcs.tenant-name` / `hcs.tenant-password` | 必填 | 租户认证信息，与数据库密码分开 |
| `slot.name` | 必填 | 专用复制槽；增量模式须预建 |
| `table-name` | 必填 | 表名正则 |
| `schema-name` | `public` | Schema 正则 |
| `sslmode` | `require` | 507 JDBC SSL 模式 |
| `scan.startup.mode` | `incremental` | `incremental` 或实验性 `initial` |
| `scan.snapshot.signal-table` | 无 | initial 必填，专用 `schema.table`；连接器在此写入并清理 LOW/HIGH 信号 |
| `scan.snapshot.allow-unverified-consistency` | `false` | 仅隔离实验允许设 true；不提供一致性保证。首次 initial 默认在连接和建槽前失败 |
| `scan.slot.create` | `true` | 仅 initial 首次启动可创建缺失的槽；恢复时缺槽始终失败 |
| `scan.snapshot.storage` | `disk` | `disk` 落盘合并或 `memory` 内存合并；均先合并再输出 |
| `scan.snapshot.spill-dir` | `java.io.tmpdir` | 已存在且可写的临时文件父目录；各 TaskManager 须配置本地路径 |
| `scan.snapshot.disk.cache.mb` | `16` | MVStore 读缓存目标 MiB，不是 JVM/RSS 上限 |
| `scan.snapshot.disk.write-buffer.bytes` | `1048576` | 落盘合并提交的编码字节目标，同时最多每 1000 次修改提交；不是 Flink checkpoint |
| `scan.snapshot.disk.max.row.bytes` | `16777216` | 单行估算/编码大小上限；超限失败 |
| `scan.snapshot.disk.max.bytes` | `10737418240` | 临时合并存储逻辑数据/物理文件配额，默认 10 GiB；提交后检查物理大小，可能短暂超出 |
| `scan.snapshot.max.rows` | `100000` | 仅 memory 模式的全量行数上限 |
| `scan.snapshot.max.bytes` | `67108864` | 仅 memory 模式的估算字节上限，并非 JVM 总内存上限 |
| `scan.snapshot.fetch.size` | `1000` | JDBC 扫描游标 fetch 大小，并非断点分块大小 |
| `scan.snapshot.batch.rows` | `1000` | 合并完成后的全量输出批次行数上限 |
| `scan.snapshot.batch.bytes` | `1048576` | 全量输出每批估算字节目标，单个大行独占一批 |
| `scan.snapshot.timeout.seconds` | `300` | 全量与 LOW/HIGH 边界等待时限；同时作为单条扫描 SQL 超时 |
| `output.format` | `row` | `row` 或 `json` |
| `server-time-zone` | `UTC` | 官方行反序列化器使用的时区 |
| `connect.timeout.seconds` | `15` | JDBC 单次连接超时，不是多入口总超时 |
| `poll.interval.ms` | `100` | 无变更时轮询间隔 |
| `replication.status.interval.ms` | `1000` | 独立复制状态反馈间隔；扫描/输出暂停 WAL 读取时仍运行，不推进 applied/flushed，须小于目标有效发送超时并留余量 |
| `batch.size` | `1000` | 读取目标批量；不会拆开尚未提交的事务 |

## DataStream 和内网验证入口

```java
GaussDBConfig config = new GaussDBConfig(options); // Map<String, String>
env.addSource(new GaussDBSource<>(config, new JsonDebeziumDeserializationSchema()))
    .uid("gaussdb-hcs-cdc23").setParallelism(1).print();
```

下面以 fat 包提交内置测试作业。使用 thin 包时，先按[外置驱动位置](#外置驱动位置)
部署驱动，再把命令中的 `-fat.jar` 换成 `-thin.jar`。

```bash
cp examples/hcs.example.properties /secure/path/hcs.properties
# 在本地编辑连接信息，避免提交真实凭据。
chmod 600 /secure/path/hcs.properties
flink run -c com.ververica.cdc.connectors.gaussdb.examples.HcsSmokeJob \
  target/gaussdb-flink-cdc-2.3-0.1.0-SNAPSHOT-fat.jar /secure/path/hcs.properties
```

该作业并行度为 1，每 10 秒 checkpoint，输出 Debezium JSON。属性文件由提交进程读取。
作业不写数据库业务表，但成功 checkpoint 会推进复制槽；必须使用专用测试槽。
正式恢复测试请在 Flink 配置可靠的 checkpoint 存储，并保留作业 UID，使用 `flink run -s <savepoint>`
恢复。打印输出只用于观察，不能据此认定端到端 exactly-once；下游也必须具备相应语义。

## 框架接入与位点语义

```text
GaussDBSource extends CDC 2.3 DebeziumSourceFunction
  → 官方 Debezium Embedded Engine
  → GaussDBConnector / GaussDBSourceTask
  → 507 TenantConnection / MultiPrimaryReplicationStream
```

底层读取完整提交事务后，构造一个内部批事件。`TransactionDeserializer` 把批事件展开成标准
Debezium 行记录，交给官方反序列化器。官方 fetcher 在同一 checkpoint 锁内输出整批行并更新 offset，
避免“已经记录事务提交位点，但事务内还有行没有输出”。空提交及过滤掉全部业务行的批次也可推进安全位点。

checkpoint 中使用字符串 `gaussdb_position` 保存完整 `CSN,WAL-ID,LSN`，不压成单个 long。
只有官方 CDC 的 checkpoint 完成回调才通过 `SourceTask.commitRecord` 确认服务器位点。
普通位点及其他租户/数据库/槽的状态会被拒绝。旧独立连接器的 checkpoint 与本仓库状态格式不兼容；
不要直接用旧作业 savepoint 启动此版本。

## 测试与验收

```bash
mvn verify
scripts/verify-matrix.sh
```

版本测试记录见 [`VALIDATION.md`](VALIDATION.md)。测试覆盖真实 CDC 2.3 引擎的 checkpoint/恢复、
真实 507 驱动的三段位点及 ACK 报文、事务边界、多 CMS 参数传递、SQL 工厂和官方反序列化。
协议测试使用合成复制报文，框架测试使用受控复制流，没有模拟成“已完成真实 HCS 验收”。

供内网 AI 或产品工程师补充开发依据的文档：
[`透明多写 CDC 开发背景与问题`](docs/HCS_TRANSPARENT_MULTIWRITE_DEVELOPMENT_QUESTIONS.md)。
包含当前实现假设、已反馈的错误，以及协议、位点、恢复和后续扩展需要明确的问题，可独立下载后回答。

内网需继续验证：
- 两个及以上写节点产生 INSERT / UPDATE / DELETE，核对漏数、重复及事务顺序。
- 回滚事务、长事务、空提交、过滤表、较大事务。
- checkpoint 成功后故障恢复，核对源位点和下游最终结果。
- 首个 CMS 不可用、CMS 切换、实际数据节点切换。
- 目标版本的日志格式、数据类型、复制槽保留和权限要求。

## 代码来源

这是非官方 GaussDB 扩展，不属于 Apache Flink CDC 已发布的 GaussDB 官方连接器。
WAL 解析和 507 适配辅助类来自 `jarrenL/gaussdb-flink-connector-jdbc` 的本地实验性适配，
保留 Apache-2.0 许可声明。框架接入代码位于本独立仓库；官方 CDC 2.3 以 Maven 依赖引入，
没有修改其引擎或 checkpoint 实现。

参考：[官方兼容表](https://github.com/apache/flink-cdc#flink-version-compatibility)、
[官方 release-2.3 源码](https://github.com/apache/flink-cdc/tree/release-2.3)。
