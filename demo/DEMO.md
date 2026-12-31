# Demo：DDL 策略（Java + YAML）+ Flink SQL 入湖，运行在 EKS 上

## 1. 这个原型要解决什么

数据链路是：源库 → Canal → Kafka → Flink → S3 上的 Iceberg。上游的 DDL 会顺着这条链路传下来，全盘照搬会破坏数仓，全部忽略又会丢列。这个原型验证的是：**每种 DDL 怎么处理，由一个 YAML 文件决定**。

- **例 1**：上游删表，数仓的表和数据不删。
- **例 2**：上游改列（加列、改类型、删列、改名），数仓的表跟着变。

分工：

- DDL 策略用 **Java + YAML** 实现。
- 数据从 Kafka 落到 Iceberg 全部用 **Flink SQL**，业务逻辑只写在 SQL 里。

## 2. 系统架构

```mermaid
flowchart TB
  subgraph SRC["① Source：Kafka on EKS"]
    RAW["原始 topic：canal-trade<br/>上游表 trade.orders、trade.users<br/>Canal JSON，含数据和 DDL"]
  end
  subgraph J1["② Flink on EKS：策略作业 policy（Java + YAML）"]
    YAML[/"conf/ddl-policy.yaml<br/>DDL 策略"/]
    POLICY["PolicyJob.java 读取 YAML<br/>DdlPolicyFunction.java 执行策略<br/>TableDdl.java 改 Iceberg 表结构"]
    YAML -->|启动时读取| POLICY
  end
  subgraph MID["③ 中转：同一个 Kafka"]
    CLEAN["干净 topic：canal-trade-clean<br/>只有数据，没有 DDL"]
    AUDITT["审计 topic：canal-trade-audit<br/>每条 DDL 的处理结果"]
  end
  subgraph J2["④ Flink on EKS：4 个 Flink SQL 作业"]
    S10["10_raw.sql"]
    S20["20_ods_orders.sql"]
    S21["21_ods_users.sql"]
    S30["30_audit.sql"]
  end
  subgraph DST["⑤ Destination：Iceberg（数据在 S3，元数据在 Glue）"]
    T1[("raw.canal_events<br/>原始消息")]
    T2[("ods.trade_orders<br/>订单明细")]
    T3[("ods.trade_users<br/>用户明细")]
    T4[("ops.ddl_audit<br/>DDL 审计")]
  end
  RAW --> POLICY
  RAW --> S10
  POLICY --> CLEAN
  POLICY --> AUDITT
  CLEAN --> S20
  CLEAN --> S21
  AUDITT --> S30
  S10 --> T1
  S20 --> T2
  S21 --> T3
  S30 --> T4
```

图中没有画出的两条控制线：

- **策略作业 → ods 表**：建表、加列、放宽类型。只改表结构，不写数据。
- **`schema-watcher`（普通 Pod）→ 订单 SQL 作业**：发现 Glue 里的表结构变了，就通知 Flink Operator 重启该作业，让 SQL 用上新字段。

### Source：Kafka

| topic | 内容 | 谁写入 |
|---|---|---|
| `canal-trade` | 上游表 `trade.orders`、`trade.users` 的数据变更和 DDL | 演示脚本，代替 Canal |
| `canal-trade-clean` | 经过策略处理的数据，不含 DDL | Java 策略作业 |
| `canal-trade-audit` | 每条 DDL 和处理动作 | Java 策略作业 |

### Flink

| 作业 | 类型 | 代码位置 | 作用 |
|---|---|---|---|
| `policy` | Java + YAML | `src/main/java/poc/ddl/`、`conf/ddl-policy.yaml` | 决定每条 DDL 怎么处理，并修改数仓表结构 |
| `sql-10-raw` | Flink SQL | `sql/10_raw.sql` | `canal-trade` → `raw.canal_events` |
| `sql-20-ods-orders` | Flink SQL | `sql/20_ods_orders.sql` | `canal-trade-clean` → `ods.trade_orders` |
| `sql-21-ods-users` | Flink SQL | `sql/21_ods_users.sql` | `canal-trade-clean` → `ods.trade_users` |
| `sql-30-audit` | Flink SQL | `sql/30_audit.sql` | `canal-trade-audit` → `ops.ddl_audit` |

### Destination：Iceberg

| 表 | 对应上游表 | 写入方式 |
|---|---|---|
| `raw.canal_events` | 全部 | 只追加 |
| `ods.trade_orders` | `trade.orders` | 按主键覆盖 |
| `ods.trade_users` | `trade.users` | 按主键覆盖 |
| `ops.ddl_audit` | 无 | 按审计编号去重 |

Glue 里的库名带前缀，例如 `canal_ddl_poc_ods`。

### 使用的组件

| 组件 | 实现 |
|---|---|
| Kafka | Strimzi，3 个 broker 分布在 3 个可用区 |
| Flink | 1.20.6，由 Flink Kubernetes Operator 管理，每个作业独立部署 |
| Iceberg | 1.10.2，用 `S3FileIO` 读写 S3 |
| 元数据 | Glue Data Catalog |
| checkpoint | S3 |

## 3. Java 代码和 YAML：放在哪里，怎么起作用

### 文件位置

```text
canal-iceberg-ddl/
├── conf/
│   ├── ddl-policy.yaml            ← DDL 策略，平时只改这个文件
│   └── cluster.properties         Kafka 地址、topic、Glue 库名、YAML 路径
├── sql/                           ← Flink SQL，落表逻辑
│   ├── 10_raw.sql
│   ├── 20_ods_orders.sql
│   ├── 21_ods_users.sql
│   └── 30_audit.sql
├── src/main/java/poc/ddl/         ← Java 代码
│   ├── Main.java                  入口：按参数启动策略作业、SQL 作业或 watcher
│   ├── PolicyJob.java             策略作业：读 YAML，连接 Kafka
│   ├── DdlPolicy.java             解析并校验 YAML
│   ├── DdlPolicyFunction.java     核心：对每条消息执行策略
│   ├── TableDdl.java              修改 Iceberg 表结构
│   ├── SqlJob.java                读取一个 SQL 文件并提交
│   ├── StartPosition.java         计算 SQL 作业重启后从哪里重读
│   ├── SchemaWatcher.java         表结构变化后触发 SQL 作业重启
│   └── Config.java                配置，含 S3FileIO 和 GlueCatalog
├── k8s/                           Kafka、Flink 作业、watcher 的 Kubernetes 配置
└── demo/demo.sh                   演示脚本
```

### 策略文件 `conf/ddl-policy.yaml`

```yaml
# DDL 策略。改完后需要重启作业才生效；写错的值会让作业启动失败，不会静默忽略。
default:
  drop_table:        ignore_and_alert      # 例1：上游删表，数仓保留。可选 ignore / ignore_and_alert / pause_and_alert
  truncate_table:    ignore_and_alert      # 含 ALTER TABLE ... DROP/TRUNCATE PARTITION。可选同上
  rename_table:      pause_and_alert       # 可选 pause_and_alert / ignore_and_alert
  recreate_table:    pause_and_alert       # 删表后又建同名表。可选 pause_and_alert / ignore_and_alert
  add_column:        apply                 # 例2：加列同步。可选 apply / ignore_and_alert
  widen_type:        apply                 # int→bigint 等。可选 apply / add_versioned_column
  incompatible_type: add_versioned_column  # int→varchar 等，新增 xxx_v2。可选 add_versioned_column / pause_and_alert
  drop_column:       keep_null             # 列保留，新写入为 NULL（第一版只支持这个值）
  rename_column:     add_new_keep_old      # 新增新列，旧列保留（第一版只支持这个值）

# 按表覆盖，键是 上游库.上游表（小写）
tables:
  trade.audit_log:
    add_column: ignore_and_alert
  # 表被暂停、人工确认后，写一个新的 resume_token 并重启即可恢复。
  # 暂停期间的数据不会自动补，需要从 raw 表重放。
  # trade.orders:
  #   resume_token: "2026-12-30-1"
```

两个例子对应的配置：

| 例子 | 配置 | 含义 |
|---|---|---|
| 例 1：上游删表 | `drop_table: ignore_and_alert` | 不执行，记审计并告警 |
| 例 2：上游加列 | `add_column: apply` | 给数仓表加列 |

### 调用过程

**1）部署时**

`./deploy.sh jobs` 把 `conf/` 和 `sql/` 做成两个 ConfigMap，挂载到 Pod 里；Java 代码在镜像里。策略作业的定义（由 `k8s/flink-job.yaml` 渲染）：

```yaml
job:
  jarURI: local:///opt/flink/usrlib/canal-iceberg-ddl.jar
  entryClass: poc.ddl.Main
  args: [policy, /opt/poc/conf/cluster.properties]
```

SQL 作业用同一个镜像，只是参数不同：

```yaml
  args: [sql, /opt/poc/conf/cluster.properties, 20_ods_orders.sql]
```

**2）读取 YAML**

YAML 的路径写在 `conf/cluster.properties`：

```properties
policy.path=/opt/poc/conf/ddl-policy.yaml
```

策略作业启动时读取一次，解析后交给策略算子（`PolicyJob.java:48`）：

```java
.process(new DdlPolicyFunction(DdlPolicy.parse(Config.readText(c.need("policy.path"))), c.catalog(), c.db("ods")))
```

键或值写错时，作业会启动失败，不会静默忽略。

**3）每条消息按策略处理**（`DdlPolicyFunction.java`）

| 收到的消息 | 查 YAML 的哪一项 | 代码 | 结果 |
|---|---|---|---|
| `DROP TABLE`（Canal 类型为 `ERASE`） | `drop_table` | 第 93、126 行 | 只发审计消息，不动数仓表 |
| 数据里多出一列 | `add_column` | 第 163 行 | 值为 `apply` 时，把新列加进目标结构 |
| 列类型变宽 | `widen_type` | 第 184 行 | 值为 `apply` 时，放宽数仓列类型 |

删表和加列的关键代码：

```java
// 删表：进入 tableAction，查到 ignore_and_alert 后只记审计
case "ERASE":
  st.dropped = true;
  tableAction("DROP_TABLE", "drop_table", "上游已删表，数仓表和数据保留", m, e, st, ctx);
  break;

// 表结构有变化：先改 Iceberg 表，再把数据发到干净 topic
if (!next.columns.equals(st.columns)) {
  TableDdl.apply(catalog, TableIdentifier.of(odsDb, tableName(m)), next.columns, next.pk);
}
```

列变更**不解析 `ALTER` 语句**，而是对比每条数据自带的字段和类型。所以上游执行 `ALTER` 后，要等该表有新数据，数仓才会变。

**4）修改 Iceberg 表结构**

`TableDdl.java` 只会建表、加列、放宽类型，**没有任何删除操作**。加列在第 76 行：

```java
update.addColumn(c.getKey(), want);
```

作业使用的 IAM 角色也没有 `glue:DeleteTable` 权限，这是第二道保险。

**5）Flink SQL 用上新字段**

Flink SQL 的字段启动后不能变。`schema-watcher` 每 5 秒读一次 Glue 里的表结构版本，发现变化后修改对应 FlinkDeployment 的 `restartNonce`，Flink Operator 随即重启该作业。作业启动时按新结构展开字段，并从结构变更之前重读，补上漏掉的新列值。明细表按主键覆盖，重读不会产生重复。

### 怎么修改策略

编辑 `conf/ddl-policy.yaml`，再执行：

```bash
./deploy.sh restart policy
```

不需要重新构建镜像。

## 4. Flink SQL

SQL 里的 `${...}` 由 `SqlJob.java` 在启动时替换：

| 占位符 | 替换成 |
|---|---|
| `${columns:表}`、`${names:表}` | 数仓表当前的字段定义、字段名 |
| `${topic.*}`、`${db.*}` | topic 名、库名 |
| `${kafka.options}` | Kafka 连接参数 |
| `${startup}`、`${startup:表}` | 消费组和读取起点 |

### `sql/10_raw.sql`：原始消息

```sql
-- mode: append
-- 原始消息落表：原始 topic → raw.canal_events。包含 DDL 和坏消息，只追加。
CREATE TEMPORARY TABLE src_raw (
  payload           STRING,
  kafka_topic       STRING           METADATA FROM 'topic'     VIRTUAL,
  kafka_partition   INT              METADATA FROM 'partition' VIRTUAL,
  kafka_offset      BIGINT           METADATA FROM 'offset'    VIRTUAL,
  kafka_time        TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL
) WITH (
  'connector' = 'kafka',
  'topic'     = '${topic.raw}',
  ${kafka.options},
  ${startup},
  'format'    = 'raw'
);

INSERT INTO lake.`${db.raw}`.canal_events
SELECT
  kafka_time                                                          AS ingest_time,
  TO_TIMESTAMP_LTZ(CAST(JSON_VALUE(payload, '$.es') AS BIGINT), 3)    AS event_time,
  LOWER(JSON_VALUE(payload, '$.database') || '.' || JSON_VALUE(payload, '$.table')) AS source_table,
  JSON_VALUE(payload, '$.type')                                       AS type,
  JSON_VALUE(payload, '$.isDdl' RETURNING BOOLEAN)                    AS is_ddl,
  payload, kafka_topic, kafka_partition, kafka_offset
FROM src_raw;
```

### `sql/20_ods_orders.sql`：订单明细（字段自动跟随表结构）

```sql
-- mode: upsert
-- 订单明细：干净 topic → ods.trade_orders。
-- ${columns:表} 和 ${names:表} 在启动时按 Iceberg 当前表结构展开，所以上游加列后不用改这个文件。
CREATE TEMPORARY TABLE src_orders (
  ${columns:trade_orders}
) WITH (
  'connector' = 'kafka',
  'topic'     = '${topic.clean}',
  ${kafka.options},
  ${startup:trade_orders},
  'format'    = 'canal-json',
  'canal-json.database.include' = '^trade$',
  'canal-json.table.include'    = '^orders$'
);

INSERT INTO lake.`${db.ods}`.trade_orders (${names:trade_orders})
SELECT ${names:trade_orders}
FROM src_orders;
```

### `sql/21_ods_users.sql`：用户明细（手写字段）

```sql
-- mode: upsert
-- 用户明细：手写字段的写法。上游加列时表里会多出该列，但要在这里补上字段才会有值。
CREATE TEMPORARY TABLE src_users (
  id   BIGINT,
  name STRING
) WITH (
  'connector' = 'kafka',
  'topic'     = '${topic.clean}',
  ${kafka.options},
  ${startup:trade_users},
  'format'    = 'canal-json',
  'canal-json.database.include' = '^trade$',
  'canal-json.table.include'    = '^users$'
);

INSERT INTO lake.`${db.ods}`.trade_users (id, name)
SELECT id, name
FROM src_users;
```

### `sql/30_audit.sql`：DDL 审计

```sql
-- mode: upsert
-- DDL 审计：审计 topic → ops.ddl_audit。按 audit_id 去重。
CREATE TEMPORARY TABLE src_audit (
  audit_id STRING, event_ms BIGINT, source_table STRING, event STRING, action STRING, alert BOOLEAN,
  detail STRING, ddl_sql STRING, kafka_topic STRING, kafka_partition INT, kafka_offset BIGINT
) WITH (
  'connector' = 'kafka',
  'topic'     = '${topic.audit}',
  ${kafka.options},
  ${startup:audit},
  'format'    = 'json'
);

INSERT INTO lake.`${db.ops}`.ddl_audit
SELECT audit_id, TO_TIMESTAMP_LTZ(event_ms, 3), source_table, event, action, alert,
       detail, ddl_sql, kafka_topic, kafka_partition, kafka_offset
FROM src_audit;
```

## 5. 演示步骤

先按 [DEPLOY.md](../DEPLOY.md) 部署好。以下命令都在工程根目录执行。

每次执行 `demo/demo.sh next`，脚本会把下一组上游消息发到 `canal-trade`，等数据写进 S3 后，打印订单表和本步的审计记录。输出中“上游”开头的行就是发送的内容。

普通步骤约 20～40 秒；涉及表结构变化的步骤约 1 分钟，因为要重启 SQL 作业。

### 查看运行状态

输入：

```bash
./deploy.sh status
```

输出：

```text
NAME                                        READY   STATUS    RESTARTS   AGE   IP             NODE
lake-broker-0                               1/1     Running   0          56m   10.98.63.181   ip-10-98-60-239.
lake-broker-1                               1/1     Running   0          56m   10.98.42.108   ip-10-98-36-104.
lake-broker-2                               1/1     Running   0          56m   10.98.22.11    ip-10-98-24-6.us
lake-entity-operator-7c75bfd896-trrq7       1/1     Running   0          55m   10.98.18.60    ip-10-98-24-6.us
strimzi-cluster-operator-65795bdd78-7jpc7   1/1     Running   0          58m   10.98.20.187   ip-10-98-24-6.us

作业                  状态            生命周期       重启标记
policy              RUNNING       STABLE     <none>
sql-10-raw          RUNNING       STABLE     <none>
sql-20-ods-orders   RECONCILING   DEPLOYED   <none>
sql-21-ods-users    RECONCILING   DEPLOYED   <none>
sql-30-audit        RUNNING       STABLE     <none>

NAME                                 READY   STATUS    RESTARTS   AGE
policy-7bd748957b-jqzdz              1/1     Running   0          83s
policy-taskmanager-1-1               1/1     Running   0          65s
schema-watcher-7b4699f58d-b8cr8      1/1     Running   0          58s
sql-10-raw-6d49c57b45-ljn2m          1/1     Running   0          79s
sql-10-raw-taskmanager-1-1           1/1     Running   0          56s
sql-20-ods-orders-8654c6dc98-tfrz7   1/1     Running   0          75s
sql-21-ods-users-77777c554d-wqnhp    1/1     Running   0          71s
sql-30-audit-564fd97ff6-v2dr7        1/1     Running   0          67s
sql-30-audit-taskmanager-1-1         1/1     Running   0          44s
```

**效果**：3 个 Kafka broker 和全部 Flink 作业都在 EKS 的 Pod 里运行。`sql-20-ods-orders` 和 `sql-21-ods-users` 还是 `RECONCILING`，因为数仓表要等上游建表后才有，这两个作业在等。

### 步骤 1：上游建表，写入 3 笔订单和 1 个用户

输入：

```bash
demo/demo.sh next
```

输出：

```text
════ 第 1/11 步：初始化：建表并写入订单 1、2、3
  上游 CREATE TABLE orders (id bigint PRIMARY KEY, amount int, status varchar(16), created_at datetime)
  上游 INSERT orders [{"id": "1", "amount": "100", "status": "NEW", "created_at": "2026-12-01 10:00:00"}, {"id": "2", "amount": "200", "status": "NEW", "created_at": "2026-12-01 10:05:00"}, {"id": "3", "amount": "300", "status": "NEW", "created_at": "2026-12-01 10:10:00"}]
  上游 INSERT users [{"id": "1", "name": "alice"}]

数仓表 canal_ddl_poc_ods.trade_orders：
  id    amount  status  created_at
  long  int     string  timestamp
  ----------------------------------------
  1     100     NEW     2026-12-01T10:00
  2     200     NEW     2026-12-01T10:05
  3     300     NEW     2026-12-01T10:10
3 行

本步产生的审计记录：
  source_table  event         action  alert    detail
  string        string        string  boolean  string
  ---------------------------------------------------------------------------
  trade.orders  CREATE_TABLE  LOGGED  false    数仓表在第一条数据到达时创建
1 行
```

**效果**：数仓自动创建 `ods.trade_orders`，3 笔订单都已写入。

### 步骤 2：上游更新和删除数据

输入：

```bash
demo/demo.sh next
```

输出：

```text
════ 第 2/11 步：普通数据变更：订单 1 改为 PAID，订单 2 删除
  上游 UPDATE orders [{"id": "1", "amount": "100", "status": "PAID", "created_at": "2026-12-01 10:00:00"}]
  上游 DELETE orders [{"id": "2", "amount": "200", "status": "NEW", "created_at": "2026-12-01 10:05:00"}]

数仓表 canal_ddl_poc_ods.trade_orders：
  id    amount  status  created_at
  long  int     string  timestamp
  ----------------------------------------
  1     100     PAID    2026-12-01T10:00
  3     300     NEW     2026-12-01T10:10
2 行

本步产生的审计记录：
  source_table  event   action  alert    detail
  string        string  string  boolean  string
  -----------------------------------------------
0 行
```

**效果**：订单 1 变为 `PAID`，订单 2 被删除。普通数据变更照常同步。

### 步骤 3：上游加列 `coupon`（例 2）

输入：

```bash
demo/demo.sh next
```

输出：

```text
════ 第 3/11 步：【例 2】上游加列 coupon
  上游 ALTER TABLE orders ADD COLUMN coupon varchar(32)
  上游 INSERT orders [{"id": "4", "amount": "400", "status": "NEW", "created_at": "2026-12-02 09:00:00", "coupon": "XMAS"}]

数仓表 canal_ddl_poc_ods.trade_orders：
  id    amount  status  created_at        coupon
  long  int     string  timestamp         string
  ------------------------------------------------
  1     100     PAID    2026-12-01T10:00  null
  3     300     NEW     2026-12-01T10:10  null
  4     400     NEW     2026-12-02T09:00  XMAS
3 行

本步产生的审计记录：
  source_table  event        action   alert    detail
  string        string       string   boolean  string
  ---------------------------------------------------------------------------------
  trade.orders  ALTER_TABLE  LOGGED   false    列变更在下一条数据到达时按策略处理
  trade.orders  ADD_COLUMN   APPLIED  false    新增列 coupon string
2 行
```

**效果**：数仓自动增加 `coupon` 列；旧订单为 null，新订单 4 为 `XMAS`。

#### SQL 作业是怎么用上新列的

输入：

```bash
demo/demo.sh watcher
```

输出：

```text
15:08:03 INFO  SchemaWatcher - 开始监视：[sql-20-ods-orders]
15:09:37 INFO  SchemaWatcher - 表结构版本 0 → 1，已通知 Flink Operator 重启 sql-20-ods-orders
```

输入：

```bash
demo/demo.sh sql
```

输出：

```text
2026-12-30 15:09:59,083 INFO  poc.ddl.SqlJob                                               [] - 提交 SQL 作业 20_ods_orders：
CREATE TEMPORARY TABLE src_orders (
  `id` BIGINT,
  `amount` INT,
  `status` VARCHAR(2147483647),
  `created_at` TIMESTAMP(6),
  `coupon` VARCHAR(2147483647)
) WITH (
  'connector' = 'kafka',
  'topic'     = 'canal-trade-clean',
  'properties.bootstrap.servers' = 'lake-kafka-bootstrap.kafka:9092',
  'properties.group.id' = 'sql-trade_orders-s1',
  'scan.startup.mode' = 'specific-offsets',
  'scan.startup.specific-offsets' = 'partition:0,offset:4',
  'format'    = 'canal-json',
  'canal-json.database.include' = '^trade$',
  'canal-json.table.include'    = '^orders$'
);

INSERT INTO lake.`canal_ddl_poc_ods`.trade_orders (`id`, `amount`, `status`, `created_at`, `coupon`)
SELECT `id`, `amount`, `status`, `created_at`, `coupon`
FROM src_orders;
```

**效果**：`schema-watcher` 发现 Glue 里的表结构从版本 0 变成 1，通知 Flink Operator 重启订单作业。重启后的 SQL 里有了 `coupon`，`20_ods_orders.sql` 文件本身没有改动。

### 步骤 4：上游把 `amount` 从 int 改成 bigint（例 2）

输入：

```bash
demo/demo.sh next
```

输出：

```text
════ 第 4/11 步：【例 2】上游把 amount 从 int 改成 bigint
  上游 ALTER TABLE orders MODIFY COLUMN amount bigint
  上游 INSERT orders [{"id": "5", "amount": "5000000000", "status": "NEW", "created_at": "2026-12-02 10:00:00", "coupon": null}]

数仓表 canal_ddl_poc_ods.trade_orders：
  id    amount      status  created_at        coupon
  long  long        string  timestamp         string
  ----------------------------------------------------
  1     100         PAID    2026-12-01T10:00  null
  3     300         NEW     2026-12-01T10:10  null
  4     400         NEW     2026-12-02T09:00  XMAS
  5     5000000000  NEW     2026-12-02T10:00  null
4 行

本步产生的审计记录：
  source_table  event        action   alert    detail
  string        string       string   boolean  string
  ---------------------------------------------------------------------------------
  trade.orders  ALTER_TABLE  LOGGED   false    列变更在下一条数据到达时按策略处理
  trade.orders  WIDEN_TYPE   APPLIED  false    amount：int → long
2 行
```

**效果**：数仓的 `amount` 从 int 变为 long，能存下 50 亿。

### 步骤 5：上游删列 `status`（例 2）

输入：

```bash
demo/demo.sh next
```

输出：

```text
════ 第 5/11 步：【例 2】上游删列 status → 数仓保留该列
  上游 ALTER TABLE orders DROP COLUMN status
  上游 INSERT orders [{"id": "6", "amount": "600", "created_at": "2026-12-03 09:00:00", "coupon": null}]

数仓表 canal_ddl_poc_ods.trade_orders：
  id    amount      status  created_at        coupon
  long  long        string  timestamp         string
  ----------------------------------------------------
  1     100         PAID    2026-12-01T10:00  null
  3     300         NEW     2026-12-01T10:10  null
  4     400         NEW     2026-12-02T09:00  XMAS
  5     5000000000  NEW     2026-12-02T10:00  null
  6     600         null    2026-12-03T09:00  null
5 行

本步产生的审计记录：
  source_table  event        action  alert    detail
  string        string       string  boolean  string
  --------------------------------------------------------------------------------------------
  trade.orders  ALTER_TABLE  LOGGED  false    列变更在下一条数据到达时按策略处理
  trade.orders  DROP_COLUMN  KEPT    true     上游不再提供列 status，数仓保留，新写入为 NULL
2 行
```

**效果**：数仓保留 `status` 列和旧值，新订单 6 为 null。

### 步骤 6：上游把 `coupon` 改名为 `coupon_code`（例 2）

输入：

```bash
demo/demo.sh next
```

输出：

```text
════ 第 6/11 步：【例 2】上游把 coupon 改名为 coupon_code → 新增新列，保留旧列
  上游 ALTER TABLE orders CHANGE COLUMN coupon coupon_code varchar(32)
  上游 INSERT orders [{"id": "7", "amount": "700", "created_at": "2026-12-03 10:00:00", "coupon_code": "NEWYEAR"}]

数仓表 canal_ddl_poc_ods.trade_orders：
  id    amount      status  created_at        coupon  coupon_code
  long  long        string  timestamp         string  string
  -----------------------------------------------------------------
  1     100         PAID    2026-12-01T10:00  null    null
  3     300         NEW     2026-12-01T10:10  null    null
  4     400         NEW     2026-12-02T09:00  XMAS    null
  5     5000000000  NEW     2026-12-02T10:00  null    null
  6     600         null    2026-12-03T09:00  null    null
  7     700         null    2026-12-03T10:00  null    NEWYEAR
6 行

本步产生的审计记录：
  source_table  event        action   alert    detail
  string        string       string   boolean  string
  ---------------------------------------------------------------------------------------------
  trade.orders  ALTER_TABLE  LOGGED   false    列变更在下一条数据到达时按策略处理
  trade.orders  ADD_COLUMN   APPLIED  false    新增列 coupon_code string
  trade.orders  DROP_COLUMN  KEPT     true     上游不再提供列 coupon，数仓保留，新写入为 NULL
3 行
```

**效果**：数仓新增 `coupon_code`，旧列 `coupon` 和其中的值保留。

### 强制删除全部 Flink Pod

输入：

```bash
demo/demo.sh crash
```

输出：

```text
pod "policy-7bd748957b-cwd8v" force deleted from lake namespace
pod "policy-taskmanager-1-1" force deleted from lake namespace
pod "sql-10-raw-6d49c57b45-dfm7n" force deleted from lake namespace
pod "sql-10-raw-taskmanager-1-1" force deleted from lake namespace
pod "sql-20-ods-orders-85d786b485-zm7qx" force deleted from lake namespace
pod "sql-20-ods-orders-taskmanager-1-1" force deleted from lake namespace
pod "sql-21-ods-users-77777c554d-rd65j" force deleted from lake namespace
pod "sql-21-ods-users-taskmanager-1-1" force deleted from lake namespace
pod "sql-30-audit-564fd97ff6-vrzds" force deleted from lake namespace
pod "sql-30-audit-taskmanager-1-1" force deleted from lake namespace
已强制删除全部 Flink Pod（JobManager 和 TaskManager），Kubernetes 会重新拉起。继续 demo/demo.sh next
```

**效果**：所有 JobManager 和 TaskManager 被同时删除，Kubernetes 自动重新拉起，作业从 S3 上的 checkpoint 恢复。下一步的结果显示，已有数据没有丢失或重复。

### 步骤 7：上游把 `amount` 改成 varchar（例 2，类型不兼容）

输入：

```bash
demo/demo.sh next
```

输出：

```text
════ 第 7/11 步：【例 2】上游把 amount 改成 varchar（不兼容）→ 新增 amount_v2
  上游 ALTER TABLE orders MODIFY COLUMN amount varchar(32)
  上游 INSERT orders [{"id": "8", "amount": "88.50 USD", "created_at": "2026-12-04 09:00:00", "coupon_code": null}]

数仓表 canal_ddl_poc_ods.trade_orders：
  id    amount      status  created_at        coupon  coupon_code  amount_v2
  long  long        string  timestamp         string  string       string
  ----------------------------------------------------------------------------
  1     100         PAID    2026-12-01T10:00  null    null         null
  3     300         NEW     2026-12-01T10:10  null    null         null
  4     400         NEW     2026-12-02T09:00  XMAS    null         null
  5     5000000000  NEW     2026-12-02T10:00  null    null         null
  6     600         null    2026-12-03T09:00  null    null         null
  7     700         null    2026-12-03T10:00  null    NEWYEAR      null
  8     null        null    2026-12-04T09:00  null    null         88.50 USD
7 行

本步产生的审计记录：
  source_table  event              action     alert    detail
  string        string             string     boolean  string
  ------------------------------------------------------------------------------------------------------------
  trade.orders  ALTER_TABLE        LOGGED     false    列变更在下一条数据到达时按策略处理
  trade.orders  INCOMPATIBLE_TYPE  VERSIONED  true     amount：long → string，原列不动，新数据写入 amount_v2
2 行
```

**效果**：原 `amount` 列不动，新值写入新增的 `amount_v2`。

### 步骤 8：上游删除分区

输入：

```bash
demo/demo.sh next
```

输出：

```text
════ 第 8/11 步：上游 DROP PARTITION 清理历史 → 数仓保留
  上游 ALTER TABLE orders DROP PARTITION p202611

数仓表 canal_ddl_poc_ods.trade_orders：
  id    amount      status  created_at        coupon  coupon_code  amount_v2
  long  long        string  timestamp         string  string       string
  ----------------------------------------------------------------------------
  1     100         PAID    2026-12-01T10:00  null    null         null
  3     300         NEW     2026-12-01T10:10  null    null         null
  4     400         NEW     2026-12-02T09:00  XMAS    null         null
  5     5000000000  NEW     2026-12-02T10:00  null    null         null
  6     600         null    2026-12-03T09:00  null    null         null
  7     700         null    2026-12-03T10:00  null    NEWYEAR      null
  8     null        null    2026-12-04T09:00  null    null         88.50 USD
7 行

本步产生的审计记录：
  source_table  event           action   alert    detail
  string        string          string   boolean  string
  ----------------------------------------------------------------------------
  trade.orders  DROP_PARTITION  IGNORED  true     上游清理分区，数仓历史保留
1 行
```

**效果**：数仓的 7 行历史数据都保留。

### 步骤 9：上游清空表

输入：

```bash
demo/demo.sh next
```

输出：

```text
════ 第 9/11 步：上游 TRUNCATE → 数仓保留
  上游 TRUNCATE TABLE orders

数仓表 canal_ddl_poc_ods.trade_orders：
  id    amount      status  created_at        coupon  coupon_code  amount_v2
  long  long        string  timestamp         string  string       string
  ----------------------------------------------------------------------------
  1     100         PAID    2026-12-01T10:00  null    null         null
  3     300         NEW     2026-12-01T10:10  null    null         null
  4     400         NEW     2026-12-02T09:00  XMAS    null         null
  5     5000000000  NEW     2026-12-02T10:00  null    null         null
  6     600         null    2026-12-03T09:00  null    null         null
  7     700         null    2026-12-03T10:00  null    NEWYEAR      null
  8     null        null    2026-12-04T09:00  null    null         88.50 USD
7 行

本步产生的审计记录：
  source_table  event           action   alert    detail
  string        string          string   boolean  string
  --------------------------------------------------------------------------
  trade.orders  TRUNCATE_TABLE  IGNORED  true     上游已清空，数仓数据保留
1 行
```

**效果**：数仓的 7 行数据都保留。

### 步骤 10：上游删表（例 1）

删表前，先看 Glue 里的表和 S3 上的数据文件数：

输入：

```bash
aws glue get-table --database-name canal_ddl_poc_ods --name trade_orders \
  --query 'Table.[Name,DatabaseName,CreateTime,Parameters.table_type]' --output text
aws s3 ls --recursive s3://<桶名>/warehouse/canal_ddl_poc_ods/trade_orders/data/ | wc -l
```

输出：

```text
trade_orders	canal_ddl_poc_ods	2026-12-30T23:08:23+08:00	ICEBERG
      18
```

执行删表：

输入：

```bash
demo/demo.sh next
```

输出：

```text
════ 第 10/11 步：【例 1】上游 DROP TABLE → 数仓表和数据都保留
  上游 DROP TABLE orders

数仓表 canal_ddl_poc_ods.trade_orders：
  id    amount      status  created_at        coupon  coupon_code  amount_v2
  long  long        string  timestamp         string  string       string
  ----------------------------------------------------------------------------
  1     100         PAID    2026-12-01T10:00  null    null         null
  3     300         NEW     2026-12-01T10:10  null    null         null
  4     400         NEW     2026-12-02T09:00  XMAS    null         null
  5     5000000000  NEW     2026-12-02T10:00  null    null         null
  6     600         null    2026-12-03T09:00  null    null         null
  7     700         null    2026-12-03T10:00  null    NEWYEAR      null
  8     null        null    2026-12-04T09:00  null    null         88.50 USD
7 行

本步产生的审计记录：
  source_table  event       action   alert    detail
  string        string      string   boolean  string
  --------------------------------------------------------------------------
  trade.orders  DROP_TABLE  IGNORED  true     上游已删表，数仓表和数据保留
1 行
```

再次查看：

输入：

```bash
aws glue get-table --database-name canal_ddl_poc_ods --name trade_orders \
  --query 'Table.[Name,DatabaseName,CreateTime,Parameters.table_type]' --output text
aws s3 ls --recursive s3://<桶名>/warehouse/canal_ddl_poc_ods/trade_orders/data/ | wc -l
```

输出：

```text
trade_orders	canal_ddl_poc_ods	2026-12-30T23:08:23+08:00	ICEBERG
      18
```

**效果**：Glue 里的表还在，创建时间没变；S3 上的数据文件一个没少；7 行数据都在，只多了一条告警记录。

### 步骤 11：删表后，上游又建了同名的表

输入：

```bash
demo/demo.sh next
```

输出：

```text
════ 第 11/11 步：删表后又建同名表 → 暂停 orders，不覆盖旧订单；users 表照常写入
  上游 CREATE TABLE orders (id bigint PRIMARY KEY, title varchar(64))
  上游 INSERT orders [{"id": "1", "title": "这是新表的数据，不应覆盖旧订单 1"}]
  上游 INSERT users [{"id": "2", "name": "bob"}]

数仓表 canal_ddl_poc_ods.trade_orders：
  id    amount      status  created_at        coupon  coupon_code  amount_v2
  long  long        string  timestamp         string  string       string
  ----------------------------------------------------------------------------
  1     100         PAID    2026-12-01T10:00  null    null         null
  3     300         NEW     2026-12-01T10:10  null    null         null
  4     400         NEW     2026-12-02T09:00  XMAS    null         null
  5     5000000000  NEW     2026-12-02T10:00  null    null         null
  6     600         null    2026-12-03T09:00  null    null         null
  7     700         null    2026-12-03T10:00  null    NEWYEAR      null
  8     null        null    2026-12-04T09:00  null    null         88.50 USD
7 行

本步产生的审计记录：
  source_table  event           action  alert    detail
  string        string          string  boolean  string
  ---------------------------------------------------------------------------------------
  trade.orders  RECREATE_TABLE  PAUSED  true     删表后又建同名表，主键可能和旧数据冲突
1 行

users 表：
  id    name
  long  string
  --------------
  1     alice
  2     bob
2 行
```

**效果**：新表的主键从 1 开始，直接写入会覆盖旧订单 1，所以策略暂停了 `orders` 表，等待人工确认。`users` 表不受影响，`bob` 已写入。

### 查看全部审计记录

输入：

```bash
demo/demo.sh audit | cut -c1-150
```

输出：

```text
  source_table  event              action     alert    detail                                                 ddl_sql
  string        string             string     boolean  string                                                 string
  ----------------------------------------------------------------------------------------------------------------------------------------------------
  trade.orders  CREATE_TABLE       LOGGED     false    数仓表在第一条数据到达时创建                           CREATE TABLE orders (id bigint PRIMARY KEY, amount int
  trade.orders  ALTER_TABLE        LOGGED     false    列变更在下一条数据到达时按策略处理                     ALTER TABLE orders ADD COLUMN coupon varchar(32)
  trade.orders  ADD_COLUMN         APPLIED    false    新增列 coupon string
  trade.orders  ALTER_TABLE        LOGGED     false    列变更在下一条数据到达时按策略处理                     ALTER TABLE orders MODIFY COLUMN amount bigint
  trade.orders  WIDEN_TYPE         APPLIED    false    amount：int → long
  trade.orders  ALTER_TABLE        LOGGED     false    列变更在下一条数据到达时按策略处理                     ALTER TABLE orders DROP COLUMN status
  trade.orders  DROP_COLUMN        KEPT       true     上游不再提供列 status，数仓保留，新写入为 NULL
  trade.orders  ALTER_TABLE        LOGGED     false    列变更在下一条数据到达时按策略处理                     ALTER TABLE orders CHANGE COLUMN coupon coupon_code varch
  trade.orders  ADD_COLUMN         APPLIED    false    新增列 coupon_code string
  trade.orders  DROP_COLUMN        KEPT       true     上游不再提供列 coupon，数仓保留，新写入为 NULL
  trade.orders  ALTER_TABLE        LOGGED     false    列变更在下一条数据到达时按策略处理                     ALTER TABLE orders MODIFY COLUMN amount varchar(32)
  trade.orders  INCOMPATIBLE_TYPE  VERSIONED  true     amount：long → string，原列不动，新数据写入 amount_v2
  trade.orders  DROP_PARTITION     IGNORED    true     上游清理分区，数仓历史保留                             ALTER TABLE orders DROP PARTITION p202611
  trade.orders  TRUNCATE_TABLE     IGNORED    true     上游已清空，数仓数据保留                               TRUNCATE TABLE orders
  trade.orders  DROP_TABLE         IGNORED    true     上游已删表，数仓表和数据保留                           DROP TABLE orders
  trade.orders  RECREATE_TABLE     PAUSED     true     删表后又建同名表，主键可能和旧数据冲突                 CREATE TABLE orders (id bigint PRIMARY KEY, title varchar(6
16 行
```

**效果**：每条 DDL 和处理动作都有记录。命令用 `cut` 截短了过长的 SQL。

### 用 Athena 核对

换一个和 Flink 无关的引擎来读，确认数据真的在 S3 和 Glue 里。

输入：

```bash
demo/demo.sh athena 'SELECT * FROM canal_ddl_poc_ods.trade_orders ORDER BY id'
```

输出：

```text
  id | amount | status | created_at | coupon | coupon_code | amount_v2
  1 | 100 | PAID | 2026-12-01 10:00:00.000000 | null | null | null
  3 | 300 | NEW | 2026-12-01 10:10:00.000000 | null | null | null
  4 | 400 | NEW | 2026-12-02 09:00:00.000000 | XMAS | null | null
  5 | 5000000000 | NEW | 2026-12-02 10:00:00.000000 | null | null | null
  6 | 600 | null | 2026-12-03 09:00:00.000000 | null | null | null
  7 | 700 | null | 2026-12-03 10:00:00.000000 | null | NEWYEAR | null
  8 | null | null | 2026-12-04 09:00:00.000000 | null | null | 88.50 USD
```

输入：

```bash
demo/demo.sh athena 'SELECT count(*) AS total, count(DISTINCT kafka_offset) AS distinct_msgs FROM canal_ddl_poc_raw.canal_events'
```

输出：

```text
  total | distinct_msgs
  21 | 21
```

**效果**：Athena 查到的订单和前面一致。原始消息表 21 条、无重复，说明强制删除 Pod 没有造成重复写入。

## 6. 结果汇总

| 上游操作 | 数仓结果 | 策略配置 |
|---|---|---|
| 删表 | 表和数据保留，告警 | `drop_table: ignore_and_alert` |
| 删除分区、清空表 | 数据保留，告警 | `truncate_table: ignore_and_alert` |
| 删表后重建同名表 | 暂停该表，告警 | `recreate_table: pause_and_alert` |
| 加列 | 自动加列 | `add_column: apply` |
| 类型放宽 | 自动放宽 | `widen_type: apply` |
| 不兼容的类型变更 | 新增 `_v2` 列 | `incompatible_type: add_versioned_column` |
| 删列 | 列保留，新数据为 null | `drop_column: keep_null` |
| 列改名 | 新增新列，保留旧列 | `rename_column: add_new_keep_old` |

## 7. 注意事项

- 上游消息是按 Canal 公开格式模拟的，还没有用真实的 Canal 消息核对。
- 列变更要等该表有新数据到达时才处理，上游只执行 `ALTER` 不会立即改数仓表。
- SQL 作业重启约需 1 分钟，期间该表暂停更新，新列会短暂为空，之后自动补上。
- 手写字段的 SQL（如 `21_ods_users.sql`）不会自动带上新列，需要自己加。
- 普通 `DELETE` 会同步到数仓。如果上游用 `DELETE` 清理旧数据，数仓的历史也会被删。
- 上游删列后，旧行如果再被更新，保留列里的旧值会变成 null。
- 完整限制见 [README](../README.md)，日常操作见 [OPERATIONS.md](../OPERATIONS.md)。
