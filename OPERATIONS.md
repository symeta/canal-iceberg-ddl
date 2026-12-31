# 操作文档

以下命令都在工程根目录执行。直接用 `kubectl` 时先设置：

```bash
export KUBECONFIG=$PWD/.kubeconfig
```

## 1. 有哪些作业

| 名称 | 内容 | 重启时从哪里继续 |
|---|---|---|
| `policy` | Java 策略作业，按 YAML 处理 DDL | 最近的 checkpoint |
| `sql-10-raw` | `sql/10_raw.sql`，原始消息落表 | 最近的 checkpoint |
| `sql-20-ods-orders` | `sql/20_ods_orders.sql`，订单明细 | 从 Kafka 往回一段重读，按主键覆盖 |
| `sql-21-ods-users` | `sql/21_ods_users.sql`，用户明细 | 同上 |
| `sql-30-audit` | `sql/30_audit.sql`，DDL 审计 | 同上 |
| `schema-watcher` | 普通 Pod，不是 Flink 作业。表结构变化后重启对应的 SQL 作业 | 无状态 |

作业名由 SQL 文件名得来：`20_ods_orders.sql` → `sql-20-ods-orders`。

## 2. 查看

```bash
./deploy.sh status              # Kafka、Flink 作业、Pod 状态
demo/demo.sh orders             # 订单表（users、audit、raw 同理）
demo/demo.sh sql                # 订单作业当前实际执行的 SQL
demo/demo.sh watcher            # 自动重启记录
demo/demo.sh topic canal-trade-clean   # topic 里的消息
demo/demo.sh athena 'SELECT * FROM <前缀>_ods.trade_orders'
```

日志：

```bash
kubectl -n lake logs deploy/policy -c flink-main-container --tail=100    # JobManager
kubectl -n lake logs policy-taskmanager-1-1 --tail=100                   # TaskManager，名字以 status 输出为准
```

Flink 界面，打开后访问 http://localhost:8081 ：

```bash
kubectl -n lake port-forward svc/policy-rest 8081
```

## 3. 改 DDL 策略

编辑 `conf/ddl-policy.yaml`，然后：

```bash
./deploy.sh restart policy
```

策略只在作业启动时读取，所以必须重启。写错的键或值会让作业启动失败，不会静默忽略。

常见修改：

| 需求 | 写法 |
|---|---|
| 某张表不同步新增列 | `tables:` 下加 `库.表:`，写 `add_column: ignore_and_alert` |
| 上游删表时暂停该表，等人确认 | `drop_table: pause_and_alert` |

## 4. 恢复被暂停的表

上游删表后又建同名表时，该表会被暂停，审计表里 `action` 为 `PAUSED`。暂停期间它的数据**不会写入明细表**，但原始消息仍在 `raw.canal_events`。

1. 确认新表的数据可以写进原来的数仓表。主键重复时**会覆盖旧数据**；不希望覆盖的话，先把旧表备份或改名。
2. 在 `conf/ddl-policy.yaml` 的 `tables:` 下写一个没用过的标记：

   ```yaml
   tables:
     trade.orders:
       resume_token: "2026-12-30-1"
   ```

3. 执行 `./deploy.sh restart policy`。

只有恢复之后的新数据会写入。暂停期间的数据要从 `raw.canal_events` 重放，目前没有现成工具。

## 5. 新增一张表

以 `trade.payments` 为例：

1. 复制 `sql/20_ods_orders.sql` 为 `sql/22_ods_payments.sql`。
2. 把 `trade_orders` 改成 `trade_payments`，`src_orders` 改成 `src_payments`，`'^orders$'` 改成 `'^payments$'`。
3. 执行 `./deploy.sh jobs`。已有的作业不会重启。

用 `${columns:表}` 的 SQL 会自动跟随表结构变化。手写字段的 SQL（如 `21_ods_users.sql`）不会，上游加列后要自己补字段。

## 6. 改 SQL

改完文件后重启对应作业：

```bash
./deploy.sh restart sql-20-ods-orders
```

`10_raw.sql` 是只追加的，靠 checkpoint 保证不重复。改动较大导致无法从 checkpoint 恢复时，需要人工决定从哪里开始读。

## 7. 改 Java 代码

```bash
./deploy.sh image && ./deploy.sh jobs
```

会滚动重启全部作业。跑测试需要 Java 11、Maven 和 Docker：`mvn test`。

## 8. 停止和恢复一个作业

```bash
kubectl -n lake patch flinkdeployment policy --type merge -p '{"spec":{"job":{"state":"suspended"}}}'
kubectl -n lake patch flinkdeployment policy --type merge -p '{"spec":{"job":{"state":"running"}}}'
```

停机时间不要超过 Kafka topic 的保留时间（现在是 7 天），否则会丢数据。

## 9. 故障处理

| 现象 | 先看什么 |
|---|---|
| 上游加了列，数仓没变 | 列变更要等该表**下一条数据**到达才处理。再看 `demo/demo.sh audit` 有没有 `ADD_COLUMN` |
| 表里有新列，但值是空的 | SQL 作业还没重启完，约 1 分钟。再看 `demo/demo.sh watcher`；手写字段的 SQL 要自己加列 |
| 某张表不再更新 | 查审计表有没有 `PAUSED` |
| 作业状态不是 `RUNNING` | `kubectl -n lake describe flinkdeployment <作业名>`，再看日志 |
| Pod 挂了 | 不用处理，Kubernetes 会重新拉起并从 checkpoint 恢复 |

## 10. 重新演示

```bash
demo/demo.sh reset
```

会**删除全部演示数据**（Iceberg 表、S3 文件、topic）并重新部署作业，约 3 分钟。只用于验证环境。
