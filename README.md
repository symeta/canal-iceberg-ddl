# Canal DDL 策略 + Flink SQL 入湖

上游删表时数仓不删；上游改列时数仓跟着变。范围从 Kafka 开始，上游用模拟的 Canal flatMessage 代替。

```
原始 topic ─→【Java + YAML】DDL 策略 ─┬─→ 干净 topic ─→【Flink SQL】─→ ods 明细表
     │                │              └─→ 审计 topic ─→【Flink SQL】─→ ops.ddl_audit
     │                └─ 只改 Iceberg 表结构，不写数据
     └──────────────────────────────────→【Flink SQL】─→ raw.canal_events
```

| 要改什么 | 改哪里 |
|---|---|
| DDL 策略 | `conf/ddl-policy.yaml` |
| 数据怎么落表 | `sql/*.sql` |

## 文档

| 想做什么 | 看哪里 |
|---|---|
| 了解这个原型解决什么问题、效果如何 | [demo/DEMO.md](demo/DEMO.md) |
| 部署到自己的 AWS 账号 | [DEPLOY.md](DEPLOY.md) |
| 改策略、加表、排查问题 | [OPERATIONS.md](OPERATIONS.md) |

## 目录

```text
conf/ddl-policy.yaml       DDL 策略
conf/cluster.properties    Kafka 地址、topic、Iceberg 库名等
sql/                       Flink SQL
src/main/java/poc/ddl/     Java 代码，入口是 Main.java
docker/ k8s/ infra/        镜像、Kubernetes 配置、Terraform
deploy.sh                  部署脚本
demo/                      演示脚本和模拟的上游消息
```

## 上游加列时发生什么

1. 策略作业收到带新列的数据，按 YAML 决定是否给 Iceberg 表加列，然后才把数据发到干净 topic。
2. 旧 SQL 不认识新列，会先写成 NULL。
3. SQL 作业发现表结构变了，用新字段重启，并从结构变更之前重读。明细表按主键覆盖，所以值会补上，也不会重复。

用 `${columns:表}` 的 SQL 会自动带上新列；手写字段的 SQL（如 `21_ods_users.sql`）要自己加。
在 EKS 上由 `schema-watcher` 触发重启，约 1 分钟。

## 测试

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 11)
mvn test
```

端到端测试会用 Docker 启动临时 Kafka。

## 已知限制

- 消息是按 Canal 公开格式模拟的。接入前要用真实消息核对：是否 flatMessage、删表类型是否为 `ERASE`、改名消息里 `table` 是旧名还是新名、同表 DDL 和数据是否同分区。
- 普通 `DELETE` 会同步到数仓。如果上游用 `DELETE` 清理旧数据，数仓历史也会被删，需另加识别规则。
- 上游必须是 `binlog_row_image=FULL`，否则缺失的列会被当成已删列并写成 NULL。
- 上游删列后，旧行再被更新时，保留列的旧值会变成 NULL（整行覆盖）。
- 重读期间，明细表会短暂回到较旧的值，随后追平。
- 干净 topic 是“至少一次”，策略作业重启时可能重发。明细表按主键覆盖不受影响；下游若做累加类实时统计，要设置 `table.exec.source.cdc-events-duplicate=true` 并声明主键。
- 干净 topic 的保留时间要长于 SQL 作业可能的停机时间，否则无法补数。
- 类型放宽后、SQL 重启前，超出旧类型范围的值会让旧 SQL 报错，重启后恢复。
- 没有主键的表会被暂停。没有做小文件合并和快照过期。
- 版本固定：Iceberg 1.10.2（1.11 起要求 Java 17）、Hadoop 3.4 以上。

## 许可证

[MIT](LICENSE)
