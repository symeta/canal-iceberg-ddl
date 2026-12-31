# 部署文档

在你自己的 AWS 账号里，从零搭出这套原型。全程约 20 分钟，大部分时间在等 AWS 创建 EKS。

原型的目的和演示过程见 [demo/DEMO.md](demo/DEMO.md)，日常操作见 [OPERATIONS.md](OPERATIONS.md)。

## 1. 会创建什么

| 资源 | 说明 |
|---|---|
| VPC | 独立的新 VPC，3 个可用区，1 个 NAT 网关。不接触已有网络 |
| EKS | 1 个集群，3 台 `m7g.xlarge` 节点 |
| Kafka | Strimzi 部署在 Pod 上，3 个 broker 分布在 3 个可用区，数据存 EBS |
| Flink | Flink Kubernetes Operator + 5 个 Flink 作业，都在 Pod 上 |
| S3 桶 | Iceberg 数据、Flink checkpoint、Athena 结果 |
| Glue | 3 个库：`<前缀>_raw`、`<前缀>_ods`、`<前缀>_ops` |
| 其他 | ECR 镜像仓库、IAM 角色、Athena 工作组 |

费用约 0.7 美元/小时（us-west-2 按需价估算，不含流量）。不用时请[删除](#6-删除)。

## 2. 准备

本机需要：

| 工具 | 说明 |
|---|---|
| Terraform | 1.5 以上 |
| AWS CLI v2 | 已登录目标账号 |
| kubectl、Helm | Helm 3.8 以上 |
| Docker | 要有 buildx。镜像在 EKS 里编译，本机不需要 Java 和 Maven |
| Python 3 | 演示脚本用来格式化输出 |

登录的 AWS 身份要能创建 VPC、EKS、EC2、IAM 角色、S3、Glue、ECR、Athena 资源。

账号配额要求：VPC 和弹性 IP 各至少剩 1 个，按需标准实例至少剩 12 vCPU。

## 3. 部署

### 3.1 填写参数

```bash
cp infra/terraform.tfvars.example infra/terraform.tfvars
```

编辑 `infra/terraform.tfvars`：

| 参数 | 含义 |
|---|---|
| `account_id` | 目标账号 ID。和当前登录的账号不一致时会直接报错，防止部署错地方 |
| `region` | 区域 |
| `name` | 所有资源的名称前缀 |
| `api_allowed_cidrs` | 哪些公网 IP 能访问 EKS API。填你自己的出口 IP，不要填 `0.0.0.0/0` |

默认用 ARM 节点。要用 x86，加上 `node_arch = "amd64"` 和 `node_instance_type = "m7i.xlarge"`（x86 未实测）。

### 3.2 一条命令部署

```bash
./deploy.sh all
```

Terraform 会列出要创建的资源，输入 `yes` 继续。

也可以分步执行，出错时从失败的那一步重跑即可：

| 命令 | 做什么 | 实测用时 |
|---|---|---|
| `./deploy.sh infra` | 创建 VPC、EKS、S3、Glue、IAM、ECR | 约 12 分钟 |
| `./deploy.sh operators` | 安装 Strimzi 和 Flink Operator | 约 2 分钟 |
| `./deploy.sh kafka` | 创建 Kafka 集群和 3 个 topic | 约 1.5 分钟 |
| `./deploy.sh image` | 在 EKS 里编译代码、构建镜像、推到 ECR | 约 2 分钟 |
| `./deploy.sh jobs` | 部署 5 个 Flink 作业和 schema-watcher | 约 2 分钟 |

脚本使用工程目录下单独的 `.kubeconfig`，不会改动你本机的 `~/.kube/config`。

### 3.3 检查

```bash
./deploy.sh status
```

首次部署后应该看到：

```text
作业                  状态            生命周期       重启标记
policy              RUNNING       STABLE     <none>
sql-10-raw          RUNNING       STABLE     <none>
sql-20-ods-orders   RECONCILING   DEPLOYED   <none>
sql-21-ods-users    RECONCILING   DEPLOYED   <none>
sql-30-audit        RUNNING       STABLE     <none>
```

`sql-20-ods-orders` 和 `sql-21-ods-users` 显示 `RECONCILING` 是**正常的**：数仓表要等上游第一次建表时才创建，这两个作业在等它们。执行演示第 1 步后会变成 `RUNNING`。

接着跑演示：

```bash
demo/demo.sh next    # 每次走一步，共 11 步
```

## 4. 各部分怎么连起来

```text
deploy.sh
 ├─ infra/*.tf             → AWS 资源，输出桶名、角色 ARN、镜像仓库地址
 ├─ k8s/kafka.yaml         → Kafka 集群和 topic
 ├─ docker/Dockerfile      → 镜像：Flink 1.20.6 + 依赖 + 本工程 Java 代码
 ├─ conf/、sql/            → 两个 ConfigMap，挂载到 Pod 的 /opt/poc/conf 和 /opt/poc/sql
 ├─ k8s/flink-job.yaml     → 模板，渲染出 5 个 FlinkDeployment
 └─ k8s/schema-watcher.yaml→ 监视表结构，触发 SQL 作业重启
```

**YAML 策略和 SQL 不在镜像里**，在 ConfigMap 里。改它们不用重新构建镜像。

权限：Flink 的 Pod 通过 ServiceAccount `lake/flink` 获得 IAM 角色，没有使用长期密钥。这个角色**没有 `glue:DeleteTable` 权限**，即使代码有误，也不能从 Glue 删掉数仓表。

Iceberg 的配置在 `Config.java` 的 `catalog()`：

```java
p.put("warehouse", warehouse);
p.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
return CatalogLoader.custom("lake", p, new org.apache.hadoop.conf.Configuration(false),
    "org.apache.iceberg.aws.glue.GlueCatalog");
```

写 S3 的有两套，互不影响：Iceberg 数据用 `S3FileIO`；Flink 自己的 checkpoint 用 `flink-s3-fs-hadoop` 插件。

## 5. 接入你已有的 EKS、Flink、Kafka

不需要跑 `infra`、`operators`、`kafka` 这几步。`deploy.sh` 的参数取自 Terraform 输出，所以这种情况要手动替换模板变量，或改脚本里的 `env_load`。

1. **IAM**：参考 `infra/main.tf` 里的 `aws_iam_policy_document.flink` 建角色，绑定到你的 Flink ServiceAccount。
2. **Glue 和 S3**：准备三个库和一个桶。
3. **镜像**：用 `docker/Dockerfile` 构建。基础镜像要和你的 Flink 版本一致；本工程针对 Flink 1.20 编译，其他版本需要改 `pom.xml` 重新编译和测试。
4. **配置**：改 `conf/cluster.properties` 里的 `kafka.bootstrap`、三个 topic、`warehouse`、三个库名。Kafka 有认证时用 `kafka.client.*`，文件里有例子。含密码时请改用 Secret，不要放 ConfigMap。
5. **作业**：用 `k8s/flink-job.yaml` 和 `k8s/schema-watcher.yaml` 渲染后提交。

自动重启依赖 Flink Kubernetes Operator 的 `restartNonce`。如果你的 Flink 不是由它管理的，要改 `SchemaWatcher.java` 里触发重启的部分。

接入真实 Canal 前，请先用真实消息核对这几点（目前的消息是按 Canal 公开格式模拟的）：

- 是 flatMessage（JSON）格式。
- 源库 `binlog_row_image=FULL`，否则缺失的列会被当成已删列。
- 同一张表的 DDL 和数据在同一个 Kafka 分区，否则顺序无法保证。
- 删表消息的类型是 `ERASE`。

### 上生产前要改的

| 现在 | 生产建议 |
|---|---|
| checkpoint 10 秒，演示能快点看到结果 | 1～5 分钟，减少小文件。`sql.rewind.seconds` 同步调大 |
| Kafka 没有加密和认证 | 开启 TLS 和认证 |
| 1 个 NAT 网关 | 每个可用区一个 |
| S3 桶 `force_destroy = true` | 去掉，防止误删数据 |
| 没有小文件合并和快照过期 | 定期执行 Iceberg 的合并和过期任务 |
| 告警只写进审计表 | 接入你的告警系统 |
| Terraform 状态存本机 | 放到远端 |

## 6. 删除

```bash
./deploy.sh destroy
```

会删除**全部资源和数据**，包括 S3 桶里的内容。Terraform 会再次要求输入 `yes`。

这条命令尚未实测。完成后请到控制台确认没有残留的 EC2、EBS 卷和 NAT 网关。如果 VPC 删不掉，多半是账号级服务（如 GuardDuty）在里面留了网络端点，手动删掉后重跑。

## 7. 常见问题

| 现象 | 原因和处理 |
|---|---|
| `kubectl` 连接超时 | 你的出口 IP 变了。更新 `api_allowed_cidrs`，重跑 `./deploy.sh infra` |
| Terraform 报账号不允许 | 当前登录的账号和 `account_id` 不一致 |
| 创建弹性 IP 失败 | 该区域弹性 IP 配额用完，申请提升或释放一个 |
| `helm` 下载失败 | 网络访问不到 `quay.io` 或 `archive.apache.org`，重试或配置代理 |
| 作业 Pod 反复重启 | `kubectl -n lake logs deploy/<作业名> --previous` |
