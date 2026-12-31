#!/bin/bash
# 在 EKS 上演示。先用 ./deploy.sh all 部署好。用法见 demo/demo.sh help
set -euo pipefail
cd "$(dirname "$0")/.."
export KUBECONFIG="$PWD/.kubeconfig" AWS_PAGER=""
[ -f "$KUBECONFIG" ] || { echo "还没部署，先执行 ./deploy.sh all"; exit 1; }
STATE=.demo-state; mkdir -p $STATE

title() { case "$1" in
  01*) echo "初始化：建表并写入订单 1、2、3" ;;
  02*) echo "普通数据变更：订单 1 改为 PAID，订单 2 删除" ;;
  03*) echo "【例 2】上游加列 coupon" ;;
  04*) echo "【例 2】上游把 amount 从 int 改成 bigint" ;;
  05*) echo "【例 2】上游删列 status → 数仓保留该列" ;;
  06*) echo "【例 2】上游把 coupon 改名为 coupon_code → 新增新列，保留旧列" ;;
  07*) echo "【例 2】上游把 amount 改成 varchar（不兼容）→ 新增 amount_v2" ;;
  08*) echo "上游 DROP PARTITION 清理历史 → 数仓保留" ;;
  09*) echo "上游 TRUNCATE → 数仓保留" ;;
  10*) echo "【例 1】上游 DROP TABLE → 数仓表和数据都保留" ;;
  11*) echo "删表后又建同名表 → 暂停 orders，不覆盖旧订单；users 表照常写入" ;;
esac; }

inspect() {  # 在 schema-watcher 的 Pod 里读 Glue + S3
  kubectl -n lake exec deploy/schema-watcher -- java -Xmx400m -cp '/opt/flink/usrlib/*:/opt/flink/lib/*' \
    poc.ddl.Inspect /opt/poc/conf/cluster.properties "$@" 2>$STATE/inspect.err ||
    { echo "查看失败："; tail -20 $STATE/inspect.err; return 1; }
}
broker() { kubectl -n kafka exec -i lake-broker-0 -c kafka -- "$@"; }
athena() {
  local wg region id st; wg=$(terraform -chdir=infra output -raw name); region=$(terraform -chdir=infra output -raw region)
  id=$(aws athena start-query-execution --region "$region" --work-group "$wg" --query-string "$1" --query QueryExecutionId --output text)
  while st=$(aws athena get-query-execution --region "$region" --query-execution-id "$id" --query QueryExecution.Status.State --output text); do
    case $st in SUCCEEDED) break ;; FAILED | CANCELLED)
      aws athena get-query-execution --region "$region" --query-execution-id "$id" --query QueryExecution.Status.StateChangeReason --output text; return 1 ;; esac
    sleep 1
  done
  aws athena get-query-results --region "$region" --query-execution-id "$id" --output json | python3 -c '
import json,sys
for r in json.load(sys.stdin)["ResultSet"]["Rows"]: print("  " + " | ".join(c.get("VarCharValue","null") for c in r["Data"]))'
}

next() {
  local files=(demo/scenarios/*.jsonl) i from to f
  i=$(cat $STATE/step 2>/dev/null || echo 0); from=$(cat $STATE/offset 2>/dev/null || echo 0)
  [ "$i" -lt ${#files[@]} ] || { echo "全部步骤已完成"; return 1; }
  f=${files[$i]}; to=$((from + $(wc -l < "$f")))
  echo; echo "════ 第 $((i + 1))/${#files[@]} 步：$(title "$(basename "$f")")"
  python3 -c '
import json,sys
for l in open(sys.argv[1]):
    m=json.loads(l)
    print("  上游", m["sql"] or "%s %s %s" % (m["type"], m["table"], json.dumps(m["data"],ensure_ascii=False)))' "$f"
  broker bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic canal-trade < "$f" >/dev/null
  echo $((i + 1)) > $STATE/step; echo "$to" > $STATE/offset
  echo; inspect step "$from" || return 2
  if [[ "$f" == *11-* ]]; then echo; echo "users 表："; inspect ods.trade_users id; fi
}

reset() {  # 清空演示数据，回到第 1 步之前。只删本工程的 Flink 作业、topic、Glue 表和 S3 文件
  local bucket region db t
  bucket=$(terraform -chdir=infra output -raw bucket); region=$(terraform -chdir=infra output -raw region); db=$(terraform -chdir=infra output -raw db_prefix)
  echo "停止 Flink 作业..."; kubectl -n lake delete flinkdeployment --all --timeout=5m >/dev/null
  kubectl -n lake delete deploy schema-watcher --ignore-not-found >/dev/null
  echo "重建 topic..."; kubectl -n kafka delete kafkatopic --all --timeout=3m >/dev/null
  for g in $(broker bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list | grep -E '^(ddl-policy|sql-)'); do
    broker bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --delete --group "$g" >/dev/null; done
  echo "删除 Iceberg 表..."
  for d in raw ods ops; do for t in $(aws glue get-tables --region "$region" --database-name "${db}_$d" --query 'TableList[].Name' --output text); do
    aws glue delete-table --region "$region" --database-name "${db}_$d" --name "$t"; done; done
  aws s3 rm --recursive --only-show-errors "s3://$bucket/warehouse/"; aws s3 rm --recursive --only-show-errors "s3://$bucket/flink/"
  rm -rf $STATE
  ./deploy.sh kafka >/dev/null; ./deploy.sh jobs >/dev/null
  echo "已重置，约 1 分钟后作业就绪（./deploy.sh status）"
}

case "${1:-help}" in
  reset) reset ;;
  next) next ;;
  all) while next; do :; done ;;
  orders) inspect ods.trade_orders id ;;
  users) inspect ods.trade_users id ;;
  audit) inspect ops.ddl_audit kafka_offset source_table,event,action,alert,detail,ddl_sql ;;
  raw) inspect raw.canal_events kafka_offset kafka_offset,source_table,type,is_ddl,payload | cut -c1-200 ;;
  topic) broker bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic "${2:?topic 名}" --from-beginning --timeout-ms 8000 2>/dev/null || true ;;
  sql) kubectl -n lake logs "deploy/${2:-sql-20-ods-orders}" -c flink-main-container | awk '/提交 SQL 作业/{b=""; on=1} on{b=b $0 "\n"} /^FROM /{on=0} END{printf "%s", b}' | grep -v '^--' ;;
  watcher) kubectl -n lake logs deploy/schema-watcher | grep SchemaWatcher ;;
  crash) kubectl -n lake delete pod -l type=flink-native-kubernetes --grace-period=0 --force 2>/dev/null
    echo "已强制删除全部 Flink Pod（JobManager 和 TaskManager），Kubernetes 会重新拉起。继续 demo/demo.sh next" ;;
  athena) athena "${2:?SQL}" ;;
  *) cat <<'H'
demo/demo.sh next      执行下一步，等数据落表后显示数仓表和审计记录（共 11 步）
demo/demo.sh all       自动跑完剩余步骤
demo/demo.sh orders | users | audit | raw    查看 Iceberg 表
demo/demo.sh topic 名  查看 Kafka topic 里的消息
demo/demo.sh sql       查看订单 SQL 作业当前实际执行的 SQL（字段已展开）
demo/demo.sh watcher   查看 schema-watcher 触发过哪些重启
demo/demo.sh crash     强制删掉全部 Flink Pod，验证不丢不重
demo/demo.sh reset     清空演示数据，从头再来
demo/demo.sh athena 'SQL'   用 Athena 查询，和 Flink 无关的第二种读法
H
  ;;
esac
