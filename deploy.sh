#!/bin/bash
# 部署到 AWS。用法：./deploy.sh help
set -euo pipefail
cd "$(dirname "$0")"
STRIMZI=1.4.0
FLINK_OPERATOR=1.16.1
# 单独的 kubeconfig，不影响你本机已有的集群配置
export KUBECONFIG="$PWD/.kubeconfig" AWS_PAGER=""

out() { terraform -chdir=infra output -raw "$1"; }
env_load() {
  NAME=$(out name); REGION=$(out region); BUCKET=$(out bucket); DB_PREFIX=$(out db_prefix)
  REPO=$(out image_repo); ROLE=$(out flink_role_arn); ARCH=$(out node_arch)
  [ -f .image-tag ] && IMAGE="$REPO:$(cat .image-tag)" || IMAGE=""
  SQL_FILES=$(cd sql && ls *.sql)
  [ -f "$KUBECONFIG" ] || aws eks update-kubeconfig --region "$REGION" --name "$NAME" --kubeconfig "$KUBECONFIG" >/dev/null
}
render() {
  sed -e "s|\${IMAGE}|$IMAGE|g" -e "s|\${BUCKET}|$BUCKET|g" -e "s|\${DB_PREFIX}|$DB_PREFIX|g" \
    -e "s|\${SQL_JOBS}|$(echo $SQL_FILES)|g" -e "s|\${JOB_NAME}|${JOB_NAME:-}|g" \
    -e "s|\${JOB_ARGS}|${JOB_ARGS:-}|g" -e "s|\${UPGRADE_MODE}|${UPGRADE_MODE:-}|g" "$1"
}
job_name() { echo "sql-$(basename "$1" .sql | tr _ -)"; }  # 20_ods_orders.sql → sql-20-ods-orders

infra() { terraform -chdir=infra init -input=false; terraform -chdir=infra apply; }

operators() {
  kubectl create namespace kafka --dry-run=client -o yaml | kubectl apply -f -
  kubectl create namespace lake --dry-run=client -o yaml | kubectl apply -f -
  helm upgrade --install strimzi oci://quay.io/strimzi-helm/strimzi-kafka-operator --version $STRIMZI \
    --namespace kafka --wait --timeout 5m
  # webhook 只做提交前校验，关掉就不需要装 cert-manager
  helm upgrade --install flink-operator \
    "https://archive.apache.org/dist/flink/flink-kubernetes-operator-$FLINK_OPERATOR/flink-kubernetes-operator-$FLINK_OPERATOR-helm.tgz" \
    --namespace flink-operator --create-namespace --wait --timeout 5m \
    --set webhook.create=false --set 'watchNamespaces={lake}' \
    --set-string "jobServiceAccount.annotations.eks\.amazonaws\.com/role-arn=$ROLE"
}

kafka() {
  kubectl apply -f k8s/kafka.yaml
  kubectl -n kafka wait kafka/lake --for=condition=Ready --timeout=10m
  kubectl -n kafka wait kafkatopic --all --for=condition=Ready --timeout=3m
}

image() {  # 在 EKS 里构建：本机只上传源码，不需要 Java、Maven，也不用管 CPU 架构
  local tag; tag=$(date +%Y%m%d-%H%M%S)
  kubectl create namespace build --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  docker buildx inspect "$NAME" >/dev/null 2>&1 || docker buildx create --name "$NAME" --driver kubernetes \
    --driver-opt "namespace=build,requests.cpu=500m,requests.memory=2Gi" >/dev/null
  aws ecr get-login-password --region "$REGION" | docker login --username AWS --password-stdin "${REPO%%/*}"
  docker buildx build --builder "$NAME" --platform "linux/$ARCH" --provenance=false -f docker/Dockerfile -t "$REPO:$tag" --push .
  echo "$tag" > .image-tag; IMAGE="$REPO:$tag"
}

config() {
  local d; d=$(mktemp -d)
  render conf/cluster.properties > "$d/cluster.properties"; cp conf/ddl-policy.yaml "$d/"
  kubectl -n lake create configmap poc-conf --from-file="$d" --dry-run=client -o yaml | kubectl apply -f -
  kubectl -n lake create configmap poc-sql --from-file=sql --dry-run=client -o yaml | kubectl apply -f -
  rm -r "$d"
}

jobs() {
  [ -n "$IMAGE" ] || { echo "先执行 ./deploy.sh image"; exit 1; }
  config
  JOB_NAME=policy JOB_ARGS='[policy, /opt/poc/conf/cluster.properties]' UPGRADE_MODE=last-state render k8s/flink-job.yaml | kubectl apply -f -
  for f in $SQL_FILES; do
    # append 的作业靠状态保证不重复；upsert 的作业按主键覆盖，从 Kafka 重读即可
    local mode=stateless; head -1 "sql/$f" | grep -q 'mode: append' && mode=last-state
    JOB_NAME=$(job_name "$f") JOB_ARGS="[sql, /opt/poc/conf/cluster.properties, $f]" UPGRADE_MODE=$mode render k8s/flink-job.yaml | kubectl apply -f -
  done
  render k8s/schema-watcher.yaml | kubectl apply -f -
  kubectl -n lake rollout restart deploy/schema-watcher >/dev/null  # 让它读到新增的 SQL 文件
  kubectl -n lake rollout status deploy/schema-watcher --timeout=5m
}

restart() {  # 重启一个作业：配置、策略或 SQL 改了之后用
  config
  local n; n=$(kubectl -n lake get flinkdeployment "$1" -o 'jsonpath={.spec.restartNonce}')
  # 标记 = 表结构版本 × 1000 + 手动重启次数，前半部分由 schema-watcher 维护
  kubectl -n lake patch flinkdeployment "$1" --type merge -p "{\"spec\":{\"restartNonce\":$(( ${n:-0} + 1 ))}}"
}

status() {
  kubectl -n kafka get pods -o wide | cut -c1-110
  echo; kubectl -n lake get flinkdeployment -o custom-columns='作业:.metadata.name,状态:.status.jobStatus.state,生命周期:.status.lifecycleState,重启标记:.spec.restartNonce'
  echo; kubectl -n lake get pods
}

destroy() {
  kubectl -n lake delete flinkdeployment --all --timeout=5m || true
  kubectl -n kafka delete kafka,kafkanodepool,kafkatopic --all --timeout=5m || true
  kubectl -n kafka wait pvc --all --for=delete --timeout=3m || true
  docker buildx rm "$NAME" || true
  helm -n flink-operator uninstall flink-operator || true
  helm -n kafka uninstall strimzi || true
  terraform -chdir=infra destroy
  rm -f .kubeconfig .image-tag
}

case "${1:-help}" in
  infra) infra ;;
  operators | kafka | image | config | jobs | status | destroy) env_load; "$1" ;;
  restart) env_load; restart "${2:?要重启的作业名，如 policy 或 sql-20-ods-orders}" ;;
  all) infra; env_load; operators; kafka; image; jobs; status ;;
  *) cat <<'H'
./deploy.sh infra       创建 VPC、EKS、S3、Glue、IAM、ECR（约 12 分钟）
./deploy.sh operators   安装 Strimzi（Kafka）和 Flink Kubernetes Operator
./deploy.sh kafka       创建 Kafka 集群和 3 个 topic
./deploy.sh image       在 EKS 里构建镜像并推到 ECR
./deploy.sh jobs        部署策略作业、4 个 Flink SQL 作业和 schema-watcher
./deploy.sh all         依次执行上面全部
./deploy.sh status      查看运行状态
./deploy.sh restart 作业名   更新配置并重启一个作业
./deploy.sh destroy     删除全部资源和数据
H
  ;;
esac
