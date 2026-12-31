# 第一段：编译。依赖和代码分开，改代码时不用重新下载依赖
FROM maven:3.9-eclipse-temurin-11 AS build
WORKDIR /src
COPY pom.xml .
RUN mvn -q -B dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=/deps && mvn -q -B dependency:go-offline
COPY src/main src/main
RUN mvn -q -B package -DskipTests -Dmaven.test.skip=true

# 第二段：Flink 官方镜像 + 依赖 + 本工程的 jar
FROM flink:1.20.6-scala_2.12-java11
# checkpoint 写 S3 用的文件系统插件；和 Iceberg 的 S3FileIO 是两回事，互不影响
RUN mkdir -p /opt/flink/plugins/s3 && cp /opt/flink/opt/flink-s3-fs-hadoop-*.jar /opt/flink/plugins/s3/
# 依赖：Kafka 连接器、Iceberg（含 S3FileIO、GlueCatalog）等
COPY --from=build --chown=flink:flink /deps/ /opt/flink/usrlib/
COPY --from=build --chown=flink:flink /src/target/canal-iceberg-ddl-1.0.jar /opt/flink/usrlib/canal-iceberg-ddl.jar
