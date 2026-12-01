FROM maven:3.9.9-eclipse-temurin-17 AS dependencies
WORKDIR /build
COPY jvm/pom.xml ./pom.xml
RUN mvn -B -ntp dependency:copy-dependencies \
    -DincludeArtifactIds=iceberg-flink-runtime-1.20,hadoop-client-api,hadoop-client-runtime \
    -DoutputDirectory=/flink-libs

FROM flink:1.20.1-java17
# Hadoop installs JVM-wide hooks. Load Hadoop/Iceberg once from the service
# classpath instead of retaining a copy of each job's releasable classloader.
COPY --from=dependencies /flink-libs/*.jar /opt/flink/lib/
