FROM flink:1.19

# Connectors the SQL job needs, in builds made for Flink 1.19.
ARG MAVEN=https://repo1.maven.org/maven2
ARG KAFKA_CONNECTOR_VERSION=3.2.0-1.19
ARG JDBC_CONNECTOR_VERSION=3.2.0-1.19
ARG POSTGRES_DRIVER_VERSION=42.7.4

RUN set -eux; \
    wget -nv -P /opt/flink/lib \
      "${MAVEN}/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar" \
      "${MAVEN}/org/apache/flink/flink-connector-jdbc/${JDBC_CONNECTOR_VERSION}/flink-connector-jdbc-${JDBC_CONNECTOR_VERSION}.jar" \
      "${MAVEN}/org/postgresql/postgresql/${POSTGRES_DRIVER_VERSION}/postgresql-${POSTGRES_DRIVER_VERSION}.jar"; \
    chown flink:flink /opt/flink/lib/*.jar

# Checkpoint directory. The named volume mounted here takes over this ownership,
# so the flink user can write checkpoints into it.
RUN mkdir -p /flink-checkpoints && chown flink:flink /flink-checkpoints
