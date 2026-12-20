# Kloud Kart's Spark runtime: the official Apache Spark image, plus the jars
# the lab needs, baked in so nothing is downloaded when the job starts.
#
#   Spark 4.1.3, Scala 2.13, Java 17, Python 3 (apache/spark official image)
#   PostgreSQL JDBC driver 42.7.13        -> writing to the analytics database
#   spark-sql-kafka-0-10 4.1.3 + deps     -> the optional Kafka/Redpanda path
#
# The connector version must match the Spark version exactly. If you change
# the base image tag, change SPARK_VERSION and re-check the kafka-clients and
# commons-pool2 versions in that release's spark-sql-kafka POM.

FROM apache/spark:4.1.3-scala2.13-java17-python3-ubuntu

ARG SPARK_VERSION=4.1.3
ARG MAVEN=https://repo1.maven.org/maven2

USER root

# Each jar is checked against the SHA-1 Maven Central publishes for it.
RUN set -eux; cd /opt/spark/jars; \
    fetch() { curl -fsSL -o "$(basename "$1")" "$MAVEN/$1"; \
              echo "$2  $(basename "$1")" | sha1sum -c -; }; \
    fetch org/postgresql/postgresql/42.7.13/postgresql-42.7.13.jar \
          a6e1bd21b412d6ffb3df23cd13d507bc2cc9e37d; \
    fetch org/apache/spark/spark-sql-kafka-0-10_2.13/${SPARK_VERSION}/spark-sql-kafka-0-10_2.13-${SPARK_VERSION}.jar \
          fa6f5869ac9f8f183e1941e0a8faae6257fd1ca2; \
    fetch org/apache/spark/spark-token-provider-kafka-0-10_2.13/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.13-${SPARK_VERSION}.jar \
          3903171bdc843d9560916a91ada4ecf9d10db1e7; \
    fetch org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar \
          86ca079953ed5606257ff298c24666b26da6985b; \
    fetch org/apache/commons/commons-pool2/2.12.1/commons-pool2-2.12.1.jar \
          e5c7b6c9f5a4b59be2bba213fbec70b413376fc1; \
    chmod 644 /opt/spark/jars/*.jar

# psycopg lets a foreachBatch function run SQL (e.g. INSERT ... ON CONFLICT)
# that the plain JDBC writer can't express. kafka-python is what the generator
# needs for --sink kafka, and what the queue-swap proof reads the topic with, so
# both run in this container instead of needing it on the host.
RUN pip install --no-cache-dir "psycopg[binary]==3.3.6" "kafka-python==3.0.11"

RUN mkdir -p /opt/kloudkart/landing /opt/kloudkart/checkpoints /opt/kloudkart/jobs \
    && chown -R spark:spark /opt/kloudkart

ENV PATH="/opt/spark/bin:${PATH}"

USER spark
WORKDIR /opt/kloudkart
