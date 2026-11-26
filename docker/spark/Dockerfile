# Image unique pour Spark Master, Workers, Jupyter et History Server.
# Une seule image => même version de Python côté driver et côté executors,
# et mêmes jars (Kafka, Delta, S3A, GraphFrames) partout.
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

ARG SPARK_VERSION=3.5.3
ARG SCALA_BINARY=2.12
ARG DELTA_VERSION=3.2.0
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_VERSION=1.12.262
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG GRAPHFRAMES_VERSION=0.8.3-spark3.5-s_2.12

RUN apt-get update \
 && apt-get install -y --no-install-recommends curl python3-pip procps \
 && rm -rf /var/lib/apt/lists/*

# Jars pré-téléchargés (pas de --packages au runtime => démarrage reproductible, hors-ligne)
RUN set -eux; cd /opt/spark/jars; M=https://repo1.maven.org/maven2; \
    curl -fsSLO $M/org/apache/spark/spark-sql-kafka-0-10_${SCALA_BINARY}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_BINARY}-${SPARK_VERSION}.jar; \
    curl -fsSLO $M/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_BINARY}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_BINARY}-${SPARK_VERSION}.jar; \
    curl -fsSLO $M/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar; \
    curl -fsSLO $M/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar; \
    curl -fsSLO $M/io/delta/delta-spark_${SCALA_BINARY}/${DELTA_VERSION}/delta-spark_${SCALA_BINARY}-${DELTA_VERSION}.jar; \
    curl -fsSLO $M/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar; \
    curl -fsSLO $M/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar; \
    curl -fsSLO $M/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar; \
    curl -fsSLO https://repos.spark-packages.org/graphframes/graphframes/${GRAPHFRAMES_VERSION}/graphframes-${GRAPHFRAMES_VERSION}.jar

# Le jar GraphFrames contient aussi le module Python "graphframes" : on l'ajoute au PYTHONPATH.
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/opt/spark/jars/graphframes-0.8.3-spark3.5-s_2.12.jar
ENV PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    PATH=/opt/spark/bin:/opt/spark/sbin:$PATH

COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt \
 && pip3 install --no-cache-dir --no-deps delta-spark==${DELTA_VERSION}

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY log4j2.properties /opt/spark/conf/log4j2.properties

RUN ln -sf /usr/bin/python3 /usr/local/bin/python \
 && mkdir -p /opt/spark-events /home/work && chmod 777 /opt/spark-events /home/work
WORKDIR /home/work
