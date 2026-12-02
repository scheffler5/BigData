# Imagem única do cluster: Java 11 + Hadoop (HDFS/YARN) + Spark + Python
FROM eclipse-temurin:11-jdk-jammy

ARG HADOOP_VERSION=3.4.1
ARG SPARK_VERSION=3.5.6

RUN apt-get update && apt-get install -y --no-install-recommends curl python3 python3-pip procps unzip \
 && rm -rf /var/lib/apt/lists/*

# downloads oficiais, conferidos pelo SHA-512 publicado pela Apache
RUN set -eux; cd /tmp; \
    for u in "https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz" \
             "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz"; do \
      f="${u##*/}"; curl -fSL --retry 8 --retry-all-errors -C - -o "$f" "$u"; \
      want="$(curl -fsSL --retry 8 "$u.sha512" | grep -oiE '[0-9a-f]{128}' | head -1)"; \
      echo "$want  $f" | sha512sum -c -; \
      tar -xzf "$f" -C /opt; rm "$f"; \
    done; \
    mv /opt/hadoop-${HADOOP_VERSION} /opt/hadoop; mv /opt/spark-${SPARK_VERSION}-bin-hadoop3 /opt/spark; \
    rm -rf /opt/hadoop/share/doc

ENV HADOOP_HOME=/opt/hadoop HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop YARN_CONF_DIR=/opt/hadoop/etc/hadoop \
    SPARK_HOME=/opt/spark PYSPARK_PYTHON=/usr/bin/python3 \
    PATH=/opt/hadoop/bin:/opt/hadoop/sbin:/opt/spark/bin:$PATH

COPY conf/*.xml /opt/hadoop/etc/hadoop/
COPY conf/spark-defaults.conf /opt/spark/conf/
RUN echo "export JAVA_HOME=${JAVA_HOME}" >> /opt/hadoop/etc/hadoop/hadoop-env.sh \
 && useradd -m -u 1000 hadoop \
 && mkdir -p /data/nn /data/dn /data/landing /data/yarn /opt/hadoop/logs \
 && chown -R hadoop:hadoop /data /opt/hadoop/logs
RUN pip3 install --no-cache-dir pandas pyarrow
USER hadoop
WORKDIR /home/hadoop
