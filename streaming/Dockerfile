FROM python:3.11-slim
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-21-jdk-headless ca-certificates procps curl && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64

RUN pip install --no-cache-dir \
    pyspark==3.5.1 \
    pandas==2.2.3 \
    numpy==1.26.4 \
    langdetect==1.0.9 \
    PyMySQL==1.1.1

# JARs utiles en local (on reste offline-friendly)
RUN mkdir -p /app/jars && \
    curl -fsSL -o /app/jars/spark-sql-kafka-0-10_2.12-3.5.1.jar \
      https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar && \
    curl -fsSL -o /app/jars/spark-token-provider-kafka-0-10_2.12-3.5.1.jar \
      https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar && \
    curl -fsSL -o /app/jars/kafka-clients-3.4.1.jar \
      https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar && \
    curl -fsSL -o /app/jars/mariadb-java-client-3.5.6.jar \
      https://repo1.maven.org/maven2/org/mariadb/jdbc/mariadb-java-client/3.5.6/mariadb-java-client-3.5.6.jar && \
    curl -fsSL -o /app/jars/hadoop-aws-3.3.2.jar \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.2/hadoop-aws-3.3.2.jar && \
    curl -fsSL -o /app/jars/aws-java-sdk-bundle-1.12.262.jar \
      https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

# ⚠️ Correctif: ajouter commons-pool2 dans le classpath Spark (corrige GenericKeyedObjectPoolConfig)
ENV PYSPARK_JARS_DIR=/usr/local/lib/python3.11/site-packages/pyspark/jars
RUN curl -fsSL -o $PYSPARK_JARS_DIR/commons-pool2-2.12.0.jar \
      https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar

COPY jobs /app/jobs
