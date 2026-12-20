# Image unique ShopPulse : Airflow + Spark (local) + Delta + Great Expectations + MLflow.
# Utilisée par : airflow, streaming (pipeline Kappa), producer (simulateur), mlflow, jobs batch.
FROM apache/airflow:2.10.5-python3.11

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow
COPY requirements.txt /tmp/requirements.txt
# pyspark (317 Mo) est pris dans wheels/ s'il y a été téléchargé d'avance, sinon sur PyPI
COPY wheels/ /tmp/wheels/
RUN pip install --no-cache-dir --retries 10 --timeout 120 "apache-airflow==2.10.5" \
      $(ls /tmp/wheels/pyspark-*.tar.gz 2>/dev/null || echo "pyspark==3.5.3") \
 && pip install --no-cache-dir --retries 10 --timeout 120 "apache-airflow==2.10.5" -r /tmp/requirements.txt

# Connecteurs Spark : Delta Lake, Kafka, S3A (MinIO), JDBC PostgreSQL
# (copiés depuis jars/ s'ils ont été pré-téléchargés, sinon récupérés sur Maven Central)
COPY jars/ /tmp/jars/
RUN set -e; \
    JARS=$(python -c "import pyspark,os;print(os.path.join(os.path.dirname(pyspark.__file__),'jars'))"); \
    M=https://repo1.maven.org/maven2; \
    cd "$JARS"; \
    for u in \
      io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar \
      io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar ; \
    do f=$(basename "$u"); \
       if [ -s "/tmp/jars/$f" ]; then cp "/tmp/jars/$f" .; else curl -fsSLO --retry 5 "$M/$u"; fi; \
    done

# Répertoire des checkpoints streaming (volume nommé) : doit appartenir à l'utilisateur airflow
USER root
RUN apt-get update && apt-get install -y --no-install-recommends procps && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /checkpoints && chown -R airflow:0 /checkpoints
USER airflow

ENV PYTHONPATH=/opt/shoppulse
WORKDIR /opt/shoppulse

# Processeurs ARM (Mac à puce Apple) : Java y est installé sous un autre nom ; ce lien garde le même JAVA_HOME
USER root
RUN [ -d "$JAVA_HOME" ] || ln -s "$(dirname "$(dirname "$(readlink -f /usr/bin/java)")")" "$JAVA_HOME"
USER airflow
