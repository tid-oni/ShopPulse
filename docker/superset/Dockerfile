# Superset + pilotes : PostgreSQL (absent de l'image officielle 4.1) et PyHive pour le serveur Thrift Spark SQL
FROM apache/superset:4.1.2
USER root
RUN pip install --no-cache-dir --retries 10 psycopg2-binary==2.9.10 pyhive==0.7.0 thrift==0.20.0
USER superset
