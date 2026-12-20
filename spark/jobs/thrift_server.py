"""Serveur Spark Thrift (JDBC/ODBC, protocole HiveServer2) : le cube Gold interrogé directement en Spark SQL.

Superset s'y connecte en `hive://thrift:10000/gold` (pilote PyHive) en plus de la base PostgreSQL
« serving » : les requêtes lisent les tables Delta du lakehouse, sans copie.

- Métastore Hive embarqué (Derby) dans le conteneur : il ne contient que des pointeurs vers les tables Delta
  (CREATE TABLE ... USING DELTA LOCATION 's3a://lakehouse/...'), reconstruits à chaque démarrage.
- Minimisation (RGPD) : seule la couche Gold est exposée ; Bronze et Silver restent réservées aux jobs.
- Les tables créées après le démarrage (ex. sessions_v2, live_scores) sont enregistrées au fil de l'eau.

    python -m spark.jobs.thrift_server
"""
import logging
import os
import time

from delta.tables import DeltaTable

from spark.common import lake, spark_session

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("thrift")

DATABASE = "gold"
TABLES = ["cube_sales", "kpi_daily", "kpi_hourly", "top_products", "sessions", "session_scores",
          "sessions_v2", "live_scores"]
PORT = int(os.environ.get("THRIFT_PORT", "10000"))
REFRESH_S = int(os.environ.get("THRIFT_REFRESH_S", "300"))


def register(spark) -> list:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DATABASE} COMMENT 'Couche Gold ShopPulse (Delta, MinIO)'")
    done = []
    for t in TABLES:
        path = lake("gold", t)
        try:
            if not DeltaTable.isDeltaTable(spark, path):
                continue
        except Exception:
            continue
        spark.sql(f"CREATE TABLE IF NOT EXISTS {DATABASE}.{t} USING DELTA LOCATION '{path}'")
        done.append(t)
    return done


def main():
    spark = spark_session("shoppulse-thrift", driver_memory="1536m", hive=True, extra={
        "spark.sql.hive.thriftServer.singleSession": "true",   # même catalogue pour toutes les connexions
        "spark.hadoop.hive.server2.thrift.port": str(PORT),
        "spark.hadoop.hive.server2.thrift.bind.host": "0.0.0.0",
        "spark.hadoop.hive.server2.authentication": "NOSASL",    # réseau Docker interne, comptes = Superset
        "spark.hadoop.hive.server2.enable.doAs": "false",
    })
    log.info("tables Gold enregistrées : %s", register(spark))
    jvm = spark.sparkContext._jvm
    jvm.org.apache.spark.sql.hive.thriftserver.HiveThriftServer2.startWithContext(spark._jsparkSession.sqlContext())
    log.info("serveur Thrift Spark SQL à l'écoute sur le port %s (base %s)", PORT, DATABASE)
    while True:  # nouvelles tables Delta (rejeu v2, scoring temps réel...) visibles sans redémarrage
        time.sleep(REFRESH_S)
        try:
            register(spark)
        except Exception as exc:
            log.warning("rafraîchissement du catalogue impossible : %s", exc)


if __name__ == "__main__":
    main()
