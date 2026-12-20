"""Maintenance du lakehouse et durées de conservation (RGPD : limitation de la conservation).

- Bronze : les données brutes de plus de BRONZE_RETENTION_DAYS jours (temps d'ingestion) sont supprimées.
- Quarantaine : QUARANTINE_RETENTION_DAYS jours.
- OPTIMIZE (compactage des petits fichiers produits par le streaming) sur les tables les plus lues.
- VACUUM avec la rétention par défaut (7 jours) : le time travel reste court, et les lignes supprimées disparaissent
  aussi des anciens fichiers, 7 jours après leur suppression.
"""
import os

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from spark.common import lake, spark_session

BRONZE_DAYS = int(os.environ.get("BRONZE_RETENTION_DAYS", "90"))
QUARANTINE_DAYS = int(os.environ.get("QUARANTINE_RETENTION_DAYS", "30"))
VACUUM_HOURS = 168


def main():
    spark = spark_session("shoppulse-maintenance", driver_memory="2g")
    for (layer, name), days in [(("bronze", "events"), BRONZE_DAYS), (("bronze", "cdc"), BRONZE_DAYS),
                                (("silver", "events_quarantine"), QUARANTINE_DAYS)]:
        p = lake(layer, name)
        if DeltaTable.isDeltaTable(spark, p):
            t = DeltaTable.forPath(spark, p)
            t.delete(F.col("ingestion_ts") < F.expr(f"current_timestamp() - INTERVAL {days} DAYS"))
            t.vacuum(VACUUM_HOURS)
            print(f"rétention {days} j appliquée sur {layer}/{name}")

    for layer, name in [("gold", "sessions"), ("gold", "ml_features"), ("gold", "session_scores"),
                        ("gold", "live_scores")]:
        p = lake(layer, name)
        if DeltaTable.isDeltaTable(spark, p):
            m = DeltaTable.forPath(spark, p).optimize().executeCompaction().select("metrics").first()[0]
            print(f"OPTIMIZE {layer}/{name} : {m['numFilesRemoved']} fichiers -> {m['numFilesAdded']}")
            DeltaTable.forPath(spark, p).vacuum(VACUUM_HOURS)


if __name__ == "__main__":
    main()
