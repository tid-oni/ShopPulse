"""Compare la logique v1 (gold/sessions) et la logique rejouée (gold/sessions_<version>).

Démonstration Kappa : après un changement de règle (seuil d'inactivité 30 -> 15 min), le rejeu du
journal Kafka recalcule tout l'historique ; on mesure l'effet sur les indicateurs.
Usage : python -m spark.jobs.compare_versions [--version v2]
"""
import argparse
import json
import os

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from spark.common import lake, spark_session


def summary(df):
    r = df.agg(
        F.count(F.lit(1)).alias("sessions"),
        F.round(F.avg(F.col("converted").cast("double")), 4).alias("taux_conversion"),
        F.round(F.sum(F.col("abandoned").cast("int")) / F.sum((F.col("n_carts") > 0).cast("int")), 4)
        .alias("taux_abandon_panier"),
        F.round(F.avg("duration_s"), 1).alias("duree_moyenne_s"),
        F.round(F.sum("revenue"), 2).alias("chiffre_affaires"),
        F.min("session_start").alias("debut"), F.max("session_start").alias("fin"),
    ).first().asDict()
    return {k: (str(v) if k in ("debut", "fin") else v) for k, v in r.items()}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--version", default="v2")
    args = ap.parse_args()
    spark = spark_session("shoppulse-compare", driver_memory="2g")
    v1 = spark.read.format("delta").load(lake("gold", "sessions"))
    closed = lake("gold", "sessions_fin_de_flux")
    if DeltaTable.isDeltaTable(spark, closed):
        # le rejeu n'émet que les sessions clôturées par le filigrane : on écarte de v1 celles que le DAG a
        # ajoutées en fin de flux (spark.jobs.close_open_sessions), sinon v2 semblerait perdre des achats
        v1 = v1.join(spark.read.format("delta").load(closed).select("user_session", "session_start"),
                     ["user_session", "session_start"], "left_anti")
    v2 = spark.read.format("delta").load(lake("gold", f"sessions_{args.version}"))
    # même période de temps simulé pour une comparaison juste
    end = min(v1.agg(F.max("session_start")).first()[0], v2.agg(F.max("session_start")).first()[0])
    out = {"periode_jusqu_a": str(end),
           "v1": summary(v1.where(F.col("session_start") <= end)),
           args.version: summary(v2.where(F.col("session_start") <= end))}
    print(json.dumps(out, indent=2, ensure_ascii=False))
    os.makedirs("/opt/shoppulse/resultats", exist_ok=True)
    with open(f"/opt/shoppulse/resultats/rejeu_{args.version}.json", "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2, ensure_ascii=False)


if __name__ == "__main__":
    main()
