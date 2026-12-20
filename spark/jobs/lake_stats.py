"""Chiffres clés du lakehouse -> resultats/chiffres_cles.json (source unique pour rapport et slides).

Vérifie aussi l'exactement-une-fois (aucun event_id en double dans silver/events) et l'absence de perte
(chaque event_id de Bronze se retrouve en Silver ou en quarantaine).
Tous les chiffres cités dans le README, le rapport et les slides doivent venir de ce fichier.
"""
import datetime as dt
import ast
import json
import os

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from spark.common import lake, s3_client, spark_session

TABLES = [("bronze", "events"), ("bronze", "cdc"), ("silver", "events"), ("silver", "events_quarantine"),
          ("silver", "customers"), ("silver", "orders"), ("gold", "sessions"), ("gold", "sessions_v2"),
          ("gold", "ml_features"), ("gold", "session_scores"), ("gold", "cube_sales"), ("gold", "kpi_daily"),
          ("gold", "live_scores"), ("quality", "ge_results"), ("governance", "erasure_log")]
RES = "/opt/shoppulse/resultats"


def is_delta(spark, p):
    try:
        return DeltaTable.isDeltaTable(spark, p)
    except Exception:
        return False


def bucket_content(bucket="lakehouse"):
    """Objets et volume par couche, lus par l'API S3 de MinIO (fichiers Delta et journaux compris)."""
    s3 = s3_client()
    out = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket):
        for o in page.get("Contents", []):
            e = out.setdefault(o["Key"].split("/")[0], {"objets": 0, "octets": 0})
            e["objets"] += 1
            e["octets"] += o["Size"]
    return out


def main():
    spark = spark_session("shoppulse-stats", driver_memory="1536m")
    out = {"genere_le": dt.datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC"), "tables": {}}
    for layer, name in TABLES:
        p = lake(layer, name)
        if is_delta(spark, p):
            out["tables"][f"{layer}.{name}"] = spark.read.format("delta").load(p).count()

    ev = spark.read.format("delta").load(lake("silver", "events"))
    e = ev.agg(F.count(F.lit(1)).alias("rows"), F.countDistinct("event_id").alias("ids"),
               F.min("event_time").alias("start"), F.max("event_time").alias("end"),
               F.sum((F.col("event_type") == "purchase").cast("int")).alias("purchases"),
               F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price"))), 2).alias("revenue")).first()
    out["silver_events"] = {"lignes": e["rows"], "event_id_distincts": e["ids"], "doublons": e["rows"] - e["ids"],
                            "debut": str(e["start"]), "fin": str(e["end"]), "achats": e["purchases"],
                            "chiffre_affaires": float(e["revenue"] or 0)}
    q = spark.read.format("delta").load(lake("silver", "events_quarantine"))
    out["quarantaine_par_motif"] = {r["reject_reason"]: r["count"] for r in q.groupBy("reject_reason").count().collect()}

    bronze = spark.read.format("delta").load(lake("bronze", "events")).select(
        F.get_json_object("payload", "$.event_id").alias("event_id"))
    b = bronze.groupBy("event_id").count().persist()
    kept = ev.select("event_id").unionByName(q.select("event_id"))
    x = b.agg(F.sum("count").alias("n"), F.count(F.lit(1)).alias("ids")).first()
    out["bronze_events"] = {"messages": x["n"], "event_id_distincts": x["ids"], "doublons": x["n"] - x["ids"],
                            "event_id_perdus": b.join(kept, "event_id", "left_anti").count()}
    b.unpersist()
    # messages reçus = messages présents + messages supprimés par les demandes d'effacement (journal d'audit RGPD)
    erased = 0
    if is_delta(spark, lake("governance", "erasure_log")):
        for r in spark.read.format("delta").load(lake("governance", "erasure_log")).select("details").collect():
            erased += int(ast.literal_eval(r["details"]).get("bronze.events", 0))
    out["bronze_events"].update(supprimes_rgpd=erased, recus=x["n"] + erased)
    out["stockage_minio"] = bucket_content()

    if is_delta(spark, lake("gold", "sessions")):
        s = spark.read.format("delta").load(lake("gold", "sessions")).agg(
            F.count(F.lit(1)).alias("n"), F.avg(F.col("converted").cast("double")).alias("conv"),
            F.sum(F.col("converted").cast("int")).alias("nconv"),
            F.sum(F.col("abandoned").cast("int")).alias("ab"), F.sum((F.col("n_carts") > 0).cast("int")).alias("wc"),
            F.sum(F.when(F.col("abandoned"), F.col("cart_value"))).alias("abv"),
            F.sum("revenue").alias("rev"), F.avg("duration_s").alias("dur")).first()
        out["gold_sessions"] = {"sessions": s["n"], "taux_conversion": round(s["conv"] or 0, 4),
                                "taux_abandon_panier": round((s["ab"] or 0) / max(s["wc"] or 1, 1), 4),
                                "valeur_paniers_abandonnes": round(s["abv"] or 0, 2),
                                "sessions_converties": s["nconv"], "sessions_avec_panier": s["wc"],
                                "sessions_abandonnees": s["ab"], "chiffre_affaires": round(s["rev"] or 0, 2),
                                "panier_moyen": round((s["rev"] or 0) / max(s["nconv"] or 1, 1), 2),
                                "duree_moyenne_s": round(s["dur"] or 0, 1)}
        # écart de CA Silver / Gold : achats encore dans des sessions non clôturées par le watermark
        out["gold_sessions"]["ecart_ca_silver_gold"] = round(
            out["silver_events"]["chiffre_affaires"] - out["gold_sessions"]["chiffre_affaires"], 2)

    if is_delta(spark, lake("gold", "session_scores")):
        sc = spark.read.format("delta").load(lake("gold", "session_scores")).agg(
            F.count(F.lit(1)).alias("n"), F.sum(F.col("cible_relance").cast("int")).alias("rel"),
            F.sum(F.when(F.col("cible_relance"), F.col("cart_value"))).alias("val"),
            F.sum(F.col("abandoned").cast("int")).alias("ab"),
            F.sum((F.col("abandoned") & F.coalesce(F.col("marketing_consent"), F.lit(False))).cast("int"))
            .alias("ab_consent")).first()
        out["relances"] = {"sessions_scorees": sc["n"], "paniers_abandonnes": sc["ab"],
                           "paniers_abandonnes_consentants": sc["ab_consent"],
                           "relances_ciblees": sc["rel"], "valeur_paniers_relances": round(sc["val"] or 0, 2)}

    if is_delta(spark, lake("gold", "live_scores")):
        # scoring temps réel : une session peut être notée à chaque micro-batch qui la touche
        k = ["user_session", "session_start"]
        per = spark.read.format("delta").load(lake("gold", "live_scores")).groupBy(*k).agg(
            F.count(F.lit(1)).alias("notations"),
            F.max(F.when(F.col("statut") == "inactif", F.col("cible_relance").cast("int")).otherwise(0)).alias("rel"),
            F.max(F.when(F.col("statut") == "en_cours", F.col("cible_relance").cast("int")).otherwise(0)).alias("prog"),
            F.max((F.col("statut") == "achat").cast("int")).alias("achat"),
            F.max("cart_value").alias("cart_value"), F.max("model_version").alias("version"))
        gold = spark.read.format("delta").load(lake("gold", "sessions")).select(*k, "converted", "abandoned")
        j = per.join(gold, k, "left").persist()
        r = j.agg(F.count(F.lit(1)).alias("n"), F.sum("notations").alias("notations"),
                  F.sum("rel").alias("rel"), F.sum(F.when(F.col("rel") == 1, F.col("cart_value"))).alias("val"),
                  F.sum("prog").alias("prog"),
                  F.sum(((F.col("prog") == 1) & (F.col("achat") == 1) & (F.col("rel") == 0)).cast("int")).alias("ann"),
                  F.sum(((F.col("rel") == 1) & F.col("abandoned")).cast("int")).alias("rel_ab"),
                  F.sum(((F.col("rel") == 1) & F.col("converted")).cast("int")).alias("rel_conv"),
                  F.max("version").alias("version")).first()
        live = {"notations": r["notations"], "sessions_panier_notees": r["n"], "relances_envoyees": r["rel"],
                "valeur_paniers_relances": round(r["val"] or 0, 2), "relances_programmees": r["prog"],
                "relances_annulees_par_achat": r["ann"], "relances_abandon_confirme_gold": r["rel_ab"],
                "relances_session_convertie_gold": r["rel_conv"], "version_modele": r["version"]}
        if is_delta(spark, lake("gold", "session_scores")):
            batch = (spark.read.format("delta").load(lake("gold", "session_scores"))
                     .where("cible_relance").select(*k))
            live["relances_batch"] = batch.count()
            live["relances_communes_batch"] = j.where("rel = 1").select(*k).join(batch, k).count()
        out["scoring_temps_reel"] = live
        j.unpersist()

    if is_delta(spark, lake("quality", "ge_results")):
        g = spark.read.format("delta").load(lake("quality", "ge_results")).agg(
            F.count(F.lit(1)).alias("n"), F.sum(F.col("success").cast("int")).alias("ok"),
            F.sum("row_count").alias("rows")).first()
        out["qualite_streaming"] = {"micro_batchs_valides": g["n"], "micro_batchs_conformes": g["ok"],
                                    "lignes_validees": g["rows"]}

    for f in ("ml_metrics.json", "quality_last_run.json", "rejeu_v2.json", "rgpd_demo.json",
              "fin_de_flux.json"):
        p = f"{RES}/{f}"
        if os.path.exists(p):
            with open(p, encoding="utf-8") as fh:
                out[f.replace(".json", "")] = json.load(fh)
    with open("/opt/shoppulse/data/prepared/stats.json", encoding="utf-8") as fh:
        out["dataset"] = json.load(fh)

    os.makedirs(RES, exist_ok=True)
    with open(f"{RES}/chiffres_cles.json", "w", encoding="utf-8") as fh:
        json.dump(out, fh, indent=2, ensure_ascii=False, default=str)
    print(json.dumps(out, indent=2, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
