"""Préparation du dataset REES46 (octobre 2019) pour le simulateur ShopPulse.

Entrée  : data/raw/2019-Oct.csv.gz  (https://data.rees46.com/datasets/marketplace/2019-Oct.csv.gz)
Sorties : data/prepared/
    events/        événements échantillonnés (1 utilisateur sur SAMPLE_MOD), triés par event_time
    users/         tous les user_id du mois (référentiel clients à générer)
    catalog/       catalogue produits (catégorie, marque, prix médian)
    stats.json     chiffres clés (source unique des volumes cités dans le rapport et les slides)
"""
import json
import os
import time

from pyspark.sql import functions as F
from pyspark.sql import types as T

from spark.common import spark_session

ROOT = "/opt/shoppulse/data"
RAW = f"{ROOT}/raw/2019-Oct.csv.gz"
OUT = f"{ROOT}/prepared"
SAMPLE_MOD = int(os.environ.get("SAMPLE_MOD", "4"))

SCHEMA = T.StructType([
    T.StructField("event_time", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("product_id", T.LongType()),
    T.StructField("category_id", T.LongType()),
    T.StructField("category_code", T.StringType()),
    T.StructField("brand", T.StringType()),
    T.StructField("price", T.DoubleType()),
    T.StructField("user_id", T.LongType()),
    T.StructField("user_session", T.StringType()),
])


def main():
    t0 = time.time()
    spark = spark_session("shoppulse-prepare", driver_memory="3g", shuffle_partitions=16)

    full_path = f"{OUT}/_full"
    if not os.path.exists(f"{full_path}/_SUCCESS"):
        print("1/4 conversion CSV.gz -> Parquet (lecture séquentielle, quelques minutes)...")
        (spark.read.csv(RAW, header=True, schema=SCHEMA)
         .withColumn("event_time", F.to_timestamp(F.regexp_replace("event_time", " UTC$", "")))
         .write.mode("overwrite").parquet(full_path))
    full = spark.read.parquet(full_path)

    print("2/4 référentiel utilisateurs...")
    full.select("user_id").distinct().write.mode("overwrite").parquet(f"{OUT}/users")

    print("3/4 catalogue produits...")
    (full.groupBy("product_id")
     .agg(F.first("category_id", True).alias("category_id"),
          F.first("category_code", True).alias("category_code"),
          F.first("brand", True).alias("brand"),
          F.percentile_approx("price", 0.5).alias("ref_price"))
     .coalesce(1).write.mode("overwrite").parquet(f"{OUT}/catalog"))

    print(f"4/4 échantillon : 1 utilisateur sur {SAMPLE_MOD}, trié par event_time...")
    sample = full.where(F.pmod(F.xxhash64("user_id"), F.lit(SAMPLE_MOD)) == 0)
    sample.orderBy("event_time").write.mode("overwrite").parquet(f"{OUT}/events")

    ev = spark.read.parquet(f"{OUT}/events")
    s_full = full.agg(F.count(F.lit(1)).alias("rows"), F.countDistinct("user_id").alias("users"),
                      F.countDistinct("product_id").alias("products")).first()
    s_ev = ev.agg(
        F.count(F.lit(1)).alias("rows"),
        F.countDistinct("user_id").alias("users"),
        F.countDistinct("user_session").alias("sessions"),
        F.sum((F.col("event_type") == "view").cast("int")).alias("views"),
        F.sum((F.col("event_type") == "cart").cast("int")).alias("carts"),
        F.sum((F.col("event_type") == "purchase").cast("int")).alias("purchases"),
        F.min("event_time").alias("start"), F.max("event_time").alias("end"),
    ).first()
    stats = {
        "source": "REES46 eCommerce behavior data - multi category store - 2019-Oct",
        "full_month": {"events": s_full["rows"], "users": s_full["users"], "products": s_full["products"]},
        "sample": {
            "sample_mod": SAMPLE_MOD,
            "events": s_ev["rows"], "users": s_ev["users"], "sessions": s_ev["sessions"],
            "views": s_ev["views"], "carts": s_ev["carts"], "purchases": s_ev["purchases"],
            "start": str(s_ev["start"]), "end": str(s_ev["end"]),
        },
        "duration_s": round(time.time() - t0),
    }
    with open(f"{OUT}/stats.json", "w", encoding="utf-8") as f:
        json.dump(stats, f, indent=2, ensure_ascii=False)
    print(json.dumps(stats, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
