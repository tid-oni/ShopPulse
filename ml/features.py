"""Feature engineering ShopPulse : une ligne par session terminée (gold/sessions) enrichie de
l'historique du client et de son profil (silver/customers) -> gold/ml_features.

Question prédictive : la session va-t-elle aboutir à un achat ?
Les variables qui contiennent la réponse (n_purchases, revenue) sont exclues des features.
"""
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from spark.common import lake

NUMERIC = [
    "n_views", "n_carts", "n_products", "n_categories", "n_brands", "avg_view_price", "cart_value",
    "duration_s", "start_hour", "day_of_week", "cart_ratio", "views_per_product",
    "prev_sessions", "prev_conversions", "prev_conv_rate", "prev_carts", "days_since_prev",
    "tenure_days", "consent",
]
CATEGORICAL = ["main_category", "city"]
LABEL = "label"
CUSTOMER_COLUMNS = ["user_key", "city", "marketing_consent", "created_at"]


def features_from_sessions(s: DataFrame, cust: DataFrame) -> DataFrame:
    """Variables d'une session à partir des sessions Gold du client et de son profil.

    Seule implémentation des variables : sert à l'entraînement (sessions terminées, ci-dessous) et au
    scoring temps réel (ml/live_scoring.py, sessions encore ouvertes ajoutées à l'historique du client).
    Toutes les colonnes de `s` sont conservées.
    """
    # historique du client AVANT la session (pas de fuite d'information)
    w = Window.partitionBy("user_key").orderBy("session_start").rowsBetween(Window.unboundedPreceding, -1)
    w_prev = Window.partitionBy("user_key").orderBy("session_start")
    return (
        s.withColumn("prev_sessions", F.count(F.lit(1)).over(w))
        .withColumn("prev_conversions", F.coalesce(F.sum(F.col("converted").cast("int")).over(w), F.lit(0)))
        .withColumn("prev_carts", F.coalesce(F.sum("n_carts").over(w), F.lit(0)))
        .withColumn("prev_end", F.lag("session_end").over(w_prev))
        .withColumn("days_since_prev",
                    F.coalesce((F.col("session_start").cast("long") - F.col("prev_end").cast("long")) / 86400.0,
                               F.lit(-1.0)))
        .withColumn("prev_conv_rate", F.when(F.col("prev_sessions") > 0,
                                             F.col("prev_conversions") / F.col("prev_sessions")).otherwise(0.0))
        .withColumn("cart_ratio", F.col("n_carts") / (F.col("n_views") + 1))
        .withColumn("views_per_product", F.col("n_views") / F.greatest(F.col("n_products"), F.lit(1)))
        .join(cust, "user_key", "left")
        .withColumn("tenure_days", F.coalesce(F.datediff("session_start", "created_at"), F.lit(-1)))
        .withColumn("consent", F.coalesce(F.col("marketing_consent").cast("int"), F.lit(0)))
        .withColumn("main_category", F.coalesce("main_category", F.lit("inconnue")))
        .withColumn("city", F.coalesce("city", F.lit("inconnue")))
        .withColumn("avg_view_price", F.coalesce("avg_view_price", F.lit(0.0)))
        .withColumn(LABEL, F.col("converted").cast("double"))
    )


def customers(spark: SparkSession) -> DataFrame:
    return spark.read.format("delta").load(lake("silver", "customers")).select(*CUSTOMER_COLUMNS)


def build_features(spark: SparkSession, sessions_table: str = "sessions") -> DataFrame:
    s = spark.read.format("delta").load(lake("gold", sessions_table))
    f = features_from_sessions(s, customers(spark))
    return f.select("user_session", "user_key", "session_start", "session_date", "marketing_consent",
                    *NUMERIC, *CATEGORICAL, LABEL)


def main():
    from spark.common import spark_session
    spark = spark_session("shoppulse-features", driver_memory="2g")
    df = build_features(spark)
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .partitionBy("session_date").save(lake("gold", "ml_features"))
    print("gold/ml_features :", spark.read.format("delta").load(lake("gold", "ml_features")).count(), "lignes")


if __name__ == "__main__":
    main()
