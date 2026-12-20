"""Logique métier partagée (Kappa : une seule implémentation pour le flux et le rejeu)."""
import datetime as dt

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from spark.common import pseudonymize

EVENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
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

EVENT_TYPES = ("view", "cart", "purchase")
MAX_PRICE = 50000.0

SILVER_EVENT_COLUMNS = [
    "event_id", "event_time", "event_date", "event_type", "product_id", "category_id",
    "category_code", "category_l1", "brand", "price", "user_key", "user_session",
    "kafka_ts", "ingestion_ts",
]


def parse_events(raw: DataFrame) -> DataFrame:
    """Bronze -> colonnes typées + motif de rejet éventuel (règles de qualité à l'entrée de Silver)."""
    p = raw.withColumn("e", F.from_json("payload", EVENT_SCHEMA)).select("e.*", "kafka_ts", "ingestion_ts", "payload")
    p = p.withColumn("event_time", F.to_timestamp("event_time"))
    reason = (
        F.when(F.col("event_id").isNull(), "event_id_null")
        .when(F.col("event_time").isNull(), "event_time_invalide")
        .when(~F.col("event_type").isin(*EVENT_TYPES) | F.col("event_type").isNull(), "event_type_inconnu")
        .when(F.col("product_id").isNull(), "product_id_null")
        .when(F.col("user_id").isNull(), "user_id_null")
        .when(F.col("user_session").isNull() | (F.trim("user_session") == ""), "session_manquante")
        .when(F.col("price").isNull() | (F.col("price") < 0) | (F.col("price") > MAX_PRICE), "prix_hors_bornes")
    )
    return (
        p.withColumn("reject_reason", reason)
        .withColumn("brand", F.lower(F.trim("brand")))
        .withColumn("category_l1", F.split("category_code", r"\.").getItem(0))
        .withColumn("event_date", F.to_date("event_time"))
        .withColumn("user_key", pseudonymize(F.col("user_id")))
    )


def valid_events(parsed: DataFrame, dedup_watermark: str = "10 minutes") -> DataFrame:
    """Lignes conformes, dédupliquées sur event_id (doublons d'envoi du site).

    En flux : état de déduplication borné par un filigrane. En batch (tests, traitements ponctuels) :
    même règle, un event_id n'est gardé qu'une fois.
    """
    ok = parsed.where(F.col("reject_reason").isNull())
    if parsed.isStreaming:
        ok = ok.withWatermark("event_time", dedup_watermark).dropDuplicatesWithinWatermark(["event_id"])
    else:
        ok = ok.dropDuplicates(["event_id"])
    return ok.select(*SILVER_EVENT_COLUMNS)


def rejected_events(parsed: DataFrame) -> DataFrame:
    """Quarantaine : on garde la charge brute pour analyse, jamais l'identifiant client en clair."""
    return parsed.where(F.col("reject_reason").isNotNull()).select(
        "reject_reason", "event_id", "event_type", "price", "user_key", "payload", "kafka_ts", "ingestion_ts"
    ).withColumn("payload", F.regexp_replace("payload", r'"user_id"\s*:\s*\d+', '"user_id":"<pseudonymise>"'))


def sessionize(events: DataFrame, gap_minutes: int, logic_version: str, set_watermark: bool = True) -> DataFrame:
    """Gold : une ligne par session terminée (fenêtre de session, inactivité = gap_minutes).

    Une session est "abandonnée" si au moins un ajout au panier n'a été suivi d'aucun achat.
    set_watermark=False quand le flux a déjà un watermark (rejeu : posé à la déduplication),
    Spark interdisant de le redéfinir dans une même requête.
    """
    gap = f"{gap_minutes} minutes"
    is_ = lambda t: F.col("event_type") == t  # noqa: E731
    if set_watermark:
        events = events.withWatermark("event_time", gap)
    s = (
        events
        .groupBy(F.session_window("event_time", gap).alias("sw"), "user_session", "user_key")
        .agg(
            F.count(F.lit(1)).alias("n_events"),
            F.sum(is_("view").cast("int")).alias("n_views"),
            F.sum(is_("cart").cast("int")).alias("n_carts"),
            F.sum(is_("purchase").cast("int")).alias("n_purchases"),
            F.approx_count_distinct("product_id").alias("n_products"),
            F.approx_count_distinct("category_l1").alias("n_categories"),
            F.approx_count_distinct("brand").alias("n_brands"),
            F.avg(F.when(is_("view"), F.col("price"))).alias("avg_view_price"),
            F.max("price").alias("max_price"),
            F.sum(F.when(is_("cart"), F.col("price")).otherwise(0.0)).alias("cart_value"),
            F.sum(F.when(is_("purchase"), F.col("price")).otherwise(0.0)).alias("revenue"),
            F.first("category_l1", ignorenulls=True).alias("main_category"),
            F.min("event_time").alias("first_event"),
            F.max("event_time").alias("last_event"),
        )
    )
    return (
        s.select(
            "user_session", "user_key",
            F.col("sw.start").alias("session_start"),
            F.col("sw.end").alias("session_end"),
            (F.col("last_event").cast("long") - F.col("first_event").cast("long")).alias("duration_s"),
            "n_events", "n_views", "n_carts", "n_purchases", "n_products", "n_categories", "n_brands",
            "avg_view_price", "max_price", "cart_value", "revenue", "main_category",
        )
        .withColumn("session_date", F.to_date("session_start"))
        .withColumn("start_hour", F.hour("session_start"))
        .withColumn("day_of_week", F.dayofweek("session_start"))
        .withColumn("converted", F.col("n_purchases") > 0)
        .withColumn("abandoned", (F.col("n_carts") > 0) & (F.col("n_purchases") == 0))
        .withColumn("abandon_gap_min", F.lit(gap_minutes))
        .withColumn("logic_version", F.lit(logic_version))
    )


def unclosed_sessions(events: DataFrame, gold: DataFrame, gold_end: dt.datetime, gap_minutes: int,
                      logic_version: str) -> DataFrame:
    """Sessions que le flux n'a pas émises : elles finissent après la dernière session Gold (gold_end).

    Recalculées en batch avec la règle du flux (sessionize), pour la clôture de fin de flux. Deux localCheckpoint :
    - avant le filtre sur session_end, que Spark pousserait sinon sous la fusion des fenêtres de session ;
    - sur le résultat : un simple cache serait recalculé après l'ajout à Gold, et la jointure écarterait alors
      les sessions qui viennent d'être écrites.
    """
    key = ["user_session", "session_start"]
    since = gold_end - dt.timedelta(hours=48)          # aucune session ne dure plus de 48 h dans les données
    recent = events.where(F.col("event_time") > F.lit(gold_end - dt.timedelta(minutes=gap_minutes)))
    whole = (events.where(F.col("event_date") >= F.lit(since.date())).where(F.col("event_time") >= F.lit(since))
             .join(recent.select("user_session").distinct(), "user_session", "left_semi"))
    return (sessionize(whole, gap_minutes, logic_version).localCheckpoint()
            .where(F.col("session_end") > F.lit(gold_end))
            .join(gold.select(*key), key, "left_anti")
            .select(*gold.columns)
            .localCheckpoint())
