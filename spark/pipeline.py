"""Pipeline Kappa ShopPulse (Spark Structured Streaming) : Kafka -> Bronze -> Silver -> Gold.

Mode normal :  python -m spark.pipeline
Mode rejeu  :  python -m spark.pipeline --replay v2 --gap 15
    relit le topic Kafka depuis le début avec une nouvelle logique métier et écrit
    gold/sessions_<version> (démonstration du reprocessing Kappa).
    Avec --essai : rejeu à blanc, même calcul sans rien écrire (démo en direct, mesure de la durée).
"""
import argparse
import logging
import os
import tempfile
import threading
import time

import psycopg2
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from spark import transforms as tr
from spark.common import (CDC_TOPIC_PATTERN, EVENTS_TOPIC, KAFKA, ckpt, delta_append, first_time, lake, pseudonymize,
                          spark_session)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
for noisy in ("py4j", "great_expectations"):
    logging.getLogger(noisy).setLevel(logging.WARNING)
log = logging.getLogger("pipeline")

TRIGGER = os.environ.get("STREAM_TRIGGER", "15 seconds")
ABANDON_GAP_MIN = int(os.environ.get("ABANDON_GAP_MIN", "30"))
LOGIC_VERSION = os.environ.get("LOGIC_VERSION", "v1")
LIVE_SCORING = os.environ.get("LIVE_SCORING", "1") == "1"


# ---------------------------------------------------------------- utilitaires
def serving_conn():
    return psycopg2.connect(host="postgres", dbname="serving", user="postgres",
                            password=os.environ["POSTGRES_PASSWORD"])


def kafka_source(spark: SparkSession, **opts) -> DataFrame:
    r = (spark.readStream.format("kafka")
         .option("kafka.bootstrap.servers", KAFKA)
         .option("startingOffsets", "earliest")
         .option("failOnDataLoss", "false")
         .option("maxOffsetsPerTrigger", 200000))
    for k, v in opts.items():
        r = r.option(k, v)
    return r.load()


def bronze_frame(src: DataFrame, source_label) -> DataFrame:
    """Bronze : données telles que reçues, sans perte, + horodatage d'ingestion et source."""
    return src.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("payload"),
        "topic", "partition", "offset",
        F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("ingestion_ts"),
        source_label.alias("source"),
    ).withColumn("ingest_date", F.to_date("ingestion_ts"))


BRONZE_SCHEMA = T.StructType([
    T.StructField("kafka_key", T.StringType()), T.StructField("payload", T.StringType()),
    T.StructField("topic", T.StringType()), T.StructField("partition", T.IntegerType()),
    T.StructField("offset", T.LongType()), T.StructField("kafka_ts", T.TimestampType()),
    T.StructField("ingestion_ts", T.TimestampType()), T.StructField("source", T.StringType()),
    T.StructField("ingest_date", T.DateType()),
])
SILVER_EVENTS_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()), T.StructField("event_time", T.TimestampType()),
    T.StructField("event_date", T.DateType()), T.StructField("event_type", T.StringType()),
    T.StructField("product_id", T.LongType()), T.StructField("category_id", T.LongType()),
    T.StructField("category_code", T.StringType()), T.StructField("category_l1", T.StringType()),
    T.StructField("brand", T.StringType()), T.StructField("price", T.DoubleType()),
    T.StructField("user_key", T.StringType()), T.StructField("user_session", T.StringType()),
    T.StructField("kafka_ts", T.TimestampType()), T.StructField("ingestion_ts", T.TimestampType()),
])


def ensure_topic():
    """Crée le topic des clics s'il n'existe pas (rétention 30 j = fenêtre de rejeu Kappa)."""
    from confluent_kafka.admin import AdminClient, NewTopic
    admin = AdminClient({"bootstrap.servers": KAFKA})
    if EVENTS_TOPIC not in admin.list_topics(timeout=15).topics:
        f = admin.create_topics([NewTopic(EVENTS_TOPIC, num_partitions=3, replication_factor=1,
                                          config={"retention.ms": str(30 * 24 * 3600 * 1000)})])
        try:
            f[EVENTS_TOPIC].result()
            log.info("topic %s créé", EVENTS_TOPIC)
        except Exception as exc:  # créé entre-temps par le simulateur
            log.info("topic %s : %s", EVENTS_TOPIC, exc)


def ensure_tables(spark: SparkSession):
    """Crée les tables Delta vides pour que les flux aval puissent démarrer avant les premières données."""
    for path, schema, part in [
        (lake("bronze", "events"), BRONZE_SCHEMA, "ingest_date"),
        (lake("bronze", "cdc"), BRONZE_SCHEMA, "ingest_date"),
        (lake("silver", "events"), SILVER_EVENTS_SCHEMA, "event_date"),
    ]:
        if not DeltaTable.isDeltaTable(spark, path):
            spark.createDataFrame([], schema).write.format("delta").partitionBy(part).save(path)
            log.info("table créée : %s", path)


# ---------------------------------------------------------------- BRONZE
def start_bronze(spark: SparkSession):
    ev = bronze_frame(kafka_source(spark, subscribe=EVENTS_TOPIC), F.lit(f"kafka:{EVENTS_TOPIC}"))
    q1 = (ev.writeStream.format("delta").queryName("bronze_events")
          .partitionBy("ingest_date").option("checkpointLocation", ckpt("bronze_events"))
          .trigger(processingTime=TRIGGER).start(lake("bronze", "events")))

    cdc_src = kafka_source(spark, subscribePattern=CDC_TOPIC_PATTERN)
    cdc = bronze_frame(cdc_src, F.concat(F.lit("debezium:"), F.col("topic")))
    q2 = (cdc.writeStream.format("delta").queryName("bronze_cdc")
          .partitionBy("ingest_date").option("checkpointLocation", ckpt("bronze_cdc"))
          .trigger(processingTime=TRIGGER).start(lake("bronze", "cdc")))
    return [q1, q2]


# ---------------------------------------------------------------- SILVER : événements
def _upsert_kpi_minute(batch: DataFrame, batch_id: int):
    """Monitoring temps réel (Grafana) : compteurs par minute d'ingestion, cumulés."""
    rows = (batch.groupBy(F.date_trunc("minute", "ingestion_ts").alias("minute"))
            .agg(F.count(F.lit(1)).alias("events"),
                 F.sum((F.col("event_type") == "view").cast("int")).alias("views"),
                 F.sum((F.col("event_type") == "cart").cast("int")).alias("carts"),
                 F.sum((F.col("event_type") == "purchase").cast("int")).alias("purchases"),
                 F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)).alias("revenue"),
                 F.max(F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp("kafka_ts")).alias("latency"))
            .collect())
    if not rows:
        return
    with serving_conn() as c, c.cursor() as cur:
        if not first_time(cur, "kpi_minute", batch_id):
            return
        for r in rows:
            cur.execute(
                """INSERT INTO kpi_minute (minute, events, views, carts, purchases, revenue, max_latency_s, updated_at)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,now())
                   ON CONFLICT (minute) DO UPDATE SET
                     events = kpi_minute.events + EXCLUDED.events,
                     views = kpi_minute.views + EXCLUDED.views,
                     carts = kpi_minute.carts + EXCLUDED.carts,
                     purchases = kpi_minute.purchases + EXCLUDED.purchases,
                     revenue = kpi_minute.revenue + EXCLUDED.revenue,
                     max_latency_s = GREATEST(kpi_minute.max_latency_s, EXCLUDED.max_latency_s),
                     updated_at = now()""",
                (r["minute"], r["events"], r["views"], r["carts"], r["purchases"], float(r["revenue"] or 0),
                 float(r["latency"] or 0)))


def _write_silver_events(batch: DataFrame, batch_id: int):
    batch = batch.persist()
    try:
        if batch.isEmpty():
            return
        try:
            from quality.checks import validate_silver_events
            validate_silver_events(batch, batch_id)
        except Exception as exc:  # la qualité ne doit jamais arrêter le flux
            log.warning("validation Great Expectations ignorée (batch %s) : %s", batch_id, exc)
        delta_append(batch, lake("silver", "events"), "silver_events", batch_id, "event_date")
        try:
            _upsert_kpi_minute(batch, batch_id)
        except Exception as exc:
            log.warning("mise à jour kpi_minute impossible : %s", exc)
    finally:
        batch.unpersist()


def start_silver_events(spark: SparkSession):
    bronze = spark.readStream.format("delta").option("skipChangeCommits", "true").option("maxFilesPerTrigger", 50).load(lake("bronze", "events"))
    parsed = tr.parse_events(bronze)
    q1 = (tr.valid_events(parsed).writeStream.queryName("silver_events")
          .foreachBatch(_write_silver_events)
          .option("checkpointLocation", ckpt("silver_events"))
          .trigger(processingTime=TRIGGER).start())
    q2 = (tr.rejected_events(parsed).writeStream.queryName("silver_quarantine")
          .foreachBatch(_write_quarantine)
          .option("checkpointLocation", ckpt("silver_quarantine"))
          .trigger(processingTime=TRIGGER).start())
    return [q1, q2]


def _write_quarantine(batch: DataFrame, batch_id: int):
    batch = batch.persist()
    try:
        if batch.isEmpty():
            return
        delta_append(batch, lake("silver", "events_quarantine"), "silver_quarantine", batch_id)
        rows = batch.groupBy(F.date_trunc("minute", "ingestion_ts").alias("minute"), "reject_reason").count().collect()
        with serving_conn() as c, c.cursor() as cur:
            cur.execute("""CREATE TABLE IF NOT EXISTS rejects_minute (
                             minute timestamptz, reject_reason text, rejected bigint,
                             PRIMARY KEY (minute, reject_reason))""")
            if not first_time(cur, "rejects_minute", batch_id):
                return
            for r in rows:
                cur.execute("""INSERT INTO rejects_minute VALUES (%s,%s,%s)
                               ON CONFLICT (minute, reject_reason)
                               DO UPDATE SET rejected = rejects_minute.rejected + EXCLUDED.rejected""",
                            (r["minute"], r["reject_reason"], r["count"]))
    finally:
        batch.unpersist()


# ---------------------------------------------------------------- SILVER : CDC (clients, commandes)
CUSTOMER = T.StructType([
    T.StructField("customer_id", T.LongType()), T.StructField("first_name", T.StringType()),
    T.StructField("last_name", T.StringType()), T.StructField("email", T.StringType()),
    T.StructField("phone", T.StringType()), T.StructField("city", T.StringType()),
    T.StructField("marketing_consent", T.BooleanType()),
    T.StructField("created_at", T.StringType()), T.StructField("updated_at", T.StringType()),
])
ORDER = T.StructType([
    T.StructField("order_id", T.LongType()), T.StructField("customer_id", T.LongType()),
    T.StructField("user_session", T.StringType()), T.StructField("product_id", T.LongType()),
    T.StructField("price", T.DoubleType()), T.StructField("status", T.StringType()),
    T.StructField("event_time", T.StringType()),
    T.StructField("created_at", T.StringType()), T.StructField("updated_at", T.StringType()),
])


def _dbz(schema):
    return T.StructType([
        T.StructField("before", schema), T.StructField("after", schema), T.StructField("op", T.StringType()),
        T.StructField("ts_ms", T.LongType()),
        T.StructField("source", T.StructType([T.StructField("lsn", T.LongType()),
                                              T.StructField("ts_ms", T.LongType())])),
    ])


def _latest_per_key(df: DataFrame, key: str) -> DataFrame:
    w = Window.partitionBy(key).orderBy(F.col("lsn").desc_nulls_last(), F.col("offset").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def _merge(spark: SparkSession, df: DataFrame, path: str, key: str):
    if not DeltaTable.isDeltaTable(spark, path):
        df.where("cdc_op <> 'd'").write.format("delta").save(path)
        return
    (DeltaTable.forPath(spark, path).alias("t")
     .merge(df.alias("s"), f"t.{key} = s.{key}")
     .whenMatchedDelete(condition="s.cdc_op = 'd'")
     .whenMatchedUpdateAll(condition="s.cdc_op <> 'd'")
     .whenNotMatchedInsertAll(condition="s.cdc_op <> 'd'")
     .execute())


def _mask_email(c):
    return F.concat(F.substring(c, 1, 1), F.lit("***@"), F.substring_index(c, "@", -1))


def _mask_phone(c):
    digits = F.regexp_replace(c, r"\D", "")
    return F.concat(F.lit("******"), F.substring(digits, -2, 2))


def _write_silver_cdc(batch: DataFrame, batch_id: int):
    spark = batch.sparkSession
    batch = batch.persist()
    try:
        # Clients : pseudonymisés, nom/prénom supprimés, email/téléphone masqués
        cu = (batch.where(F.col("topic") == "shop.public.customers")
              .withColumn("d", F.from_json("payload", _dbz(CUSTOMER)))
              .select("offset", F.col("d.op").alias("cdc_op"), F.col("d.source.lsn").alias("lsn"),
                      F.col("d.ts_ms").alias("cdc_ts_ms"),
                      F.coalesce("d.after", "d.before").alias("r")))
        if not cu.isEmpty():
            cu = cu.select(
                "offset", "lsn", "cdc_op",
                pseudonymize(F.col("r.customer_id")).alias("user_key"),
                _mask_email(F.col("r.email")).alias("email_masked"),
                _mask_phone(F.col("r.phone")).alias("phone_masked"),
                F.col("r.city").alias("city"),
                F.col("r.marketing_consent").alias("marketing_consent"),
                F.to_timestamp("r.created_at").alias("created_at"),
                F.to_timestamp("r.updated_at").alias("updated_at"),
                (F.col("cdc_ts_ms") / 1000).cast("timestamp").alias("cdc_ts"),
            )
            _merge(spark, _latest_per_key(cu, "user_key").drop("offset", "lsn"), lake("silver", "customers"),
                   "user_key")

        od = (batch.where(F.col("topic") == "shop.public.orders")
              .withColumn("d", F.from_json("payload", _dbz(ORDER)))
              .select("offset", F.col("d.op").alias("cdc_op"), F.col("d.source.lsn").alias("lsn"),
                      F.col("d.ts_ms").alias("cdc_ts_ms"), F.coalesce("d.after", "d.before").alias("r")))
        if not od.isEmpty():
            od = od.select(
                "offset", "lsn", "cdc_op",
                F.col("r.order_id").alias("order_id"),
                pseudonymize(F.col("r.customer_id")).alias("user_key"),
                F.col("r.user_session").alias("user_session"),
                F.col("r.product_id").alias("product_id"),
                F.col("r.price").alias("price"),
                F.col("r.status").alias("status"),
                F.to_timestamp("r.event_time").alias("event_time"),
                F.to_timestamp("r.created_at").alias("created_at"),
                F.to_timestamp("r.updated_at").alias("updated_at"),
                (F.col("cdc_ts_ms") / 1000).cast("timestamp").alias("cdc_ts"),
            )
            _merge(spark, _latest_per_key(od, "order_id").drop("offset", "lsn"), lake("silver", "orders"),
                   "order_id")
    finally:
        batch.unpersist()


def start_silver_cdc(spark: SparkSession):
    src = spark.readStream.format("delta").option("skipChangeCommits", "true").load(lake("bronze", "cdc"))
    return [(src.writeStream.queryName("silver_cdc").foreachBatch(_write_silver_cdc)
             .option("checkpointLocation", ckpt("silver_cdc"))
             .trigger(processingTime=TRIGGER).start())]


# ---------------------------------------------------------------- GOLD : sessions
def _skip_closed_at_end_of_stream(batch: DataFrame) -> DataFrame:
    """Sessions déjà ajoutées à Gold par la clôture de fin de flux (spark.jobs.close_open_sessions) :
    si le flux reprend, le streaming ne doit pas les écrire une seconde fois."""
    closed = lake("gold", "sessions_fin_de_flux")
    if not DeltaTable.isDeltaTable(batch.sparkSession, closed):
        return batch
    keys = batch.sparkSession.read.format("delta").load(closed).select("user_session", "session_start")
    return batch.join(keys, ["user_session", "session_start"], "left_anti")


def _write_gold_sessions(path: str, to_serving: bool, query: str):
    def write(batch: DataFrame, batch_id: int):
        if path == lake("gold", "sessions"):
            batch = _skip_closed_at_end_of_stream(batch)
        batch = batch.persist()
        try:
            if batch.isEmpty():
                return
            delta_append(batch, path, query, batch_id, "session_date")
            if to_serving:
                r = batch.agg(F.count(F.lit(1)).alias("n"),
                              F.sum(F.col("converted").cast("int")).alias("conv"),
                              F.sum(F.col("abandoned").cast("int")).alias("ab"),
                              F.sum(F.when(F.col("abandoned"), F.col("cart_value")).otherwise(0.0)).alias("abv")
                              ).collect()[0]
                with serving_conn() as c, c.cursor() as cur:
                    if not first_time(cur, query, batch_id):
                        return
                    cur.execute(
                        """INSERT INTO sessions_minute (minute, sessions_closed, converted, abandoned, abandoned_value)
                           VALUES (date_trunc('minute', now()), %s, %s, %s, %s)
                           ON CONFLICT (minute) DO UPDATE SET
                             sessions_closed = sessions_minute.sessions_closed + EXCLUDED.sessions_closed,
                             converted = sessions_minute.converted + EXCLUDED.converted,
                             abandoned = sessions_minute.abandoned + EXCLUDED.abandoned,
                             abandoned_value = sessions_minute.abandoned_value + EXCLUDED.abandoned_value,
                             updated_at = now()""",
                        (r["n"], r["conv"] or 0, r["ab"] or 0, float(r["abv"] or 0)))
        finally:
            batch.unpersist()
    return write


def start_gold_sessions(spark: SparkSession):
    silver = spark.readStream.format("delta").option("skipChangeCommits", "true").load(lake("silver", "events"))
    sessions = tr.sessionize(silver, ABANDON_GAP_MIN, LOGIC_VERSION)
    return [(sessions.writeStream.queryName("gold_sessions").outputMode("append")
             .foreachBatch(_write_gold_sessions(lake("gold", "sessions"), True, "gold_sessions"))
             .option("checkpointLocation", ckpt("gold_sessions"))
             .trigger(processingTime=TRIGGER).start())]


# ---------------------------------------------------------------- SCORING TEMPS RÉEL (modèle champion)
PANIERS_LIVE_DDL = """CREATE TABLE IF NOT EXISTS paniers_live (
    user_session text, session_start timestamptz, user_key text, statut text,
    p_achat double precision, cart_value double precision, n_carts int, n_views int,
    main_category text, marketing_consent boolean, cible_relance boolean, model_version int,
    event_time timestamptz, first_scored_at timestamptz, last_scored_at timestamptz,
    programmee_at timestamptz, relance_at timestamptz, annulee_at timestamptz,
    PRIMARY KEY (user_session, session_start))"""

# programmee_at : panier en cours à fort potentiel (on attend 30 min d'inactivité)
# relance_at    : 30 min sans clic, panier non acheté -> relance envoyée
# annulee_at    : la session programmée a fini par acheter -> relance annulée
PANIERS_LIVE_UPSERT = """
INSERT INTO paniers_live (user_session, session_start, user_key, statut, p_achat, cart_value, n_carts, n_views,
    main_category, marketing_consent, cible_relance, model_version, event_time, first_scored_at, last_scored_at,
    programmee_at, relance_at)
SELECT v.*, now(), now(),
       CASE WHEN v.cible AND v.statut = 'en_cours' THEN now() END,
       CASE WHEN v.cible AND v.statut = 'inactif' THEN now() END
FROM (VALUES %s) AS v (user_session, session_start, user_key, statut, p_achat, cart_value, n_carts, n_views,
                       main_category, marketing_consent, cible, model_version, event_time)
ON CONFLICT (user_session, session_start) DO UPDATE SET
    statut = EXCLUDED.statut, p_achat = EXCLUDED.p_achat, cart_value = EXCLUDED.cart_value,
    n_carts = EXCLUDED.n_carts, n_views = EXCLUDED.n_views, marketing_consent = EXCLUDED.marketing_consent,
    cible_relance = EXCLUDED.cible_relance, model_version = EXCLUDED.model_version,
    event_time = EXCLUDED.event_time, last_scored_at = now(),
    programmee_at = COALESCE(paniers_live.programmee_at, EXCLUDED.programmee_at),
    relance_at = COALESCE(paniers_live.relance_at, EXCLUDED.relance_at),
    annulee_at = COALESCE(paniers_live.annulee_at,
                          CASE WHEN EXCLUDED.statut = 'achat' AND paniers_live.programmee_at IS NOT NULL
                                    AND paniers_live.relance_at IS NULL THEN now() END)
"""


def checkpoint_id(batch: DataFrame) -> str:
    """Identifiant de la requête, conservé dans son checkpoint : stable au redémarrage, nouveau si on repart de zéro."""
    return batch.sparkSession.sparkContext.getLocalProperty("sql.streaming.queryId")


def _write_live_scores(champion):
    from psycopg2.extras import execute_values

    from ml.live_scoring import score_batch

    def write(batch: DataFrame, batch_id: int):
        batch = batch.persist()
        scores = None
        try:
            if batch.isEmpty():
                return
            scores, _ = score_batch(batch, champion, ABANDON_GAP_MIN, LOGIC_VERSION)
            if scores is None:
                return
            # un scoring relancé depuis le début (spark.jobs.restart_live_scoring) repart au batch 0 : son
            # identifiant d'écriture suit le checkpoint, sinon ses lots passeraient pour des doublons
            app_id = f"live_scoring:{checkpoint_id(batch)}"
            delta_append(scores.withColumn("batch_id", F.lit(batch_id)).withColumn("scored_at", F.current_timestamp()),
                         lake("gold", "live_scores"), app_id, batch_id, "session_date")
            rows = [(r["user_session"], r["session_start"], r["user_key"], r["statut"], float(r["p_achat"]),
                     float(r["cart_value"] or 0), r["n_carts"], r["n_views"], r["main_category"],
                     r["marketing_consent"], r["cible_relance"], r["model_version"], r["event_time_ref"])
                    for r in scores.collect()]
            with serving_conn() as c, c.cursor() as cur:
                cur.execute(PANIERS_LIVE_DDL)
                if not first_time(cur, app_id, batch_id):
                    return
                execute_values(cur, PANIERS_LIVE_UPSERT, rows, page_size=2000)
            log.info("scoring temps réel : batch %s, %s sessions avec panier notées", batch_id, len(rows))
        finally:
            if scores is not None:
                scores.unpersist()
            batch.unpersist()
    return write


def start_live_scoring(spark: SparkSession):
    """Démarre le scoring temps réel dès qu'un modèle champion existe dans le registre MLflow."""
    from ml.live_scoring import Champion
    champion = Champion()
    try:  # table de service créée d'avance pour que les panneaux Grafana s'affichent tout de suite
        with serving_conn() as c, c.cursor() as cur:
            cur.execute(PANIERS_LIVE_DDL)
    except Exception as exc:
        log.warning("table paniers_live non créée : %s", exc)

    def start():
        src = (spark.readStream.format("delta").option("skipChangeCommits", "true")
               .option("maxFilesPerTrigger", int(os.environ.get("LIVE_MAX_FILES", "10")))
               .load(lake("silver", "events")))
        q = (src.writeStream.queryName("live_scoring").foreachBatch(_write_live_scores(champion))
             .option("checkpointLocation", ckpt("live_scoring"))
             .trigger(processingTime=TRIGGER).start())
        log.info("scoring temps réel démarré (modèle %s@champion)", "shoppulse_conversion")
        return q

    if champion.available():
        return [start()]

    def wait_for_model():
        while not champion.available():
            time.sleep(60)
        start()
    threading.Thread(target=wait_for_model, name="attente-champion", daemon=True).start()
    log.info("scoring temps réel en attente d'un modèle champion (DAG Airflow)")
    return []


# ---------------------------------------------------------------- REJEU KAPPA
def _count_only(batch: DataFrame, batch_id: int):
    log.info("rejeu à blanc : lot %s, %s sessions terminées, rien n'est écrit", batch_id, batch.count())


def start_replay(spark: SparkSession, version: str, gap: int, dry_run: bool = False):
    """Reprocessing : relit tout le journal Kafka avec la nouvelle logique -> gold/sessions_<version>.

    dry_run : même calcul sans rien écrire, avec un checkpoint temporaire dans le conteneur.
    """
    raw = kafka_source(spark, subscribe=EVENTS_TOPIC, maxOffsetsPerTrigger=250000)
    parsed = tr.parse_events(bronze_frame(raw, F.lit(f"kafka:{EVENTS_TOPIC}")))
    events = tr.valid_events(parsed, dedup_watermark=f"{gap} minutes")
    sessions = tr.sessionize(events, gap, version, set_watermark=False)
    if dry_run:
        return [(sessions.writeStream.queryName(f"replay_{version}_essai").outputMode("append")
                 .foreachBatch(_count_only).option("checkpointLocation", tempfile.mkdtemp(prefix="rejeu-essai-"))
                 .trigger(processingTime="5 seconds").start())]
    return [(sessions.writeStream.queryName(f"replay_{version}").outputMode("append")
             .foreachBatch(_write_gold_sessions(lake("gold", f"sessions_{version}"), False, f"replay_{version}"))
             .option("checkpointLocation", ckpt(f"replay_sessions_{version}"))
             .trigger(processingTime="5 seconds").start())]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--replay", help="version de la nouvelle logique (ex. v2)")
    ap.add_argument("--gap", type=int, default=15, help="seuil d'inactivité de session en minutes (rejeu)")
    ap.add_argument("--essai", action="store_true", help="rejeu à blanc : relit le journal sans rien écrire")
    args = ap.parse_args()

    ensure_topic()
    spark = (spark_session(f"shoppulse-replay-{args.replay}", driver_memory="2g") if args.replay
             else spark_session("shoppulse-pipeline", driver_memory="3g"))
    if os.environ.get("METRICS_PORT", "9108") != "0":
        try:  # supervision Prometheus (retard Kafka, débits, durée des micro-batchs)
            from spark import metrics
            metrics.start(spark, int(os.environ.get("METRICS_PORT", "9108")))
        except Exception as exc:
            log.warning("métriques Prometheus désactivées : %s", exc)
    if args.replay:
        queries = start_replay(spark, args.replay, args.gap, args.essai)
    else:
        ensure_tables(spark)
        queries = []
        queries += start_bronze(spark)
        queries += start_silver_events(spark)
        queries += start_silver_cdc(spark)
        queries += start_gold_sessions(spark)
        if LIVE_SCORING:
            queries += start_live_scoring(spark)
    log.info("requêtes démarrées : %s", [q.name for q in queries])
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
