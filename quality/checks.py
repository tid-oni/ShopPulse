"""Contrôles qualité Great Expectations à l'entrée de la couche Silver.

Deux usages :
1. validate_silver_events(df, batch_id) : appelé par le pipeline streaming sur chaque micro-batch
   avant son écriture en Silver ; le résultat est journalisé dans la table Delta quality/ge_results.
2. run_entry_checkpoint(spark) : appelé par le DAG Airflow ; valide l'incrément Bronze du jour
   (données telles qu'elles entrent dans Silver) et publie les Data Docs HTML.
"""
import datetime as dt
import json
import logging

import great_expectations as gx
import great_expectations.expectations as gxe

from spark.common import delta_append, first_time, lake

log = logging.getLogger("quality")

GX_ROOT = "/opt/shoppulse/quality"  # GX crée quality/gx/ (config) et quality/gx/uncommitted/data_docs/
EVENT_TYPES = ["view", "cart", "purchase"]
UUID_RE = r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"


def _expectations(mostly: float):
    """Règles métier des événements. mostly < 1 tolère une part d'anomalies (entrée brute)."""
    return [
        gxe.ExpectColumnValuesToNotBeNull(column="event_id"),
        gxe.ExpectColumnValuesToNotBeNull(column="event_time", mostly=mostly),
        gxe.ExpectColumnValuesToNotBeNull(column="product_id", mostly=mostly),
        gxe.ExpectColumnValuesToNotBeNull(column="user_key", mostly=mostly),
        gxe.ExpectColumnValuesToBeInSet(column="event_type", value_set=EVENT_TYPES, mostly=mostly),
        gxe.ExpectColumnValuesToBeBetween(column="price", min_value=0, max_value=50000, mostly=mostly),
        gxe.ExpectColumnValuesToMatchRegex(column="user_session", regex=UUID_RE, mostly=min(mostly, 0.99)),
        gxe.ExpectColumnValueLengthsToEqual(column="user_key", value=64, mostly=mostly),
    ]


def _suite(name: str, mostly: float, unique_ids: bool) -> gx.ExpectationSuite:
    suite = gx.ExpectationSuite(name=name)
    for e in _expectations(mostly):
        suite.add_expectation(e)
    if unique_ids:
        suite.add_expectation(gxe.ExpectColumnValuesToBeUnique(column="event_id"))
    return suite


def _no_progress_bars(ctx):
    try:
        from great_expectations.data_context.types.base import ProgressBarsConfig
        ctx.variables.progress_bars = ProgressBarsConfig(globally=False)
    except Exception:  # option absente selon la version : sans conséquence
        pass


# ------------------------------------------------------------------ 1. streaming
_ephemeral = {}


def _ephemeral_batch_definition():
    if not _ephemeral:
        ctx = gx.get_context(mode="ephemeral")
        _no_progress_bars(ctx)
        ds = ctx.data_sources.add_spark(name="stream")
        asset = ds.add_dataframe_asset(name="silver_events_batch")
        _ephemeral["bd"] = asset.add_batch_definition_whole_dataframe("micro_batch")
        _ephemeral["suite"] = ctx.suites.add(_suite("silver_events_stream", mostly=1.0, unique_ids=True))
    return _ephemeral["bd"], _ephemeral["suite"]


def _summary(res) -> dict:
    failed = [r.expectation_config.type + ":" + str(r.expectation_config.kwargs.get("column"))
              for r in res.results if not r.success]
    st = res.statistics
    return {"success": bool(res.success), "evaluated": int(st["evaluated_expectations"]),
            "successful": int(st["successful_expectations"]), "failed": failed}


def validate_silver_events(df, batch_id: int):
    """Valide un micro-batch et journalise le résultat, une seule fois même si Spark rejoue ce micro-batch."""
    bd, suite = _ephemeral_batch_definition()
    res = bd.get_batch(batch_parameters={"dataframe": df}).validate(suite)
    s = _summary(res)
    row = [(dt.datetime.utcnow(), "silver_events_stream", int(batch_id), s["success"], s["evaluated"],
            s["successful"], json.dumps(s["failed"]), df.count())]
    delta_append(df.sparkSession.createDataFrame(
        row, "run_ts timestamp, suite string, batch_id long, success boolean, evaluated int, "
             "successful int, failed string, row_count long"), lake("quality", "ge_results"), "quality_runs", batch_id)
    _publish_serving(row[0])
    if not s["success"]:
        log.warning("batch %s : attentes en échec %s", batch_id, s["failed"])
    return s


def _publish_serving(r):
    """Copie le résultat dans serving.quality_runs (panneau qualité de Grafana)."""
    import os
    import psycopg2
    with psycopg2.connect(host="postgres", dbname="serving", user="postgres",
                          password=os.environ["POSTGRES_PASSWORD"]) as c, c.cursor() as cur:
        cur.execute("""CREATE TABLE IF NOT EXISTS quality_runs (
                         run_ts timestamptz, suite text, batch_id bigint, success boolean, evaluated int,
                         successful int, failed text, row_count bigint)""")
        if first_time(cur, "quality_runs", r[2]):
            cur.execute("INSERT INTO quality_runs VALUES (%s,%s,%s,%s,%s,%s,%s,%s)", r)


# ------------------------------------------------------------------ 2. Airflow + Data Docs
def run_entry_checkpoint(spark, hours: int = 24) -> dict:
    """Valide les événements Bronze des `hours` dernières heures d'ingestion, tels qu'ils entrent dans Silver.

    La fenêtre se cale sur le dernier message reçu et non sur l'horloge : si le DAG est relancé plusieurs
    jours après un rejeu, il valide encore ces données au lieu d'un lot vide, qui passerait tous les contrôles.
    """
    from pyspark.sql import functions as F
    from spark import transforms as tr

    bronze = spark.read.format("delta").load(lake("bronze", "events"))
    last = bronze.agg(F.max("ingestion_ts")).first()[0]
    if last is None:
        raise RuntimeError("bronze/events est vide : lancer le simulateur avant le DAG")
    bronze = bronze.where(F.col("ingestion_ts") >= F.lit(last) - F.expr(f"INTERVAL {hours} HOURS"))
    df = tr.parse_events(bronze).select(
        "event_id", "event_time", "event_type", "product_id", "price", "user_key", "user_session")

    ctx = gx.get_context(mode="file", project_root_dir=GX_ROOT)
    _no_progress_bars(ctx)
    name = "entree_silver_events"
    try:
        ds = ctx.data_sources.get("lakehouse")
    except Exception:
        ds = ctx.data_sources.add_spark(name="lakehouse")
    try:
        asset = ds.get_asset("bronze_events_increment")
    except Exception:
        asset = ds.add_dataframe_asset(name="bronze_events_increment")
    try:
        bd = asset.get_batch_definition("daily")
    except Exception:
        bd = asset.add_batch_definition_whole_dataframe("daily")
    try:
        ctx.suites.delete(name)
    except Exception:
        pass
    suite = ctx.suites.add(_suite(name, mostly=0.995, unique_ids=False))
    try:
        ctx.validation_definitions.delete(name)
    except Exception:
        pass
    vd = ctx.validation_definitions.add(gx.ValidationDefinition(name=name, data=bd, suite=suite))
    try:
        ctx.checkpoints.delete("shoppulse_entree_silver")
    except Exception:
        pass
    cp = ctx.checkpoints.add(gx.Checkpoint(
        name="shoppulse_entree_silver", validation_definitions=[vd],
        actions=[gx.checkpoint.UpdateDataDocsAction(name="data_docs")]))
    result = cp.run(batch_parameters={"dataframe": df})
    res = list(result.run_results.values())[0]
    s = _summary(res)
    s["rows"] = df.count()
    log.info("checkpoint entrée Silver : %s", s)
    return s
