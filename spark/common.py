"""Session Spark commune : Delta Lake + MinIO (S3A), chemins du lakehouse, écritures exactement-une-fois."""
import datetime as dt
import os
import time

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

LAKEHOUSE = os.environ.get("LAKEHOUSE", "s3a://lakehouse")
CHECKPOINTS = os.environ.get("CHECKPOINTS", "/checkpoints")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
EVENTS_TOPIC = "ecom.events"
CDC_TOPIC_PATTERN = r"shop\.public\..*"


def lake(*parts: str) -> str:
    """Chemin d'une table du lakehouse, ex. lake('silver', 'events')."""
    return "/".join([LAKEHOUSE, *parts])


def ckpt(name: str) -> str:
    return f"{CHECKPOINTS}/{name}"


def spark_session(app: str, driver_memory: str = "2g", shuffle_partitions: int = 8,
                  hive: bool = False, extra: dict = None) -> SparkSession:
    # SPARK_DRIVER_MEMORY (docker-compose.yml) prime sur la valeur demandée par le job
    builder = (
        SparkSession.builder.appName(app)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", driver_memory))
        .config("spark.driver.maxResultSize", "512m")
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.scheduler.mode", "FAIR")
        # Delta Lake
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        # Etat des agrégations streaming
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        .config("spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage", "true")
        .config("spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB", os.environ.get("ROCKSDB_MAX_MB", "512"))
        # MinIO via S3A
        .config("spark.hadoop.fs.s3a.endpoint", os.environ.get("S3_ENDPOINT", "http://minio:9000"))
        .config("spark.hadoop.fs.s3a.access.key", os.environ["S3_ACCESS_KEY"])       # compte propre au composant
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["S3_SECRET_KEY"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if os.environ.get("STATE_STORE", "rocksdb") == "memory":
        # magasin d'état en mémoire (HDFSBackedStateStore) : suffisant quand l'état est petit (rejeu)
        builder = builder.config("spark.sql.streaming.stateStore.providerClass",
                                 "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider")
    if hive:  # catalogue Hive (métastore Derby local) : utilisé par le serveur Thrift Spark SQL
        builder = (builder.config("spark.sql.catalogImplementation", "hive")
                   .config("spark.sql.warehouse.dir", os.environ.get("SPARK_WAREHOUSE", "/tmp/spark-warehouse")))
    for k, v in (extra or {}).items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def s3_client(resource: bool = False):
    """Client S3 (boto3) vers MinIO, avec le même compte que Spark (svc-streaming ou svc-batch selon le service)."""
    import boto3
    return (boto3.resource if resource else boto3.client)(
        "s3", endpoint_url=os.environ.get("S3_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.environ["S3_ACCESS_KEY"], aws_secret_access_key=os.environ["S3_SECRET_KEY"])


def wait_for_idle(last_write, idle_min: float, poll_s: float = 30, now=dt.datetime.utcnow, sleep=time.sleep):
    """Attend que le flux n'ait rien écrit depuis idle_min minutes ; last_write() rend l'heure UTC du dernier ajout.

    Rend la durée d'inactivité en minutes, ou None dès qu'un nouvel ajout arrive : le flux est alors actif.
    """
    start = last_write()
    while True:
        idle = (now() - start).total_seconds() / 60
        if idle >= idle_min:
            return idle
        sleep(min(poll_s, (idle_min - idle) * 60))
        if last_write() != start:
            return None


def pseudonymize(col: Column) -> Column:
    """Pseudonymisation RGPD : SHA-256 salé de l'identifiant client (sel secret hors dépôt)."""
    salt = os.environ["PSEUDO_SALT"]
    return F.sha2(F.concat(F.lit(salt), col.cast("string")), 256)


# ---------------------------------------------------------------- exactement-une-fois
# Après un redémarrage, Spark peut rejouer le dernier micro-batch (garantie "au moins une fois").
# - Delta : écritures idempotentes (txnAppId + txnVersion = batch_id) -> un batch déjà écrit est ignoré.
# - PostgreSQL : le batch est enregistré dans batch_log dans la même transaction que les compteurs.
def delta_append(df: DataFrame, path: str, query: str, batch_id: int, partition: str = None):
    w = (df.write.format("delta").mode("append")
         .option("txnAppId", query).option("txnVersion", batch_id))
    if partition:
        w = w.partitionBy(partition)
    w.save(path)


def first_time(cur, query: str, batch_id: int) -> bool:
    cur.execute("""CREATE TABLE IF NOT EXISTS batch_log (
                     query text, batch_id bigint, done_at timestamptz DEFAULT now(),
                     PRIMARY KEY (query, batch_id))""")
    cur.execute("INSERT INTO batch_log (query, batch_id) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                (query, batch_id))
    return cur.rowcount == 1
