"""Métriques Prometheus des requêtes Structured Streaming (http://streaming:9108/metrics).

Un StreamingQueryListener reçoit la progression de chaque micro-batch : retard sur Kafka (messages non lus,
toutes partitions confondues), débits d'entrée et de traitement, lignes et durée des batchs, filigrane.
Le retard de Spark ne peut pas venir de kafka-exporter : Structured Streaming ne commite pas d'offsets de
groupe de consommateurs, il les garde dans ses checkpoints.
"""
import datetime as dt
import json
import logging
import time

from prometheus_client import Gauge, start_http_server
from pyspark.sql.streaming import StreamingQueryListener

log = logging.getLogger("metrics")
Q = ["query"]
INPUT = Gauge("shoppulse_stream_input_rows_per_second", "Débit d'entrée du dernier micro-batch", Q)
PROCESSED = Gauge("shoppulse_stream_processed_rows_per_second", "Débit de traitement du dernier micro-batch", Q)
ROWS = Gauge("shoppulse_stream_batch_input_rows", "Lignes lues par le dernier micro-batch", Q)
DURATION = Gauge("shoppulse_stream_batch_duration_seconds", "Durée du dernier micro-batch", Q)
BATCH = Gauge("shoppulse_stream_batch_id", "Numéro du dernier micro-batch", Q)
LAG = Gauge("shoppulse_stream_kafka_unread_messages", "Messages Kafka restant à lire, toutes partitions", Q)
WATERMARK = Gauge("shoppulse_stream_watermark_timestamp_seconds", "Filigrane (temps d'événement)", Q)
LAST = Gauge("shoppulse_stream_last_progress_timestamp_seconds", "Heure du dernier micro-batch", Q)
KAFKA_QUERIES = ("bronze_", "replay_")      # préfixes des requêtes qui lisent Kafka ; les autres lisent une table Delta


def _epoch(iso: str) -> float:
    return dt.datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()


def unread_messages(latest_offset: str, end_offset: str) -> int:
    """Messages pas encore lus : {"topic": {"partition": offset}}, dernier offset disponible moins dernier offset lu.

    Spark ne fournit que le minimum, la moyenne et le maximum par partition ; ici, le total.
    """
    latest, end = json.loads(latest_offset), json.loads(end_offset)
    return sum(offset - end.get(topic, {}).get(partition, 0)
               for topic, partitions in latest.items() for partition, offset in partitions.items())


class PrometheusListener(StreamingQueryListener):
    def __init__(self):
        self.names = {}         # l'événement « au repos » ne donne que l'identifiant de la requête

    def onQueryStarted(self, event):
        self.names[event.id] = event.name or str(event.id)

    def onQueryIdle(self, event):
        """Rien de nouveau à lire. Sans cette remise à zéro, Grafana garderait le débit du dernier micro-batch."""
        q = self.names.get(event.id, str(event.id))
        for gauge in (INPUT, PROCESSED, ROWS):
            gauge.labels(q).set(0)
        if q.startswith(KAFKA_QUERIES):
            LAG.labels(q).set(0)

    def onQueryTerminated(self, event):
        pass

    def onQueryProgress(self, event):
        try:
            p = event.progress
            q = p.name or str(p.id)
            INPUT.labels(q).set(p.inputRowsPerSecond or 0.0)
            PROCESSED.labels(q).set(p.processedRowsPerSecond or 0.0)
            ROWS.labels(q).set(p.numInputRows or 0)
            DURATION.labels(q).set((p.batchDuration or 0) / 1000.0)
            BATCH.labels(q).set(p.batchId)
            LAST.labels(q).set(time.time())
            for s in p.sources or []:
                m = s.metrics or {}
                if "maxOffsetsBehindLatest" in m:        # source Kafka (Delta open source ne donne pas son retard)
                    LAG.labels(q).set(unread_messages(s.latestOffset, s.endOffset))
            wm = (p.eventTime or {}).get("watermark")
            if wm:
                WATERMARK.labels(q).set(_epoch(wm))
        except Exception as exc:  # la supervision ne doit jamais gêner le flux
            log.warning("métriques non mises à jour : %s", exc)


def start(spark, port: int):
    start_http_server(port)
    spark.streams.addListener(PrometheusListener())
    log.info("métriques Prometheus exposées sur :%s/metrics", port)
