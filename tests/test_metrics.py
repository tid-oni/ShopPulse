"""Métriques exposées à Prometheus : messages non lus sur toutes les partitions, remise à zéro quand une requête est au repos."""
from types import SimpleNamespace

from prometheus_client import REGISTRY

from spark.metrics import INPUT, PrometheusListener, unread_messages


def test_total_des_partitions():
    latest = '{"ecom.events": {"0": 100, "1": 250, "2": 80}}'
    end = '{"ecom.events": {"0": 90, "1": 200, "2": 80}}'
    assert unread_messages(latest, end) == 60


def test_partition_ou_topic_pas_encore_lus():
    latest = '{"shop.public.customers": {"0": 10, "1": 5}, "shop.public.orders": {"0": 7}}'
    end = '{"shop.public.customers": {"0": 10}}'
    assert unread_messages(latest, end) == 12


def test_requete_au_repos():
    """Après un arrêt du flux, les débits reviennent à zéro ; seules les requêtes qui lisent Kafka ont un retard."""
    listener = PrometheusListener()
    for i, name in enumerate(["bronze_test", "silver_test"]):
        listener.onQueryStarted(SimpleNamespace(id=i, name=name))
        INPUT.labels(name).set(1900)
        listener.onQueryIdle(SimpleNamespace(id=i))
    rate, lag = "shoppulse_stream_input_rows_per_second", "shoppulse_stream_kafka_unread_messages"
    assert [REGISTRY.get_sample_value(rate, {"query": q}) for q in ("bronze_test", "silver_test")] == [0, 0]
    assert [REGISTRY.get_sample_value(lag, {"query": q}) for q in ("bronze_test", "silver_test")] == [0, None]
