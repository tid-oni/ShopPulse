"""Simulateur du site : suite du mois (--suite), reprise et clients effacés. Kafka et PostgreSQL sont remplacés."""
import datetime as dt
import json
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from generator import replay_events as sim

DEBUT = dt.datetime(2019, 10, 1)


class FauxCurseur:
    def __init__(self, effaces):
        self.effaces = effaces

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, query, params=None):
        self.query = query

    def fetchall(self):
        return [(c,) for c in self.effaces] if "erasure_requests" in self.query else []


class FauxCarnet:
    """Remplace le carnet de commandes : garde les achats reçus."""
    achats = []

    def __init__(self, conn):
        pass

    def create(self, purchases):
        self.achats.extend(purchases)

    def advance(self):
        pass

    def consent_changes(self, user_ids):
        pass


@pytest.fixture
def site(tmp_path, monkeypatch):
    """Petit site de 6 clics (clients 1, 2, 3) ; lancer(...) exécute le simulateur et rend les messages envoyés."""
    (tmp_path / "events").mkdir()
    users = [1, 2, 3, 1, 2, 3]
    pq.write_table(pa.table({
        "event_time": pa.array([DEBUT + dt.timedelta(minutes=i) for i in range(6)], pa.timestamp("ns")),
        "event_type": ["view", "cart", "view", "purchase", "view", "purchase"],
        "product_id": [10, 11, 12, 13, 14, 15], "price": [1.0] * 6,
        "user_id": users, "user_session": [f"s{u}" for u in users]}), tmp_path / "events" / "part-000.parquet")
    messages, effaces = [], set()

    class FauxProducteur:
        def __init__(self, conf):
            pass

        def produce(self, topic, key, value):
            messages.append(json.loads(value))

        def poll(self, _):
            pass

        def flush(self):
            pass

    class FausseConnexion:
        autocommit = False

        def cursor(self):
            return FauxCurseur(effaces)

    monkeypatch.setattr(sim, "EVENTS", str(tmp_path / "events"))
    monkeypatch.setattr(sim, "STATE", str(tmp_path / "etat.json"))
    monkeypatch.setattr(sim, "STATE_SUITE", str(tmp_path / "etat_suite.json"))
    for nom, valeur in (("FAULT_RATE", 0), ("DUP_RATE", 0), ("RATE", 1e9), ("CHUNK", 2), ("LIMIT", 0)):
        monkeypatch.setattr(sim, nom, valeur)
    monkeypatch.setattr(sim, "ensure_topic", lambda bootstrap: None)
    monkeypatch.setattr(sim, "Producer", FauxProducteur)
    monkeypatch.setattr(sim, "OrderBook", FauxCarnet)
    monkeypatch.setattr(FauxCarnet, "achats", [])
    monkeypatch.setattr(sim.psycopg2, "connect", lambda url: FausseConnexion())
    monkeypatch.setenv("SHOP_DB_URL", "sans-objet")

    def lancer(*args):
        messages.clear()
        monkeypatch.setattr(sys, "argv", ["replay_events", *args])
        sim.main()
        return list(messages)

    lancer.effaces = effaces
    return lancer


def heures(messages):
    return [dt.datetime.fromisoformat(m["event_time"][:19]) for m in messages]


def test_suite_refusee_avant_la_fin_du_mois(site):
    with pytest.raises(SystemExit):
        site("--suite")


def test_suite_rejoue_les_parcours_un_mois_plus_tard(site):
    octobre, novembre = site(), site("--suite")
    assert heures(octobre)[0] == DEBUT
    assert heures(novembre) == [t + dt.timedelta(days=31) for t in heures(octobre)]
    assert heures(novembre)[0] == dt.datetime(2019, 11, 1)
    # identifiants nouveaux : la déduplication de Silver ne les confond pas avec ceux d'octobre
    assert not {m["event_id"] for m in octobre} & {m["event_id"] for m in novembre}
    assert site() == []                                             # le mois d'octobre reste « terminé »


def test_suite_reprend_ou_elle_s_est_arretee(site, monkeypatch):
    site()
    monkeypatch.setattr(sim, "LIMIT", 2)
    debut = site("--suite")
    monkeypatch.setattr(sim, "LIMIT", 0)
    assert [m["product_id"] for m in debut + site("--suite")] == [10, 11, 12, 13, 14, 15]


def test_client_efface_ne_revient_pas(site):
    site()
    site.effaces.add(3)
    assert {m["user_id"] for m in site("--suite")} == {1, 2}
    assert [a["user_id"] for a in FauxCarnet.achats] == [1, 3, 1]    # octobre (1 et 3), puis novembre (1 seul)
