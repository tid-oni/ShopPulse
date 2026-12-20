"""Tests du scoring temps réel (ml/live_scoring.py) avec des tables en mémoire et un faux modèle :
statut des paniers, décision de relance (seuil + consentement) et absence de fuite d'information
(l'historique du client se limite aux sessions que Gold avait déjà clôturées)."""
import datetime as dt

import pytest
from pyspark.ml.functions import array_to_vector
from pyspark.sql import functions as F

from ml.live_scoring import score_batch
from spark import transforms as tr

D = dt.datetime
NOW = D(2019, 10, 10, 12, 0)
S_A, S_B, S_C, S_D, S_E, S_F, S_G = (f"session-{c}" for c in "abcdefg")


def ev(i, session, key, t, typ, price=10.0):
    return (f"e{i}", t, t.date(), typ, 1, 10, "electronics.audio", "electronics", "x", price, key, session, t, t)


SILVER = [
    # A : panier il y a 10 min -> en cours
    ev(1, S_A, "ka", D(2019, 10, 10, 11, 40), "view"), ev(2, S_A, "ka", D(2019, 10, 10, 11, 50), "cart", 99.0),
    # B : panier puis plus rien depuis 1 h 55 -> inactif (abandon détecté)
    ev(3, S_B, "kb", D(2019, 10, 10, 10, 0), "view"), ev(4, S_B, "kb", D(2019, 10, 10, 10, 5), "cart", 50.0),
    # C : panier puis achat
    ev(5, S_C, "kc", D(2019, 10, 10, 11, 0), "cart"), ev(6, S_C, "kc", D(2019, 10, 10, 11, 10), "purchase"),
    # D : vues seulement (aucun panier) ; son dernier clic fixe "maintenant"
    ev(7, S_D, "kd", D(2019, 10, 10, 11, 55), "view"), ev(8, S_D, "kd", NOW, "view"),
    # E : ancienne session du même user_session (5 h) puis nouvelle session à 11 h 30
    ev(9, S_E, "ke", D(2019, 10, 10, 5, 0), "cart"),
    ev(10, S_E, "ke", D(2019, 10, 10, 11, 30), "view"), ev(11, S_E, "ke", D(2019, 10, 10, 11, 35), "cart"),
    # F : panier juste avant le batch (encore « en cours » au batch précédent), plus aucun clic ensuite
    ev(12, S_F, "kf", D(2019, 10, 10, 9, 45), "view"), ev(13, S_F, "kf", D(2019, 10, 10, 9, 50), "cart"),
    # G : panier inactif bien avant le batch : déjà traité, on ne le renote pas
    ev(14, S_G, "kg", D(2019, 10, 10, 8, 0), "cart"),
]
HISTORY_KA = [  # sessions passées du client ka
    ev(20, "old-1", "ka", D(2019, 10, 9, 15, 0), "view"), ev(21, "old-1", "ka", D(2019, 10, 9, 15, 5), "purchase"),
    # finit à 11 h 35 : Gold ne l'a pas encore clôturée à midi (filigrane 30 min) -> ne doit pas compter
    ev(22, "old-2", "ka", D(2019, 10, 10, 10, 50), "view"), ev(23, "old-2", "ka", D(2019, 10, 10, 11, 5), "cart"),
]
SCHEMA = ("event_id string, event_time timestamp, event_date date, event_type string, product_id long, "
          "category_id long, category_code string, category_l1 string, brand string, price double, "
          "user_key string, user_session string, kafka_ts timestamp, ingestion_ts timestamp")


class FakeModel:
    """p_achat = 0,6 + 0,1 x nombre de sessions passées : rend visible l'historique utilisé."""

    def transform(self, df):
        p = F.least(F.lit(0.99), F.lit(0.6) + F.lit(0.1) * F.col("prev_sessions"))
        return df.withColumn("probability", array_to_vector(F.array(F.lit(1.0) - p, p)))


class FakeChampion:
    """Version 3, seuil de décision 0,5 (dans MLflow : tag « seuil_decision » de la version)."""

    def __init__(self, threshold=0.5):
        self.threshold = threshold

    def get(self):
        return FakeModel(), 3, self.threshold


@pytest.fixture(scope="module")
def scored(spark):
    silver = spark.createDataFrame(SILVER, SCHEMA)
    # Gold est une table matérialisée : sans localCheckpoint(), Spark pousserait le filtre sur session_end
    # sous la fusion des fenêtres de session et tronquerait les sessions (voir test dédié ci-dessous)
    # B est déjà clôturée dans Gold au moment où elle est notée (rattrapage d'un retard)
    gold = tr.sessionize(spark.createDataFrame(HISTORY_KA + SILVER[2:4], SCHEMA), 30, "v1").localCheckpoint()
    cust = spark.createDataFrame(
        [(k, "Rabat", k != "ke", D(2019, 1, 1)) for k in ("ka", "kb", "kc", "kd", "ke", "kf", "kg")],
        "user_key string, city string, marketing_consent boolean, created_at timestamp")
    tables = {("silver", "events"): silver, ("gold", "sessions"): gold, ("silver", "customers"): cust}
    batch = silver.where(F.col("event_time") >= D(2019, 10, 10, 10, 0))  # le micro-batch : 10 h -> midi
    scores, now = score_batch(batch, FakeChampion(), 30, "v1", load=lambda layer, name: tables[(layer, name)])
    rows = scores.collect()
    scores.unpersist()
    return rows, now


def by_session(rows):
    out = {}
    for r in rows:
        out.setdefault(r["user_session"], []).append(r)
    return out


def test_maintenant_est_le_dernier_clic_du_batch(scored):
    assert scored[1] == NOW


def test_seules_les_sessions_avec_panier_sont_notees(scored):
    assert set(by_session(scored[0])) == {S_A, S_B, S_C, S_E, S_F}


def test_statuts(scored):
    s = by_session(scored[0])
    assert s[S_A][0]["statut"] == "en_cours"
    assert s[S_B][0]["statut"] == "inactif"
    assert s[S_C][0]["statut"] == "achat"


def test_panier_en_cours_au_batch_precedent_devient_inactif(scored):
    """Sans nouveau clic, un panier « en cours » doit être réévalué : c'est lui qu'on veut relancer."""
    f = by_session(scored[0])[S_F]
    assert len(f) == 1 and f[0]["statut"] == "inactif" and f[0]["cible_relance"]


def test_session_deja_dans_gold_hors_de_son_propre_historique(scored):
    # B figure déjà dans Gold : elle ne doit pas se compter elle-même (prev_sessions = 0 -> p = 0,6)
    b = by_session(scored[0])[S_B]
    assert len(b) == 1 and b[0]["p_achat"] == pytest.approx(0.6)


def test_decision_de_relance(scored):
    s = by_session(scored[0])
    assert s[S_A][0]["cible_relance"] and s[S_B][0]["cible_relance"]
    assert not s[S_C][0]["cible_relance"]          # a acheté : jamais relancé
    assert not s[S_E][0]["cible_relance"]          # pas de consentement marketing (RGPD)
    assert all(r["model_version"] == 3 and r["event_time_ref"] == NOW for r in scored[0])


def test_ancienne_session_du_meme_user_session_non_renotee(scored):
    e = by_session(scored[0])[S_E]
    assert len(e) == 1 and e[0]["session_start"] == D(2019, 10, 10, 11, 30)


def test_historique_sans_fuite(scored):
    # ka : seule la session du 9/10 était clôturée par Gold à midi -> prev_sessions = 1 -> p = 0,7
    a = by_session(scored[0])[S_A][0]
    assert a["p_achat"] == pytest.approx(0.7)
    assert a["cart_value"] == pytest.approx(99.0)


def test_filtre_sur_fenetre_de_session_a_materialiser(spark):
    """Piège Spark 3.5 documenté : en batch, un filtre sur session_end juste après session_window est
    poussé avant la fusion des sessions. On filtre donc toujours une table Gold matérialisée."""
    lazy = tr.sessionize(spark.createDataFrame(HISTORY_KA, SCHEMA), 30, "v1")
    cut = D(2019, 10, 10, 11, 30)
    stored = lazy.localCheckpoint().where(F.col("session_end") <= cut).select("user_session").collect()
    assert [r["user_session"] for r in stored] == ["old-1"]
