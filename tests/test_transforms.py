"""Tests de la logique métier partagée (spark/transforms.py) : règles de rejet, pseudonymisation,
déduplication et sessionisation. Ce sont les règles qui servent au flux ET au rejeu Kappa."""
import datetime as dt
import hashlib
import json
import os

import pytest
from pyspark.sql import functions as F

from spark import transforms as tr

SESSION = "0a1b2c3d-1111-2222-3333-444455556666"


def event(**kw):
    e = {"event_id": "e1", "event_time": "2019-10-01T10:00:00.000000000Z", "event_type": "view",
         "product_id": 1, "category_id": 10, "category_code": "electronics.smartphone", "brand": " Apple ",
         "price": 100.0, "user_id": 42, "user_session": SESSION}
    e.update(kw)
    return e


def bronze(spark, events):
    now = dt.datetime(2026, 12, 1, 12, 0, 0)
    rows = [(json.dumps(e), now, now) for e in events]
    return spark.createDataFrame(rows, "payload string, kafka_ts timestamp, ingestion_ts timestamp")


def reasons(spark, events):
    return [r["reject_reason"] for r in tr.parse_events(bronze(spark, events)).orderBy("event_id").collect()]


# ------------------------------------------------------------------ règles de rejet
def test_evenement_conforme_sans_motif(spark):
    r = tr.parse_events(bronze(spark, [event()])).first()
    assert r["reject_reason"] is None
    assert r["event_time"] == dt.datetime(2019, 10, 1, 10, 0, 0)
    assert r["event_date"] == dt.date(2019, 10, 1)


@pytest.mark.parametrize("champs, motif", [
    ({"event_time": "2019-13-45T99:00:00Z"}, "event_time_invalide"),
    ({"event_type": "clic"}, "event_type_inconnu"),
    ({"event_type": None}, "event_type_inconnu"),
    ({"user_session": ""}, "session_manquante"),
    ({"user_session": "   "}, "session_manquante"),
    ({"price": -5.0}, "prix_hors_bornes"),
    ({"price": 50000.01}, "prix_hors_bornes"),
    ({"price": None}, "prix_hors_bornes"),
    ({"product_id": None}, "product_id_null"),
    ({"user_id": None}, "user_id_null"),
    ({"event_id": None}, "event_id_null"),
])
def test_motifs_de_rejet(spark, champs, motif):
    assert reasons(spark, [event(**champs)]) == [motif]


def test_bornes_de_prix_incluses(spark):
    assert reasons(spark, [event(event_id="a", price=0.0), event(event_id="b", price=50000.0)]) == [None, None]


def test_json_illisible_rejete(spark):
    now = dt.datetime(2026, 12, 1)
    df = spark.createDataFrame([("pas du json", now, now)], "payload string, kafka_ts timestamp, ingestion_ts timestamp")
    assert tr.parse_events(df).first()["reject_reason"] == "event_id_null"


# ------------------------------------------------------------------ normalisation et pseudonymisation
def test_marque_et_categorie_normalisees(spark):
    r = tr.parse_events(bronze(spark, [event()])).first()
    assert r["brand"] == "apple"
    assert r["category_l1"] == "electronics"


def test_pseudonyme_sha256_sale(spark):
    r = tr.parse_events(bronze(spark, [event(user_id=493690536)])).first()
    attendu = hashlib.sha256(f"{os.environ['PSEUDO_SALT']}493690536".encode()).hexdigest()
    assert r["user_key"] == attendu and len(r["user_key"]) == 64


def test_silver_ne_contient_pas_l_identifiant_en_clair(spark):
    cols = tr.valid_events(tr.parse_events(bronze(spark, [event()]))).columns
    assert cols == tr.SILVER_EVENT_COLUMNS
    assert "user_id" not in cols and "payload" not in cols


def test_quarantaine_masque_l_identifiant(spark):
    q = tr.rejected_events(tr.parse_events(bronze(spark, [event(event_type="clic", user_id=123456)]))).first()
    assert q["reject_reason"] == "event_type_inconnu"
    assert "123456" not in q["payload"] and "<pseudonymise>" in q["payload"]


# ------------------------------------------------------------------ déduplication
def test_doublons_d_envoi_supprimes(spark):
    evs = [event(event_id="a"), event(event_id="a"), event(event_id="b", event_type="cart")]
    out = tr.valid_events(tr.parse_events(bronze(spark, evs)))
    assert sorted(r["event_id"] for r in out.collect()) == ["a", "b"]


def test_doublons_supprimes_en_flux(spark, tmp_path):
    """Chemin réellement utilisé par le pipeline : dropDuplicatesWithinWatermark sur un flux."""
    src = tmp_path / "bronze"
    src.mkdir()
    lines = [json.dumps(e) for e in (event(event_id="a"), event(event_id="a"), event(event_id="b"),
                                     event(event_id="c", price=-1.0))]
    (src / "part-0.json").write_text("\n".join(lines), encoding="utf-8")
    raw = (spark.readStream.text(str(src)).select(F.col("value").alias("payload"))
           .withColumn("kafka_ts", F.current_timestamp()).withColumn("ingestion_ts", F.current_timestamp()))
    out = tr.valid_events(tr.parse_events(raw))
    assert out.isStreaming
    q = (out.writeStream.format("memory").queryName("silver_test").outputMode("append")
         .option("checkpointLocation", str(tmp_path / "ckpt")).trigger(availableNow=True).start())
    q.awaitTermination(120)
    assert sorted(r["event_id"] for r in spark.table("silver_test").collect()) == ["a", "b"]


def test_rejets_exclus_de_silver(spark):
    evs = [event(event_id="a"), event(event_id="b", price=-1.0)]
    out = tr.valid_events(tr.parse_events(bronze(spark, evs)))
    assert [r["event_id"] for r in out.collect()] == ["a"]


# ------------------------------------------------------------------ sessionisation
def silver(spark, evs):
    return tr.valid_events(tr.parse_events(bronze(spark, evs)))


def t(minutes):
    return (dt.datetime(2019, 10, 1, 10, 0) + dt.timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%SZ")


def test_session_coupee_apres_inactivite(spark):
    evs = [event(event_id="1", event_time=t(0)), event(event_id="2", event_time=t(10)),
           event(event_id="3", event_time=t(55))]  # 45 min d'inactivité > 30 min
    s = tr.sessionize(silver(spark, evs), 30, "v1").orderBy("session_start").collect()
    assert [r["n_events"] for r in s] == [2, 1]
    assert s[0]["duration_s"] == 600
    assert s[0]["session_end"] == dt.datetime(2019, 10, 1, 10, 40)  # dernier événement + seuil


def test_seuil_plus_court_donne_plus_de_sessions(spark):
    evs = [event(event_id=str(i), event_time=t(m)) for i, m in enumerate([0, 20, 40, 60])]
    assert tr.sessionize(silver(spark, evs), 30, "v1").count() == 1
    assert tr.sessionize(silver(spark, evs), 15, "v2").count() == 4


def test_abandon_de_panier(spark):
    evs = [event(event_id="1", event_time=t(0)), event(event_id="2", event_time=t(1), event_type="cart", price=80.0)]
    s = tr.sessionize(silver(spark, evs), 30, "v1").first()
    assert s["abandoned"] and not s["converted"]
    assert s["cart_value"] == 80.0 and s["revenue"] == 0.0


def test_achat_sans_panier_converti_non_abandonne(spark):
    # beaucoup d'achats REES46 n'ont pas d'événement cart : ils ne comptent pas comme abandons
    evs = [event(event_id="1", event_time=t(0)), event(event_id="2", event_time=t(2), event_type="purchase", price=120.0)]
    s = tr.sessionize(silver(spark, evs), 30, "v1").first()
    assert s["converted"] and not s["abandoned"]
    assert s["revenue"] == 120.0


def test_panier_puis_achat_converti(spark):
    evs = [event(event_id="1", event_time=t(0), event_type="cart"),
           event(event_id="2", event_time=t(3), event_type="purchase")]
    s = tr.sessionize(silver(spark, evs), 30, "v1").first()
    assert s["converted"] and not s["abandoned"]
    assert (s["n_carts"], s["n_purchases"]) == (1, 1)


def test_cle_de_session_et_version(spark):
    evs = [event(event_id="1", event_time=t(0)), event(event_id="2", event_time=t(90))]
    s = tr.sessionize(silver(spark, evs), 30, "v2")
    # un même user_session donne deux sessions : la clé Gold est (user_session, session_start)
    assert s.select("user_session").distinct().count() == 1
    assert s.select("user_session", "session_start").distinct().count() == 2
    assert {r["logic_version"] for r in s.collect()} == {"v2"}
    assert {r["abandon_gap_min"] for r in s.collect()} == {30}


def test_colonnes_gold(spark):
    s = tr.sessionize(silver(spark, [event()]), 30, "v1")
    for c in ("session_date", "start_hour", "day_of_week", "converted", "abandoned", "main_category"):
        assert c in s.columns
    assert s.where(F.col("main_category") == "electronics").count() == 1


# ------------------------------------------------------------------ clôture de fin de flux
def test_cloture_de_fin_de_flux(spark, tmp_path):
    """Seules les sessions encore ouvertes sont reprises, en entier, et le résultat reste le même une fois ajouté à Gold."""
    ouverte, close = "0a1b2c3d-aaaa-2222-3333-444455556666", "0a1b2c3d-bbbb-2222-3333-444455556666"
    ev = silver(spark, [
        event(event_id="1", user_session=close, event_time=t(0)),
        event(event_id="2", user_session=ouverte, event_time=t(5)),
        event(event_id="3", user_session=ouverte, event_time=t(25), event_type="purchase", price=80.0),
    ])
    path = str(tmp_path / "gold")
    tr.sessionize(ev, 30, "v1").where(F.col("user_session") == close).write.parquet(path)   # émise par le flux
    gold = spark.read.parquet(path)
    gold_end = gold.agg(F.max("session_end")).first()[0]

    todo = tr.unclosed_sessions(ev, gold, gold_end, 30, "v1")
    r = todo.collect()
    assert [(x["user_session"], x["n_events"], x["revenue"]) for x in r] == [(ouverte, 2, 80.0)]

    todo.write.mode("append").parquet(path)
    assert todo.count() == 1            # un cache serait recalculé ici, et la jointure écarterait la session
    gold = spark.read.parquet(path)
    assert gold.count() == 2
    assert tr.unclosed_sessions(ev, gold, gold_end, 30, "v1").count() == 0      # relance sans effet
