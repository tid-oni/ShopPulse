"""Scoring temps réel des paniers.

À chaque micro-batch de silver/events, les sessions récentes qui contiennent un panier (celles du batch, et celles
encore en cours à la fin du batch précédent) sont re-sessionisées avec la règle de Gold (`tr.sessionize`), enrichies
des variables de l'entraînement (`ml.features.features_from_sessions`) puis notées par le modèle « champion » du
registre MLflow.
Aucune règle n'est réécrite : le flux, le rejeu, l'entraînement et le scoring partagent le même code.

Statut d'une session avec panier, vu à l'instant `now` (heure d'événement la plus récente du batch) :
- en_cours : panier sans achat, dernier clic il y a moins de 30 min ;
- inactif  : panier sans achat et 30 min sans clic -> abandon détecté, relance possible tout de suite
             (Gold ne clôture la session qu'au passage du filigrane, le scoring batch qu'au DAG suivant) ;
- achat    : la session a fini par acheter -> une relance éventuelle est annulée.
Relance déclenchée = panier sans achat + p_achat >= seuil + consentement marketing (RGPD).
"""
import datetime as dt
import logging
import os
import time

from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ml import registry
from ml.features import CUSTOMER_COLUMNS, features_from_sessions
from spark import transforms as tr
from spark.common import lake

log = logging.getLogger("live_scoring")

LOOKBACK_H = int(os.environ.get("LIVE_LOOKBACK_H", "12"))
RECHECK_MARGIN_MIN = 5      # marge entre la fin d'un batch et le premier clic du suivant

LIVE_COLUMNS = ["user_session", "session_start", "session_date", "user_key", "statut", "event_time_ref",
                "n_events", "n_views", "n_carts", "cart_value", "duration_s", "main_category",
                "marketing_consent", "p_achat", "cible_relance", "model_version"]


class Champion:
    """Modèle champion chargé une fois, rechargé si l'alias pointe vers une nouvelle version."""

    def __init__(self, check_every_s: int = 120):
        self.model, self.version, self.threshold, self._checked, self.every = None, None, None, 0.0, check_every_s

    def available(self) -> bool:
        try:
            registry.champion()
            return True
        except Exception:
            return False

    def get(self):
        if self.model is None or time.time() - self._checked > self.every:
            self._checked = time.time()
            try:
                v, threshold = registry.champion()
                if v != self.version:
                    self.model = registry.load(v)
                    log.info("modèle champion chargé : %s version %s, seuil %s", registry.MODEL_NAME, v, threshold)
                self.version, self.threshold = v, threshold
            except Exception as exc:  # registre indisponible : on garde le modèle courant
                log.warning("registre MLflow indisponible : %s", exc)
        return self.model, self.version, self.threshold


def score_batch(batch: DataFrame, champion, gap_minutes: int, logic_version: str, load=None):
    """Note les sessions avec panier touchées par le batch ou encore en cours juste avant lui.

    Sans cette seconde catégorie, un panier « en cours » en fin de batch et jamais recliqué ne passerait
    jamais à « inactif » : la relance ne partirait pas.

    Renvoie (scores, now) ; `scores` est matérialisé (persist) : l'appelant doit faire unpersist().
    `load(couche, table)` lit une table du lakehouse (remplacé par des DataFrames en mémoire dans les tests).
    """
    spark = batch.sparkSession
    if load is None:
        def load(layer, name):
            return spark.read.format("delta").load(lake(layer, name))
    bounds = batch.agg(F.min("event_time").alias("tmin"), F.max("event_time").alias("now")).first()
    if bounds["now"] is None:
        return None, None
    now = bounds["now"]
    # fenêtre à réévaluer : le batch + la durée d'inactivité qui le précède. Un clic très en retard
    # (fichier Silver réécrit par un effacement RGPD) ne doit pas faire renoter tout le mois.
    start = max(bounds["tmin"], now - dt.timedelta(hours=LOOKBACK_H))
    window_start = start - dt.timedelta(minutes=gap_minutes + RECHECK_MARGIN_MIN)
    since = window_start - dt.timedelta(hours=LOOKBACK_H)

    # 1. état des sessions touchées à l'instant now (même règle de sessionisation que Gold)
    recent = (load("silver", "events")
              .where(F.col("event_date") >= F.lit(since.date()))
              .where((F.col("event_time") >= F.lit(since)) & (F.col("event_time") <= F.lit(now))))
    # premier clic de la fenêtre par user_session : la session qui le contient finit forcément après lui,
    # les sessions plus anciennes du même user_session (coupées par l'inactivité) finissent avant
    touched = (recent.where(F.col("event_time") >= F.lit(window_start))
               .groupBy("user_session").agg(F.min("event_time").alias("_first_in_window")))
    ev = (recent.join(F.broadcast(touched.select("user_session")), "user_session", "left_semi"))
    cur = (tr.sessionize(ev, gap_minutes, logic_version)
           .where(F.col("n_carts") > 0)
           .join(F.broadcast(touched), "user_session")
           .where(F.col("session_end") > F.col("_first_in_window"))
           .drop("_first_in_window")
           .withColumn("_live", F.lit(True))
           .persist())
    try:
        if cur.isEmpty():
            return None, now
        model, version, threshold = champion.get()
        if model is None:
            log.warning("pas de modèle champion : batch non noté")
            return None, now

        # 2. historique du client tel que Gold le connaissait à cet instant (sessions clôturées)
        keys = cur.select("user_key").distinct()
        hist = (load("gold", "sessions")
                .where(F.col("session_end") <= F.lit(now - dt.timedelta(minutes=gap_minutes)))
                .join(F.broadcast(keys), "user_key", "left_semi")
                # la session notée est peut-être déjà dans Gold : elle ne fait pas partie de son historique
                .join(F.broadcast(cur.select("user_session", "session_start")),
                      ["user_session", "session_start"], "left_anti")
                .select(*[c for c in cur.columns if c != "_live"])
                .withColumn("_live", F.lit(False)))
        cust = (load("silver", "customers").select(*CUSTOMER_COLUMNS)
                .join(F.broadcast(keys), "user_key", "left_semi"))
        feats = features_from_sessions(hist.unionByName(cur), cust).where("_live")

        # 3. notation et décision de relance
        statut = (F.when(F.col("n_purchases") > 0, "achat")
                  .when(F.col("session_end") > F.lit(now), "en_cours").otherwise("inactif"))
        scores = (model.transform(feats)
                  .withColumn("p_achat", vector_to_array("probability")[1])
                  .withColumn("statut", statut)
                  .withColumn("marketing_consent", F.coalesce("marketing_consent", F.lit(False)))
                  .withColumn("cible_relance", (F.col("n_purchases") == 0) & (F.col("p_achat") >= threshold)
                              & F.col("marketing_consent"))
                  .withColumn("event_time_ref", F.lit(now))
                  .withColumn("model_version", F.lit(version))
                  .select(*LIVE_COLUMNS)
                  .persist())
        scores.count()
        return scores, now
    finally:
        cur.unpersist()
