"""Renote tout l'historique avec le modèle champion courant (nouveau modèle, nouveau seuil, règle modifiée).

Rien n'est effacé : l'état précédent est mis de côté sous un nom horodaté.
- checkpoint : /checkpoints/live_scoring -> /checkpoints/archives/live_scoring_<horodatage>
- PostgreSQL : paniers_live -> paniers_live_<horodatage>, nouvelle table vide pour Grafana
- Delta      : gold/live_scores repart d'une version vide, l'ancienne reste lisible (versionAsOf, 7 jours)
Au redémarrage, le flux crée un nouveau checkpoint, donc un nouvel identifiant d'écriture : ses lots ne sont
pas confondus avec ceux de l'ancien passage (pipeline.checkpoint_id).

    docker compose stop streaming
    docker compose run --rm --no-deps batch python -m spark.jobs.restart_live_scoring
    docker compose up -d streaming
"""
import datetime as dt
import os
import sys

from delta.tables import DeltaTable

from spark.common import ckpt, lake, spark_session
from spark.pipeline import PANIERS_LIVE_DDL, serving_conn


def main():
    stamp = dt.datetime.utcnow().strftime("%Y%m%d_%H%M")
    with serving_conn() as c, c.cursor() as cur:
        cur.execute(PANIERS_LIVE_DDL)
        cur.execute("SELECT count(*), coalesce(max(last_scored_at) > now() - interval '2 minutes', false) FROM paniers_live")
        rows, active = cur.fetchone()
        if active and "--force" not in sys.argv:
            print("le scoring temps réel écrit encore : arrêter d'abord le service streaming")
            sys.exit(1)
        if rows:
            cur.execute(f"ALTER TABLE paniers_live RENAME TO paniers_live_{stamp}")
            cur.execute(PANIERS_LIVE_DDL)
            print(f"serving.paniers_live : {rows} sessions archivées dans paniers_live_{stamp}")

    if os.path.isdir(ckpt("live_scoring")):
        os.makedirs(ckpt("archives"), exist_ok=True)
        os.rename(ckpt("live_scoring"), ckpt(f"archives/live_scoring_{stamp}"))
        print(f"checkpoint archivé : {ckpt(f'archives/live_scoring_{stamp}')}")

    spark = spark_session("shoppulse-restart-live-scoring", driver_memory="1g")
    path = lake("gold", "live_scores")
    if DeltaTable.isDeltaTable(spark, path):
        old = DeltaTable.forPath(spark, path).history(1).first()["version"]
        (spark.read.format("delta").load(path).limit(0).write.format("delta").mode("overwrite").save(path))
        print(f"gold/live_scores : nouvelle version vide, l'ancienne se relit avec versionAsOf {old}")
    print("prêt : docker compose up -d streaming renote tout Silver avec le champion courant")


if __name__ == "__main__":
    main()
