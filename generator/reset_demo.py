"""Remise à zéro de la démonstration (le référentiel clients et son flux CDC sont conservés).

Vide : lakehouse MinIO, checkpoints streaming, topic ecom.events, commandes PostgreSQL (+ topic CDC
des commandes), tables de monitoring "serving", état du simulateur. Il faut ensuite tout rejouer (~1 h 30) puis
relancer le DAG : pour une démo en direct, préférer « generator.replay_events --suite », qui n'efface rien.
Plus de 30 jours après le chargement des clients, Kafka n'a plus leurs messages : les régénérer avant le rejeu
(docker compose --profile setup run --rm seed python -m generator.seed_customers --force).
À lancer services producer et streaming arrêtés :
    docker compose stop producer streaming
    docker compose run --rm --no-deps batch python -m generator.reset_demo --yes
"""
import argparse
import os
import shutil
import time

import psycopg2
from confluent_kafka.admin import AdminClient

from generator.replay_events import STATE, STATE_SUITE
from spark.common import s3_client


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--yes", action="store_true", help="confirmer la suppression")
    args = ap.parse_args()
    if not args.yes:
        print("ajouter --yes pour confirmer")
        return

    # 1. commandes (Debezium ignore TRUNCATE : on supprime aussi leur topic CDC)
    with psycopg2.connect(os.environ["SHOP_DB_URL"]) as c, c.cursor() as cur:
        cur.execute("TRUNCATE orders RESTART IDENTITY")
        cur.execute("TRUNCATE erasure_requests RESTART IDENTITY")
    print("PostgreSQL shop : orders et erasure_requests vidées")

    # 2. topics Kafka
    admin = AdminClient({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")})
    topics = [t for t in ("ecom.events", "shop.public.orders") if t in admin.list_topics(timeout=10).topics]
    for t, f in admin.delete_topics(topics).items() if topics else []:
        f.result()
        print("topic supprimé :", t)
    time.sleep(3)

    # 3. lakehouse
    s3_client(resource=True).Bucket("lakehouse").objects.all().delete()
    print("MinIO : bucket lakehouse vidé")

    # 4. checkpoints
    for name in os.listdir("/checkpoints") if os.path.isdir("/checkpoints") else []:
        shutil.rmtree(f"/checkpoints/{name}", ignore_errors=True)
    print("checkpoints supprimés")

    # 5. tables de service
    with psycopg2.connect(host="postgres", dbname="serving", user="postgres",
                          password=os.environ["POSTGRES_PASSWORD"]) as c, c.cursor() as cur:
        cur.execute("TRUNCATE kpi_minute, sessions_minute")
        for t in ("rejects_minute", "quality_runs", "batch_log", "paniers_live"):
            cur.execute(f"DROP TABLE IF EXISTS {t}")
    print("serving : tables de monitoring vidées")

    for path in (STATE, STATE_SUITE):
        if os.path.exists(path):
            os.remove(path)
    print("état du simulateur réinitialisé - prêt pour un nouveau rejeu")


if __name__ == "__main__":
    main()
