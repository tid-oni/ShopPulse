"""Vérifie que le flux temps réel est vivant (dernière minute alimentée dans serving.kpi_minute)."""
import os
import sys

import psycopg2

MAX_DELAY_MIN = int(os.environ.get("FRESHNESS_MAX_MIN", "15"))
STRICT = os.environ.get("FRESHNESS_STRICT", "false").lower() == "true"

conn = psycopg2.connect(host="postgres", dbname="serving", user="postgres", password=os.environ["POSTGRES_PASSWORD"])
with conn, conn.cursor() as cur:
    cur.execute("SELECT max(minute), sum(events), extract(epoch FROM now() - max(minute)) / 60 FROM kpi_minute")
    last, total, delay = cur.fetchone()

if last is None:
    print("aucune donnée ingérée : lancer le simulateur (docker compose --profile replay up -d producer)")
    sys.exit(1)
print(f"dernière minute ingérée {last} (il y a {delay:.1f} min), {total:,} événements au total")
if delay > MAX_DELAY_MIN:
    msg = f"flux en retard de {delay:.0f} min (seuil {MAX_DELAY_MIN})"
    if STRICT:
        print("ERREUR :", msg)
        sys.exit(1)
    print("AVERTISSEMENT :", msg, "- on continue sur les données déjà présentes")
