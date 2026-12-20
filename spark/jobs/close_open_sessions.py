"""Clôture de fin de flux : ajoute à Gold les sessions restées ouvertes quand le flux s'arrête.

Gold ne reçoit une session que lorsque le filigrane dépasse sa fin (30 min d'inactivité, en temps
d'événement). À la fin d'un rejeu, plus aucun événement n'arrive : les dernières sessions restent dans
l'état du streaming et leur chiffre d'affaires manque dans Gold (écart Silver / Gold).

Lancé par le DAG (tâche cloture_fin_de_flux) : après FLUSH_IDLE_MIN minutes sans ingestion, le flux est
considéré terminé et ces sessions sont recalculées avec la MÊME règle (`tr.unclosed_sessions`, en batch),
puis ajoutées à gold/sessions. Juste après un rejeu, le job attend que ce délai soit écoulé ; si une nouvelle
ingestion arrive, le flux est actif et rien n'est clôturé. Les clés sont notées d'abord, dans
gold/sessions_fin_de_flux : si le flux reprend, le streaming ne les réécrit pas (garde dans
`pipeline._write_gold_sessions`).
Idempotent : écriture Delta avec txnAppId « fin_de_flux » et txnVersion = dernier event_time (epoch).

    python -m spark.jobs.close_open_sessions [--force]
"""
import argparse
import datetime as dt
import json
import os

from pyspark.sql import functions as F

from spark import transforms as tr
from spark.common import delta_append, lake, spark_session, wait_for_idle
from spark.pipeline import ABANDON_GAP_MIN, LOGIC_VERSION

IDLE_MIN = int(os.environ.get("FLUSH_IDLE_MIN", "10"))
KEY = ["user_session", "session_start"]
RES = "/opt/shoppulse/resultats"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--force", action="store_true", help="clôturer sans attendre la fin du délai d'inactivité")
    args = ap.parse_args()

    spark = spark_session("shoppulse-fin-de-flux", driver_memory="2g")

    def last_ingestion():
        return spark.read.format("delta").load(lake("silver", "events")).agg(F.max("ingestion_ts")).first()[0]

    last = last_ingestion()
    if last is None:
        print("silver/events vide : rien à clôturer")
        return
    print(f"clôture après {IDLE_MIN} min sans ingestion ; dernière ingestion : {last} UTC", flush=True)
    idle_min = wait_for_idle(last_ingestion, 0 if args.force else IDLE_MIN)
    if idle_min is None:
        print("flux actif (de nouvelles données arrivent) : rien à clôturer")
        return

    silver = spark.read.format("delta").load(lake("silver", "events"))
    last_event = silver.agg(F.max("event_time")).first()[0]
    gold = spark.read.format("delta").load(lake("gold", "sessions"))
    g = gold.agg(F.max("session_end").alias("end"), F.count(F.lit(1)).alias("n"),
                 F.sum("revenue").alias("rev")).first()
    gold_end = g["end"]
    todo = tr.unclosed_sessions(silver, gold, gold_end, ABANDON_GAP_MIN, LOGIC_VERSION)
    a = todo.agg(F.count(F.lit(1)).alias("n"), F.sum("revenue").alias("rev"),
                 F.sum(F.col("converted").cast("int")).alias("conv"),
                 F.sum(F.col("abandoned").cast("int")).alias("ab")).first()
    n = a["n"]
    version = int(last_event.replace(tzinfo=dt.timezone.utc).timestamp())
    if n:
        # les clés d'abord : si le job s'arrête entre les deux écritures, sa relance complète Gold
        keys = (todo.select(*KEY, "session_date").withColumn("closed_at", F.current_timestamp())
                .withColumn("motif", F.lit(f"flux inactif depuis {idle_min:.0f} min")))
        delta_append(keys, lake("gold", "sessions_fin_de_flux"), "fin_de_flux", version)
        delta_append(todo, lake("gold", "sessions"), "fin_de_flux", version, "session_date")

    silver_rev = silver.where(F.col("event_type") == "purchase").agg(F.sum("price")).first()[0] or 0.0
    gold_rev = spark.read.format("delta").load(lake("gold", "sessions")).agg(F.sum("revenue")).first()[0] or 0.0
    out = {"execute_le": dt.datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC"),
           "flux_inactif_depuis_min": round(idle_min, 1),
           "fin_derniere_session_gold_avant": str(gold_end), "dernier_evenement": str(last_event),
           "sessions_gold_avant": g["n"], "sessions_cloturees": n,
           "sessions_converties_cloturees": a["conv"] or 0, "sessions_abandonnees_cloturees": a["ab"] or 0,
           "chiffre_affaires_ajoute": round(a["rev"] or 0.0, 2),
           "ecart_ca_silver_gold_avant": round(silver_rev - (g["rev"] or 0.0), 2) + 0.0,      # + 0.0 : pas de « -0.0 »
           "ecart_ca_silver_gold_apres": round(silver_rev - gold_rev, 2) + 0.0}
    os.makedirs(RES, exist_ok=True)
    if n or not os.path.exists(f"{RES}/fin_de_flux.json"):  # une relance sans effet garde la preuve initiale
        with open(f"{RES}/fin_de_flux.json", "w", encoding="utf-8") as fh:
            json.dump(out, fh, indent=2, ensure_ascii=False)
    print(json.dumps(out, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
