"""Droit à l'effacement (RGPD art. 17) de bout en bout.

Pour un client :
 1. suppression dans la base opérationnelle (customers, orders) -> Debezium propage les DELETE en CDC
    et le pipeline les applique à silver/customers et silver/orders ;
 2. suppression dans toutes les tables Delta (Bronze, Silver, Gold) : DELETE par user_key
    (pseudonyme) ou par identifiant brut dans les charges Bronze ; même DELETE dans les tables de
    service qui portent le pseudonyme (paniers_live, scoring temps réel) ;
 3. VACUUM : les anciens fichiers Parquet qui contenaient encore les données sont physiquement
    supprimés (sinon le time travel Delta permettrait de les relire) ;
 4. journal d'audit (governance/erasure_log) : numéro et date de la demande, pseudonyme, nombre de lignes par table.
gold/sessions_fin_de_flux n'est pas purgée : elle ne contient que des identifiants de session, sans lien avec le
client une fois les autres tables purgées, et elle empêche le flux de réécrire une session déjà effacée.

Usage :
  python -m governance.rgpd_erase --customer-id 512475445   (demande immédiate)
  python -m governance.rgpd_erase --pending                 (demandes en attente, tâche Airflow)
Limites connues :
- les messages restent dans Kafka jusqu'à la fin de la rétention (30 jours). Un rejeu Kappa lancé dans ce délai recrée
  les sessions du client dans gold/sessions_v2 : relancer ensuite l'effacement, qui purge aussi cette table ;
- la demande reste dans shop.erasure_requests avec l'identifiant du client : elle prouve qu'elle a été reçue, et le
  simulateur la lit pour ne plus rien envoyer pour ce client.
"""
import argparse
import datetime as dt
import hashlib
import os
import random
import time

import psycopg2
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from governance.metadonnees import TABLES_A_EFFACER
from spark.common import lake, spark_session

VACUUM_HOURS = int(os.environ.get("ERASE_VACUUM_HOURS", "0"))


def user_key(customer_id: int) -> str:
    return hashlib.sha256(f"{os.environ['PSEUDO_SALT']}{customer_id}".encode()).hexdigest()


def shop_conn():
    c = psycopg2.connect(os.environ["SHOP_DB_URL"])
    c.autocommit = True
    return c


def serving_conn():
    c = psycopg2.connect(host="postgres", dbname="serving", user="postgres",
                         password=os.environ["POSTGRES_PASSWORD"])
    c.autocommit = True
    return c


def serving_tables(cur):
    """Tables de service qui portent le pseudonyme : paniers_live et ses archives (restart_live_scoring)."""
    cur.execute("""SELECT table_name FROM information_schema.columns
                   WHERE table_schema = 'public' AND column_name = 'user_key' ORDER BY 1""")
    return [r[0] for r in cur.fetchall()]


def pending_requests(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT request_id, customer_id FROM erasure_requests WHERE status = 'pending' ORDER BY 1")
        return cur.fetchall()


def delete_with_retry(spark, path, condition, attempts=10):
    """Supprime les lignes et rend leur nombre, pour le journal d'audit.

    Delta (isolation Serializable) refuse le DELETE si le flux a ajouté des fichiers à la table pendant qu'il tournait :
    cela arrive dès que le simulateur envoie des clics. L'attente est tirée au hasard pour ne pas retomber à chaque essai
    au même moment du cycle de 15 s du flux.
    """
    if not DeltaTable.isDeltaTable(spark, path):
        return 0
    t = DeltaTable.forPath(spark, path)
    for i in range(attempts):
        before = t.history(1).first()["version"]
        try:
            t.delete(condition)
            break
        except Exception as exc:  # conflit avec une écriture streaming concurrente
            if i == attempts - 1:
                raise
            print(f"  conflit sur {path}, nouvel essai ({exc.__class__.__name__})")
            time.sleep(random.uniform(1, 15))
    # Seulement les DELETE écrits depuis : sans ligne à supprimer, Delta n'écrit aucune version et la dernière de
    # l'historique est celle d'un autre effacement ; le flux a aussi pu écrire entre-temps
    done = t.history(50).where((F.col("version") > before) & (F.col("operation") == "DELETE"))
    return sum(int(r[0].get("numDeletedRows", 0)) for r in done.select("operationMetrics").collect())


def erase(spark, conn, request_id, customer_id):
    key = user_key(customer_id)
    print(f"demande {request_id} : client {customer_id} -> pseudonyme {key[:12]}...")
    report = {}

    # 1. base opérationnelle (le CDC propage les suppressions)
    with conn.cursor() as cur:
        cur.execute("DELETE FROM orders WHERE customer_id = %s", (customer_id,))
        report["pg.orders"] = cur.rowcount
        cur.execute("DELETE FROM customers WHERE customer_id = %s", (customer_id,))
        report["pg.customers"] = cur.rowcount

    # on laisse le temps au CDC d'arriver en Bronze avant de purger le Bronze
    cust_path = lake("silver", "customers")
    for _ in range(24):
        if not DeltaTable.isDeltaTable(spark, cust_path) or \
                spark.read.format("delta").load(cust_path).where(F.col("user_key") == key).isEmpty():
            break
        time.sleep(5)

    # 2. lakehouse
    report["bronze.events"] = delete_with_retry(
        spark, lake("bronze", "events"), F.col("payload").rlike(rf'"user_id":\s*{customer_id}[,}}]'))
    report["bronze.cdc"] = delete_with_retry(
        spark, lake("bronze", "cdc"), F.col("payload").rlike(rf'"customer_id":\s*{customer_id}[,}}]'))
    for layer, name in TABLES_A_EFFACER:
        report[f"{layer}.{name}"] = delete_with_retry(spark, lake(layer, name), F.col("user_key") == key)

    with serving_conn() as sc, sc.cursor() as cur:
        for t in serving_tables(cur):
            cur.execute(f"DELETE FROM {t} WHERE user_key = %s", (key,))
            report[f"serving.{t}"] = cur.rowcount

    # 3. suppression physique des anciennes versions
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    for layer, name in [("bronze", "events"), ("bronze", "cdc")] + TABLES_A_EFFACER:
        p = lake(layer, name)
        if DeltaTable.isDeltaTable(spark, p):
            DeltaTable.forPath(spark, p).vacuum(VACUUM_HOURS)

    # 4. audit : ni nom ni identifiant en clair, seulement le pseudonyme et les volumes
    spark.createDataFrame(
        [(int(request_id), key, dt.datetime.utcnow(), str(report), sum(v for v in report.values()))],
        "request_id long, user_key string, processed_at timestamp, details string, rows_deleted long",
    ).write.format("delta").mode("append").save(lake("governance", "erasure_log"))
    with conn.cursor() as cur:
        cur.execute("UPDATE erasure_requests SET status='done', processed_at=now() WHERE request_id=%s",
                    (request_id,))
    print("  supprimé :", {k: v for k, v in report.items() if v})


def main():
    ap = argparse.ArgumentParser()
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--customer-id", type=int)
    g.add_argument("--pending", action="store_true")
    args = ap.parse_args()

    conn = shop_conn()
    if args.customer_id:
        with conn.cursor() as cur:
            cur.execute("INSERT INTO erasure_requests (customer_id) VALUES (%s) RETURNING request_id",
                        (args.customer_id,))
    reqs = pending_requests(conn)
    if not reqs:
        print("aucune demande d'effacement en attente")
        return
    spark = spark_session("shoppulse-rgpd-erase", driver_memory="2g")
    for request_id, customer_id in reqs:
        erase(spark, conn, request_id, customer_id)


if __name__ == "__main__":
    main()
