"""Audit RGPD : où trouve-t-on encore un client ? (avant / après un effacement)

Usage : python -m governance.rgpd_audit --customer-id 493690536 [--etape avant|apres]
  --etape enregistre le résultat dans resultats/rgpd_demo.json (preuve avant / après effacement)
"""
import argparse
import json
import os

import psycopg2
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from governance.metadonnees import TABLES_A_EFFACER
from governance.rgpd_erase import serving_conn, serving_tables, user_key
from spark.common import lake, spark_session


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--customer-id", type=int, required=True)
    ap.add_argument("--etape", choices=["avant", "apres"], help="enregistre la preuve dans resultats/rgpd_demo.json")
    args = ap.parse_args()
    cid = args.customer_id
    key = user_key(cid)
    out = {}
    with psycopg2.connect(os.environ["SHOP_DB_URL"]) as c, c.cursor() as cur:
        for t in ("customers", "orders"):
            cur.execute(f"SELECT count(*) FROM {t} WHERE customer_id = %s", (cid,))
            out[f"postgres.{t}"] = cur.fetchone()[0]
    spark = spark_session("shoppulse-rgpd-audit", driver_memory="1536m")
    checks = [(("bronze", "events"), F.col("payload").rlike(rf'"user_id":\s*{cid}[,}}]')),
              (("bronze", "cdc"), F.col("payload").rlike(rf'"customer_id":\s*{cid}[,}}]'))]
    checks += [((layer, name), F.col("user_key") == key) for layer, name in TABLES_A_EFFACER]
    for (layer, name), cond in checks:
        p = lake(layer, name)
        if DeltaTable.isDeltaTable(spark, p):
            out[f"{layer}.{name}"] = spark.read.format("delta").load(p).where(cond).count()
    with serving_conn() as sc, sc.cursor() as cur:
        for t in serving_tables(cur):
            cur.execute(f"SELECT count(*) FROM {t} WHERE user_key = %s", (key,))
            out[f"serving.{t}"] = cur.fetchone()[0]
    print(json.dumps({"client": cid, "pseudonyme": key[:16] + "...", "lignes_trouvees": out,
                      "total": sum(out.values())}, indent=2, ensure_ascii=False))
    if args.etape:
        path = "/opt/shoppulse/resultats/rgpd_demo.json"
        demo = {}
        if os.path.exists(path):
            with open(path, encoding="utf-8") as fh:
                demo = json.load(fh)
        if demo.get("client_demo") != cid:
            demo = {}
        demo.update({"client_demo": cid, "pseudonyme": key[:16] + "...",
                     f"{args.etape}_effacement": out, f"total_{args.etape}": sum(out.values()),
                     "commande": "python -m governance.rgpd_erase --customer-id <id>  puis  "
                                 "python -m governance.rgpd_audit --customer-id <id>"})
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(demo, fh, indent=2, ensure_ascii=False)
        print("preuve enregistrée :", path)


if __name__ == "__main__":
    main()
