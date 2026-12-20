"""Porte qualité : checkpoint Great Expectations sur les données qui entrent dans Silver.
Échoue (code 1) si une attente n'est pas respectée, ce qui bloque la suite du DAG."""
import json
import os
import sys

from quality.checks import run_entry_checkpoint
from spark.common import spark_session

spark = spark_session("shoppulse-quality", driver_memory="2g")
res = run_entry_checkpoint(spark, hours=int(os.environ.get("QUALITY_WINDOW_HOURS", "24")))
print(json.dumps(res, indent=2, ensure_ascii=False))
os.makedirs("/opt/shoppulse/resultats", exist_ok=True)
with open("/opt/shoppulse/resultats/quality_last_run.json", "w") as f:
    json.dump(res, f, indent=2, ensure_ascii=False)
sys.exit(0 if res["success"] else 1)
