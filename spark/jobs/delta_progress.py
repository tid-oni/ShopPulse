"""Nombre de commits Delta d'une table (suivi d'un rejeu) : python -m spark.jobs.delta_progress gold/sessions_v2"""
import sys

from spark.common import s3_client

s3 = s3_client()
prefix = sys.argv[1].strip("/") + "/_delta_log/"
pages = s3.get_paginator("list_objects_v2").paginate(Bucket="lakehouse", Prefix=prefix)
print(sum(1 for p in pages for o in p.get("Contents", []) if o["Key"].endswith(".json")))
