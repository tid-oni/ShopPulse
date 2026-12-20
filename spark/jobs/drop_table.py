"""Supprime une table du lakehouse (ex. reprise d'un rejeu) : python -m spark.jobs.drop_table gold/sessions_v2"""
import sys

from spark.common import s3_client

s3 = s3_client(resource=True)
prefix = sys.argv[1].strip("/") + "/"
s3.Bucket("lakehouse").objects.filter(Prefix=prefix).delete()
print(f"lakehouse/{prefix} supprimé")
