"""Vérifie la matrice des droits MinIO : chaque compte tente de lire et d'écrire dans chaque zone.

    docker compose run --rm droits-minio

Écrit resultats/droits_minio.json et sort en erreur si un droit obtenu diffère du droit attendu.
Les objets d'essai (« _droits_test ») sont retirés aussitôt ; aucune donnée existante n'est touchée.
"""
import json
import os
import sys

import boto3
from botocore.exceptions import ClientError

ZONES = {  # zone -> (bucket, dossier)
    "bronze": ("lakehouse", "bronze/events"),
    "silver": ("lakehouse", "silver/customers"),
    "gold/sessions": ("lakehouse", "gold/sessions"),
    "gold/cube_sales": ("lakehouse", "gold/cube_sales"),
    "governance": ("lakehouse", "governance/erasure_log"),
    "artefacts MLflow": ("mlflow", ""),
}
# droits attendus par compte : L = lecture, E = écriture, J = journal Delta seulement, - = aucun
ATTENDU = {
    "svc-streaming": {"bronze": "LE", "silver": "LE", "gold/sessions": "LE"},
    "svc-batch": {"bronze": "LE", "silver": "LE", "gold/sessions": "LE", "gold/cube_sales": "LE", "governance": "LE"},
    "svc-mlflow": {"artefacts MLflow": "LE"},
    "svc-bi": {"gold/sessions": "L", "gold/cube_sales": "L"},
    "svc-catalogue": {z: "J" for z in ("bronze", "silver", "gold/sessions", "gold/cube_sales", "governance")},
}
RESULTAT = "/opt/shoppulse/resultats/droits_minio.json"


def client(account):
    env = "MINIO_" + account.removeprefix("svc-").upper() + "_PASSWORD"
    return boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"], aws_access_key_id=account,
                        aws_secret_access_key=os.environ[env])


def allowed(call) -> bool:
    try:
        call()
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] == "NoSuchKey":      # lecture autorisée, mais zone encore vide
            return True
        if e.response["ResponseMetadata"]["HTTPStatusCode"] == 403:
            return False
        raise


def samples():
    """Un fichier de données et un fichier de journal par zone, trouvés avec un compte qui a le droit de lister.

    Zone encore vide (governance avant le premier effacement) : noms fictifs, la réponse 404 ou 403 suffit.
    """
    out = {}
    for zone, (bucket, folder) in ZONES.items():
        s3 = client("svc-mlflow" if bucket == "mlflow" else "svc-batch")
        data = log = None
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=folder):
            for o in page.get("Contents", []):
                if "/_delta_log/" in o["Key"]:
                    log = log or o["Key"]
                elif o["Size"]:
                    data = data or o["Key"]
            if data and (log or bucket == "mlflow"):
                break
        out[zone] = (data or f"{folder}/_droits_test".lstrip("/"), log or f"{folder}/_delta_log/_droits_test".lstrip("/"))
    return out


def rights(s3, bucket, folder, data, log) -> str:
    def read(key):
        return allowed(lambda: s3.get_object(Bucket=bucket, Key=key, Range="bytes=0-0"))

    probe = f"{folder}/_droits_test".lstrip("/")
    got = "L" if read(data) else "J" if read(log) else ""
    if allowed(lambda: s3.put_object(Bucket=bucket, Key=probe, Body=b"x")):
        s3.delete_object(Bucket=bucket, Key=probe)
        got += "E"
    return got or "-"


def main():
    files, matrix, errors = samples(), {}, 0
    for account, expected in ATTENDU.items():
        s3 = client(account)
        matrix[account] = {}
        for zone, (bucket, folder) in ZONES.items():
            got, want = rights(s3, bucket, folder, *files[zone]), expected.get(zone, "-")
            matrix[account][zone] = got
            if got != want:
                errors += 1
                print(f"ÉCART {account} sur {zone} : obtenu {got}, attendu {want}")
    width = max(map(len, ZONES))
    print(" " * 14 + " ".join(z.rjust(width) for z in ZONES))
    for account, row in matrix.items():
        print(account.ljust(14) + " ".join(row[z].rjust(width) for z in ZONES))
    with open(RESULTAT, "w", encoding="utf-8") as f:
        json.dump({"legende": "L lecture, E écriture, J journal Delta seulement, - aucun droit", "droits": matrix,
                   "conforme": not errors}, f, indent=2, ensure_ascii=False)
    print("droits conformes" if not errors else f"{errors} écart(s)")
    sys.exit(bool(errors))


if __name__ == "__main__":
    main()
