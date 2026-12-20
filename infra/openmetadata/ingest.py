"""Alimente OpenMetadata (profil gov) : schémas, descriptions, responsables, étiquettes PII et lignage.

    docker compose --profile gov run --rm om-ingest

1. remplace le mot de passe administrateur par défaut par OPENMETADATA_ADMIN_PASSWORD ;
2. connecteurs officiels : PostgreSQL (bases shop et serving) et Kafka, via `metadata ingest` ;
3. tables Delta : schéma, partitions et volumétrie lus dans le journal Delta sur MinIO, sans lire une seule
   donnée. Le connecteur Delta officiel ne convient pas ici : il nomme une table d'après son dernier dossier
   (bronze/events et silver/events se confondraient) et charge chaque table entière en mémoire ;
4. métadonnées métier de governance/metadonnees.py : descriptions, responsables, classification PII et RGPD ;
5. lignage : PostgreSQL -> Kafka -> Bronze -> Silver -> Gold -> modèle -> serving -> tableaux de bord.

Idempotent : à relancer après chaque évolution du lakehouse. governance/catalog.py reste le catalogue de secours.
"""
import base64
import json
import os
import subprocess
import sys
import tempfile
import time
from collections import Counter

import requests
import yaml
from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError

from governance.metadonnees import COLONNES, DASHBOARDS, POSTGRES, TABLES, TOPICS, A, H, etiquettes

URL = os.environ.get("OPENMETADATA_URL", "http://openmetadata:8585/api")
ADMIN = "admin@open-metadata.org"
BUCKET = os.environ.get("LAKEHOUSE_BUCKET", "lakehouse")
PG, KAFKA, LAKE = "postgresql_shoppulse", "kafka_shoppulse", "lakehouse_delta"
MODEL = "shoppulse_conversion"
EQUIPES = {H: ("ingestion_lakehouse_qualite", "Ingestion, lakehouse et qualité"),
           A: ("cube_ml_gouvernance", "Cube, ML et gouvernance")}
RGPD_TAGS = {
    "DonneeDirecte": "Identifie directement une personne (nom, email, téléphone)",
    "IdentifiantEnClair": "Identifiant client non pseudonymisé",
    "Pseudonyme": "SHA-256 salé de l'identifiant : reste une donnée personnelle (RGPD art. 4.5)",
    "DonneeMasquee": "Donnée personnelle partiellement masquée",
    "QuasiIdentifiant": "Peut identifier une personne par recoupement",
}


# ---------------------------------------------------------------- client REST
class Client:
    def __init__(self):
        self.http = requests.Session()

    def call(self, method, path, **kw):
        r = self.http.request(method, f"{URL}/v1/{path}", timeout=60, **kw)
        if not r.ok:
            raise RuntimeError(f"{method} {path} : HTTP {r.status_code} {r.text[:400]}")
        return r.json() if "json" in r.headers.get("Content-Type", "") and r.content.lstrip()[:1] in b"[{" else {}

    def get(self, path):
        return self.call("GET", path)

    def put(self, path, body):
        return self.call("PUT", path, json=body)

    def patch(self, path, ops):
        return self.call("PATCH", path, data=json.dumps(ops),
                         headers={"Content-Type": "application/json-patch+json"}) if ops else None

    def login(self, password):
        r = self.http.post(f"{URL}/v1/users/login", timeout=60, json={
            "email": ADMIN, "password": base64.b64encode(password.encode()).decode()})
        if r.ok:
            self.http.headers["Authorization"] = "Bearer " + r.json()["accessToken"]
        return r.ok


def connect() -> Client:
    """Session administrateur ; au premier lancement, remplace le mot de passe par défaut de l'image."""
    password = os.environ["OPENMETADATA_ADMIN_PASSWORD"]
    c = Client()
    if c.login(password):
        return c
    if not c.login("admin"):
        sys.exit("connexion impossible : OPENMETADATA_ADMIN_PASSWORD ne correspond pas à ce catalogue")
    c.put("users/changePassword", {"username": "admin", "requestType": "SELF", "oldPassword": "admin",
                                   "newPassword": password, "confirmPassword": password})
    if not c.login(password):
        sys.exit("le nouveau mot de passe administrateur n'a pas été accepté")
    print("mot de passe administrateur par défaut remplacé")
    return c


# ---------------------------------------------------------------- connecteurs officiels
def ingest(token, source):
    config = {
        "source": source,
        "sink": {"type": "metadata-rest", "config": {}},
        "workflowConfig": {"loggerLevel": "WARN", "openMetadataServerConfig": {
            "hostPort": URL, "authProvider": "openmetadata", "securityConfig": {"jwtToken": token}}},
    }
    with tempfile.NamedTemporaryFile("w", suffix=".yaml", encoding="utf-8") as f:
        yaml.safe_dump(config, f, allow_unicode=True)
        f.flush()
        subprocess.run(["metadata", "ingest", "-c", f.name], check=True)


def run_connectors(c: Client):
    bot = c.get("bots/name/ingestion-bot")["botUser"]["id"]
    token = c.get(f"users/token/{bot}")["JWTToken"]
    ingest(token, {
        "type": "postgres", "serviceName": PG,
        "serviceConnection": {"config": {
            "type": "Postgres", "username": "catalog_reader", "hostPort": "postgres:5432", "database": "shop",
            "authType": {"password": os.environ["CATALOG_READER_PASSWORD"]}, "ingestAllDatabases": True}},
        "sourceConfig": {"config": {
            "type": "DatabaseMetadata", "includeViews": False,
            "databaseFilterPattern": {"includes": ["^shop$", "^serving$"]},
            "schemaFilterPattern": {"includes": ["^public$"]},
            "tableFilterPattern": {"excludes": ["^paniers_live_"]}}},    # archives de restart_live_scoring
    })
    ingest(token, {
        "type": "kafka", "serviceName": KAFKA,
        "serviceConnection": {"config": {
            "type": "Kafka", "bootstrapServers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")}},
        "sourceConfig": {"config": {
            # pas d'échantillon : les messages CDC contiennent des données personnelles
            "type": "MessagingMetadata", "generateSampleData": False,
            "topicFilterPattern": {"includes": [r"^ecom\..*", r"^shop\..*"]}}},
    })


# ---------------------------------------------------------------- référentiels
def tags(*fqns):
    return [{"tagFQN": t, "source": "Classification", "labelType": "Manual", "state": "Confirmed"} for t in fqns]


def create_references(c: Client) -> dict:
    """Classification RGPD et équipes responsables ; renvoie {responsable: référence d'équipe}."""
    c.put("classifications", {"name": "RGPD", "displayName": "RGPD", "mutuallyExclusive": True,
                              "description": "Nature des données personnelles au sens du RGPD"})
    for name, desc in RGPD_TAGS.items():
        c.put("tags", {"name": name, "classification": "RGPD", "description": desc})
    owners = {}
    for person, (name, label) in EQUIPES.items():
        team = c.put("teams", {"name": name, "displayName": person, "teamType": "Group",
                               "description": f"Responsable du volet : {label}"})
        owners[person] = {"id": team["id"], "type": "team"}
    return owners


def column_patch(columns, sensitive, path="/columns"):
    ops = []
    for i, col in enumerate(columns):
        if col["name"] in COLONNES:
            ops.append({"op": "add", "path": f"{path}/{i}/description", "value": COLONNES[col["name"]]})
        if col["name"] in sensitive:
            ops.append({"op": "add", "path": f"{path}/{i}/tags", "value": tags(*etiquettes(sensitive[col["name"]]))})
    return ops


def describe(c: Client, collection, entity, desc, owner, extra=()):
    c.patch(f"{collection}/{entity['id']}", [
        {"op": "add", "path": "/description", "value": desc},
        {"op": "add", "path": "/owners", "value": [owner]}, *extra])


def describe_postgres(c: Client, owners) -> dict:
    refs = {}
    for (db, table), (desc, person, _, sensitive) in POSTGRES.items():
        try:
            e = c.get(f"tables/name/{PG}.{db}.public.{table}?fields=columns,tags,owners")
        except RuntimeError as err:
            print(f"  {db}.{table} absente de PostgreSQL : {str(err)[:80]}")
            continue
        describe(c, "tables", e, desc, owners[person], column_patch(e["columns"], sensitive))
        refs[f"{db}.{table}"] = {"id": e["id"], "type": "table"}
    return refs


def describe_kafka(c: Client, owners) -> dict:
    refs = {}
    for topic, (desc, person, _, fields) in TOPICS.items():
        e = c.get(f'topics/name/{KAFKA}."{topic}"?fields=tags,owners')
        schema = {"schemaType": "JSON", "schemaText": json.dumps(
            {"title": topic, "type": "object", "properties": {f[0]: {"type": f[1].lower(), "description": f[2]}
                                                              for f in fields}}, ensure_ascii=False, indent=2),
                  "schemaFields": [{"name": n, "dataType": t, "description": d, "tags": tags(*etiquettes(k))}
                                   for n, t, d, k in fields]}
        describe(c, "topics", e, desc, owners[person], [{"op": "add", "path": "/messageSchema", "value": schema}])
        refs[f"kafka:{topic}"] = {"id": e["id"], "type": "topic"}
    return refs


# ---------------------------------------------------------------- lakehouse Delta
DELTA_TYPES = {"long": "BIGINT", "integer": "INT", "short": "SMALLINT", "byte": "TINYINT", "string": "STRING",
               "double": "DOUBLE", "float": "FLOAT", "boolean": "BOOLEAN", "timestamp": "TIMESTAMP",
               "timestamp_ntz": "TIMESTAMP", "date": "DATE", "binary": "BINARY"}


def delta_column(field):
    t = field.type
    raw = getattr(t, "type", "string")
    if not isinstance(raw, str) or type(t).__name__ != "PrimitiveType":      # struct, array, map
        return {"name": field.name, "dataType": "STRUCT" if hasattr(t, "fields") else "ARRAY",
                "dataTypeDisplay": type(t).__name__.lower(), **({} if hasattr(t, "fields") else {"arrayDataType": "STRING"})}
    if raw.startswith("decimal"):
        p, s = raw[raw.index("(") + 1:-1].split(",")
        return {"name": field.name, "dataType": "DECIMAL", "dataTypeDisplay": raw, "precision": int(p), "scale": int(s)}
    return {"name": field.name, "dataType": DELTA_TYPES[raw], "dataTypeDisplay": raw}


def ingest_lakehouse(c: Client, owners) -> dict:
    storage = {"AWS_ACCESS_KEY_ID": os.environ["S3_ACCESS_KEY"], "AWS_SECRET_ACCESS_KEY": os.environ["S3_SECRET_KEY"],
               "AWS_ENDPOINT_URL": os.environ.get("S3_ENDPOINT", "http://minio:9000"), "AWS_REGION": "us-east-1",
               "AWS_ALLOW_HTTP": "true"}
    c.put("services/databaseServices", {"name": LAKE, "displayName": "Lakehouse Delta Lake (MinIO)",
                                        "serviceType": "DeltaLake",
                                        "description": "Médaillon Bronze / Silver / Gold, stockage objet S3 (MinIO)"})
    c.put("databases", {"name": BUCKET, "service": LAKE, "description": f"Bucket s3://{BUCKET}"})
    layers = {"bronze": "Données brutes, telles que reçues", "silver": "Typé, dédupliqué, pseudonymisé, validé",
              "gold": "Tables métier : sessions, cube, indicateurs, variables et scores", "quality": "Résultats des contrôles",
              "governance": "Journaux RGPD"}
    refs, now = {}, int(time.time() * 1000)
    for (layer, name), (desc, person, _, sensitive) in TABLES.items():
        try:
            dt = DeltaTable(f"s3://{BUCKET}/{layer}/{name}", storage_options=storage)
        except TableNotFoundError:
            print(f"  {layer}/{name} : pas encore créée, ignorée")
            continue
        if layer in layers:
            c.put("databaseSchemas", {"name": layer, "database": f"{LAKE}.{BUCKET}", "description": layers.pop(layer)})
        columns = [delta_column(f) for f in dt.schema().fields]
        meta = dt.metadata()
        body = {"name": name, "databaseSchema": f"{LAKE}.{BUCKET}.{layer}", "columns": columns,
                "tableType": "Partitioned" if meta.partition_columns else "Regular"}
        if meta.partition_columns:
            body["tablePartition"] = {"columns": [{"columnName": p, "intervalType": "COLUMN-VALUE"}
                                                  for p in meta.partition_columns]}
        e = c.put("tables", body)
        describe(c, "tables", e, desc, owners[person], column_patch(e["columns"], sensitive))
        # volumétrie : statistiques du journal Delta
        files = dt.get_add_actions(flatten=True).to_pydict()
        rows, size = sum(x or 0 for x in files["num_records"]), sum(files["size_bytes"])
        c.put(f"tables/{e['id']}/tableProfile", {"columnProfile": [], "tableProfile": {
            "timestamp": now, "rowCount": rows, "columnCount": len(columns), "sizeInByte": size}})
        refs[f"{layer}/{name}"] = {"id": e["id"], "type": "table"}
        print(f"  {layer}/{name} : {len(columns)} colonnes, {rows:,} lignes, version {dt.version()}")
    return refs


# ---------------------------------------------------------------- modèle, traitements, tableaux de bord
def create_model(c: Client, owners) -> dict:
    metrics = json.load(open("resultats/ml_metrics.json", encoding="utf-8"))
    champion = metrics["models"][metrics["champion"]]
    importances = json.load(open("resultats/ml_importances.json", encoding="utf-8"))     # [[variable, importance], ...]
    c.put("services/mlmodelServices", {"name": "mlflow", "displayName": "MLflow", "serviceType": "Mlflow",
                                       "description": "Suivi des expériences et registre de modèles"})
    e = c.put("mlmodels", {
        "name": MODEL, "service": "mlflow", "algorithm": "Gradient-Boosted Trees (Spark MLlib)",
        "displayName": f"{MODEL} (champion v{metrics['version']})", "target": "label",
        "sourceUrl": f"http://localhost:5000/#/models/{MODEL}",
        "description": f"Probabilité qu'une session aboutisse à un achat. AUC-ROC {champion['auc_roc']:.3f}, "
                       f"AUC-PR {champion['auc_pr']:.3f} sur la période de test ({metrics['split']}). "
                       f"Seuil de décision : {metrics.get('seuil_decision', 0.5)}.",
        "mlFeatures": [{"name": name, "dataType": "numerical",
                        "description": f"{COLONNES.get(name, name)} (importance {value:.1%})"}
                       for name, value in importances if "=" not in name]})
    describe(c, "mlmodels", e, e["description"], owners[A])
    return {f"mlflow:{MODEL}@champion": {"id": e["id"], "type": "mlmodel"}}


def create_pipelines(c: Client, owners) -> dict:
    out = {}
    for service, kind, name, label, desc, person, url in (
        ("spark_streaming", "Spark", "pipeline_kappa", "Pipeline Kappa (Spark Structured Streaming)",
         "Flux unique : Bronze, Silver, sessions Gold, scoring temps réel ; le même code sert au rejeu", H,
         "http://localhost:4040"),
        ("airflow", "Airflow", "shoppulse_decisionnel", "DAG shoppulse_decisionnel",
         "Qualité, features, entraînement, scoring, cube, maintenance, RGPD, catalogue", A,
         "http://localhost:8080/dags/shoppulse_decisionnel/grid"),
        ("debezium", "KafkaConnect", "shop-postgres-cdc", "Connecteur Debezium PostgreSQL",
         "Capture des modifications (CDC) des tables customers et orders", H, "http://localhost:8083/connectors")):
        c.put("services/pipelineServices", {"name": service, "serviceType": kind})
        e = c.put("pipelines", {"name": name, "service": service, "displayName": label, "description": desc, "sourceUrl": url})
        describe(c, "pipelines", e, desc, owners[person])
        out[name] = {"id": e["id"], "type": "pipeline"}
    return out


def create_dashboards(c: Client, owners) -> dict:
    refs = {}
    for key, (title, tool, url, desc, person, _) in DASHBOARDS.items():
        c.put("services/dashboardServices", {"name": tool, "serviceType": tool.capitalize()})
        e = c.put("dashboards", {"name": key, "displayName": title, "service": tool, "description": desc, "sourceUrl": url})
        describe(c, "dashboards", e, desc, owners[person])
        refs[key] = {"id": e["id"], "type": "dashboard"}
    return refs


# tables écrites par le flux ; les autres tables Gold et serving le sont par le DAG Airflow
STREAMING = {"gold/sessions", "gold/live_scores", "quality/ge_results", "serving.kpi_minute", "serving.sessions_minute",
             "serving.rejects_minute", "serving.quality_runs", "serving.paniers_live"}


def lineage(c: Client, refs, pipelines) -> int:
    edges = []
    for topic, (_, _, source, _) in TOPICS.items():
        if source:
            edges.append((source, f"kafka:{topic}", "shop-postgres-cdc"))
    for (layer, name), (_, _, sources, _) in TABLES.items():
        target = f"{layer}/{name}"
        job = "pipeline_kappa" if layer in ("bronze", "silver") or target in STREAMING else "shoppulse_decisionnel"
        edges += [(s, target, job) for s in sources]
    edges.append(("gold/ml_features", f"mlflow:{MODEL}@champion", "shoppulse_decisionnel"))
    for (db, table), (_, _, sources, _) in POSTGRES.items():
        target = f"{db}.{table}"
        edges += [(s, target, "pipeline_kappa" if target in STREAMING else "shoppulse_decisionnel") for s in sources]
    for key, (*_, tables) in DASHBOARDS.items():
        edges += [(s, key, None) for s in tables]
    done = 0
    for source, target, job in edges:
        if source not in refs or target not in refs:
            print(f"  lignage ignoré (table absente) : {source} -> {target}")
            continue
        details = {"source": "Manual"}
        if job:
            details["pipeline"] = pipelines[job]
        c.put("lineage", {"edge": {"fromEntity": refs[source], "toEntity": refs[target], "lineageDetails": details}})
        done += 1
    return done


def personal_columns(c: Client, refs) -> int:
    """Colonnes de tables et champs de topics qui portent une étiquette RGPD, relus dans le catalogue."""
    def walk(fields):
        for f in fields or []:
            yield f
            yield from walk(f.get("children"))

    found = 0
    for r in refs.values():
        if r["type"] == "table":
            fields = c.get(f"tables/{r['id']}?fields=columns,tags")["columns"]
        elif r["type"] == "topic":
            fields = (c.get(f"topics/{r['id']}?fields=tags").get("messageSchema") or {}).get("schemaFields")
        else:
            continue
        found += sum(any(t["tagFQN"].startswith("RGPD.") for t in f.get("tags") or []) for f in walk(fields))
    return found


def summary(c: Client, refs, links) -> dict:
    """Chiffres du catalogue cités dans le rapport -> resultats/openmetadata.json."""
    kinds = Counter("delta" if "/" in k else r["type"] for k, r in refs.items())
    return {"actifs": len(refs), "tables_delta": kinds["delta"], "tables_postgresql": kinds["table"],
            "topics": kinds["topic"], "tableaux_de_bord": kinds["dashboard"], "modeles": kinds["mlmodel"],
            "colonnes_personnelles_etiquetees": personal_columns(c, refs), "liens_de_lignage": links}


def main():
    c = connect()
    if "--sans-connecteurs" not in sys.argv:
        run_connectors(c)
    owners = create_references(c)
    refs = {**describe_postgres(c, owners), **describe_kafka(c, owners), **ingest_lakehouse(c, owners),
            **create_model(c, owners), **create_dashboards(c, owners)}
    n = lineage(c, refs, create_pipelines(c, owners))
    c.put("system/settings", {"config_type": "lineageSettings", "config_value": {       # de Kafka aux tableaux de bord
        "upstreamDepth": 3, "downstreamDepth": 3, "lineageLayer": "EntityLineage"}})
    with open("resultats/openmetadata.json", "w", encoding="utf-8") as f:
        json.dump(summary(c, refs, n), f, indent=2, ensure_ascii=False)
    print(f"OpenMetadata à jour : {len(refs)} actifs décrits, {n} liens de lignage -> http://localhost:8585")


if __name__ == "__main__":
    main()
