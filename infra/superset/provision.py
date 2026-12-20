"""Crée (ou recrée) le dashboard métier ShopPulse dans Superset via l'API REST.

Exécution : docker exec sp-superset python /app/pythonpath/provision.py
Sources :
- base PostgreSQL "serving" (tables Gold publiées par le DAG), compte bi_reader en lecture seule ;
- serveur Thrift Spark SQL (hive://thrift:10000/gold) : tables Delta de la couche Gold lues directement,
  sans copie (graphiques préfixés « Spark SQL »). Ignoré, avec un avertissement, si le serveur est arrêté.
"""
import json
import os
import socket
import time
from urllib.parse import urlparse

import requests

BASE = "http://localhost:8088"
DASH_TITLE = "ShopPulse - Pilotage e-commerce"
DB_NAME = "ShopPulse serving (Gold)"
SPARK_DB_NAME = "ShopPulse lakehouse (Spark SQL sur Delta)"
SPARK_URI = os.environ.get("SPARK_SQL_URI", "hive://thrift:10000/gold?auth=NOSASL")
DATASETS = ["kpi_daily", "cube_sales", "top_products", "kpi_hourly", "relances_daily", "data_catalog"]
SPARK_DATASETS = ["cube_sales", "sessions"]      # schéma gold du serveur Thrift -> clés "spark:<table>"
LINKS = ("**Pour aller plus loin** : [contrôles de qualité (Great Expectations)](http://localhost:8090) · "
         "[flux en direct (Grafana)](http://localhost:3000/d/shoppulse-rt) · "
         "[modèles (MLflow)](http://localhost:5000) · [catalogue et lignage (OpenMetadata)](http://localhost:8585)")


def metric(sql, label):
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label}


def where(sql):
    return [{"expressionType": "SQL", "sqlExpression": sql, "clause": "WHERE"}]


# (nom, dataset, viz_type, params, largeur)
CHARTS = [
    ("Chiffre d'affaires total", "kpi_daily", "big_number_total",
     {"metric": metric("SUM(chiffre_affaires)", "CA"), "y_axis_format": "$,.0f"}, 3),
    ("Taux de conversion des sessions", "kpi_daily", "big_number_total",
     {"metric": metric("SUM(sessions_converties)::float / NULLIF(SUM(sessions),0)", "conversion"),
      "y_axis_format": ".2%"}, 3),
    ("Taux d'abandon de panier", "kpi_daily", "big_number_total",     # abandon = panier sans achat
     {"metric": metric("SUM(sessions_abandonnees)::float / NULLIF(SUM(sessions_avec_panier),0)", "abandon"),
      "y_axis_format": ".1%"}, 3),
    ("Panier moyen", "kpi_daily", "big_number_total",
     {"metric": metric("SUM(chiffre_affaires) / NULLIF(SUM(sessions_converties),0)", "panier moyen"),
      "y_axis_format": "$,.2f"}, 3),
    ("CA et paniers abandonnés par jour", "kpi_daily", "echarts_timeseries_bar",
     {"x_axis": "day", "time_grain_sqla": "P1D",
      "metrics": [metric("SUM(chiffre_affaires)", "CA réalisé"),
                  metric("SUM(valeur_paniers_abandonnes)", "Valeur des paniers abandonnés")],
      "groupby": [], "row_limit": 1000, "y_axis_format": "$,.0f"}, 6),
    ("Conversion et abandon par jour", "kpi_daily", "echarts_timeseries_line",
     {"x_axis": "day", "time_grain_sqla": "P1D",
      "metrics": [metric("AVG(taux_conversion)", "taux de conversion"),
                  metric("AVG(taux_abandon_panier)", "taux d'abandon panier")],
      "groupby": [], "row_limit": 1000, "y_axis_format": ".1%"}, 6),
    ("CA par catégorie (cube)", "cube_sales", "pie",
     {"groupby": ["category"], "metric": metric("SUM(revenue)", "CA"), "adhoc_filters": where("grouping_level = 5"),
      "row_limit": 15, "number_format": "$,.0f", "show_labels": True, "label_type": "key_percent",
      "labels_outside": True, "label_line": True, "outerRadius": 55, "show_labels_threshold": 4}, 4),
    ("Top marques par CA (cube)", "cube_sales", "echarts_timeseries_bar",
     {"x_axis": "brand", "metrics": [metric("SUM(revenue)", "CA")], "groupby": [],
      "adhoc_filters": where("grouping_level = 6 AND brand <> 'autres'"), "row_limit": 15,
      "x_axis_sort": "CA", "x_axis_sort_asc": False, "orientation": "horizontal", "y_axis_format": "$~s"}, 4),
    ("Entonnoir vues -> paniers -> achats par catégorie", "cube_sales", "table",
     {"query_mode": "aggregate", "groupby": ["category"],
      "metrics": [metric("SUM(views)", "vues"), metric("SUM(carts)", "paniers"), metric("SUM(purchases)", "achats"),
                  metric("ROUND(100.0*SUM(purchases)/NULLIF(SUM(views),0),2)", "% vue->achat")],
      "adhoc_filters": where("grouping_level = 5"), "row_limit": 20, "order_desc": True}, 4),
    ("Activité par heure", "kpi_hourly", "echarts_timeseries_bar",
     {"x_axis": "hour", "metrics": [metric("SUM(events)", "événements")], "groupby": ["event_type"],
      "row_limit": 1000, "stack": "Stack"}, 6),
    ("Relances ciblées par le modèle (clients consentants)", "relances_daily", "echarts_timeseries_bar",
     {"x_axis": "day", "time_grain_sqla": "P1D",
      "metrics": [metric("SUM(relances_ciblees)", "relances ciblées")], "groupby": [], "row_limit": 1000}, 6),
    ("Top 20 produits", "top_products", "table",
     {"query_mode": "raw", "all_columns": ["product_id", "category_code", "brand", "ventes", "chiffre_affaires"],
      "order_by_cols": [json.dumps(["chiffre_affaires", False])], "row_limit": 20}, 6),
    ("Catalogue de métadonnées (gouvernance)", "data_catalog", "table",
     {"query_mode": "raw", "all_columns": ["table_name", "couche", "responsable", "lignes", "colonnes_sensibles"],
      "row_limit": 50}, 6),
]
SPARK_CHARTS = [
    ("Spark SQL : sessions Gold lues dans Delta", "spark:sessions", "big_number_total",
     {"metric": metric("COUNT(*)", "sessions"), "y_axis_format": ",d"}, 4),
    ("Spark SQL : CA par catégorie, cube Delta lu sans copie", "spark:cube_sales", "echarts_timeseries_bar",
     {"x_axis": "category", "metrics": [metric("SUM(revenue)", "CA")], "groupby": [],
      "adhoc_filters": where("grouping_level = 5"), "row_limit": 15, "x_axis_sort": "CA",
      "x_axis_sort_asc": False, "y_axis_format": "$,.0f"}, 8),
]


class Api:
    def __init__(self, user="admin", password_env="SUPERSET_ADMIN_PASSWORD"):
        self.s = requests.Session()
        for _ in range(30):
            try:
                r = self.s.post(f"{BASE}/api/v1/security/login", json={
                    "username": user, "password": os.environ[password_env],
                    "provider": "db", "refresh": True}, timeout=10)
                r.raise_for_status()
                break
            except Exception:
                time.sleep(5)
        self.s.headers["Authorization"] = f"Bearer {r.json()['access_token']}"
        self.s.headers["X-CSRFToken"] = self.s.get(f"{BASE}/api/v1/security/csrf_token/").json()["result"]
        self.s.headers["Referer"] = BASE

    def find(self, kind, col, value):
        q = json.dumps({"filters": [{"col": col, "opr": "eq", "value": value}], "page_size": 100})
        r = self.s.get(f"{BASE}/api/v1/{kind}/", params={"q": q})
        r.raise_for_status()
        return [x["id"] for x in r.json()["result"]]

    def post(self, kind, body):
        r = self.s.post(f"{BASE}/api/v1/{kind}/", json=body)
        if r.status_code >= 300:
            raise RuntimeError(f"{kind}: {r.status_code} {r.text[:300]}")
        return r.json()["id"]

    def dataset(self, table, db_id, schema):
        q = json.dumps({"filters": [{"col": "table_name", "opr": "eq", "value": table},
                                    {"col": "database", "opr": "rel_o_m", "value": db_id}], "page_size": 10})
        r = self.s.get(f"{BASE}/api/v1/dataset/", params={"q": q})
        r.raise_for_status()
        ids = [x["id"] for x in r.json()["result"]]
        return ids[0] if ids else self.post("dataset", {"database": db_id, "schema": schema, "table_name": table})

    def delete(self, kind, ids):
        for i in ids:
            self.s.delete(f"{BASE}/api/v1/{kind}/{i}")


def wait_for_thrift(tries=24, pause_s=5):
    """Attend, deux minutes au plus, que le serveur Thrift accepte les connexions : il démarre moins vite que Superset."""
    url = urlparse(SPARK_URI)
    for _ in range(tries):
        try:
            socket.create_connection((url.hostname, url.port), timeout=5).close()
            return
        except socket.gaierror:     # service arrêté : inutile d'attendre, ses graphiques seront ignorés
            return
        except OSError:
            time.sleep(pause_s)


def main():
    api = Api()
    uri = f"postgresql+psycopg2://bi_reader:{os.environ['BI_READER_PASSWORD']}@postgres:5432/serving"
    db = (api.find("database", "database_name", DB_NAME) or
          [api.post("database", {"database_name": DB_NAME, "sqlalchemy_uri": uri, "expose_in_sqllab": True})])[0]

    ds = {}
    for t in DATASETS:
        ds[t] = api.dataset(t, db, "public")
        api.s.put(f"{BASE}/api/v1/dataset/{ds[t]}/refresh")

    charts = list(CHARTS)
    wait_for_thrift()
    try:  # lecture directe du lakehouse par le serveur Thrift Spark SQL (pilote PyHive)
        sdb = (api.find("database", "database_name", SPARK_DB_NAME) or
               [api.post("database", {"database_name": SPARK_DB_NAME, "sqlalchemy_uri": SPARK_URI,
                                      "expose_in_sqllab": True, "allow_dml": False})])[0]
        for t in SPARK_DATASETS:
            ds[f"spark:{t}"] = api.dataset(t, sdb, "gold")
        charts += SPARK_CHARTS
    except Exception as exc:
        print("serveur Thrift Spark SQL indisponible, graphiques Spark SQL ignorés :", str(exc)[:200])

    api.delete("dashboard", api.find("dashboard", "dashboard_title", DASH_TITLE))
    dash = api.post("dashboard", {"dashboard_title": DASH_TITLE, "published": True, "slug": "shoppulse"})

    layout = {"DASHBOARD_VERSION_KEY": "v2",
              "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
              "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
              "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": DASH_TITLE}}}
    # bandeau de liens vers les autres interfaces (Data Docs, Grafana, MLflow, OpenMetadata)
    layout["GRID_ID"]["children"].append("ROW-liens")
    layout["ROW-liens"] = {"type": "ROW", "id": "ROW-liens", "children": ["MARKDOWN-liens"],
                           "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
    layout["MARKDOWN-liens"] = {"type": "MARKDOWN", "id": "MARKDOWN-liens", "children": [],
                                "parents": ["ROOT_ID", "GRID_ID", "ROW-liens"],
                                "meta": {"width": 12, "height": 8, "code": LINKS}}
    row, row_w, n_row = None, 0, 0
    for i, (name, dataset, viz, params, width) in enumerate(charts):
        api.delete("chart", api.find("chart", "slice_name", name))
        params = {"viz_type": viz, "datasource": f"{ds[dataset]}__table", **params}
        cid = api.post("chart", {"slice_name": name, "viz_type": viz, "datasource_id": ds[dataset],
                                 "datasource_type": "table", "params": json.dumps(params), "dashboards": [dash]})
        if row is None or row_w + width > 12:
            n_row += 1
            row, row_w = f"ROW-{n_row}", 0
            layout[row] = {"type": "ROW", "id": row, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                           "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            layout["GRID_ID"]["children"].append(row)
        key = f"CHART-{i}"
        layout[key] = {"type": "CHART", "id": key, "children": [], "parents": ["ROOT_ID", "GRID_ID", row],
                       "meta": {"chartId": cid, "width": width,
                                "height": 26 if viz == "big_number_total" and dataset in DATASETS else 60,
                                "sliceName": name}}
        layout[row]["children"].append(key)
        row_w += width
        print("graphique créé :", name)

    r = api.s.put(f"{BASE}/api/v1/dashboard/{dash}", json={
        "position_json": json.dumps(layout),
        "json_metadata": json.dumps({"color_scheme": "supersetColors", "refresh_frequency": 300})})
    r.raise_for_status()
    print(f"dashboard prêt : {BASE}/superset/dashboard/shoppulse/")


if __name__ == "__main__":
    main()
