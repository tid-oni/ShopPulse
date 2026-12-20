"""Vérifie que chaque graphique du dashboard ShopPulse renvoie des données (API /api/v1/chart/data),
y compris les graphiques lus en Spark SQL par le serveur Thrift quand ils ont été provisionnés.
Exécution : docker exec sp-superset python /app/pythonpath/check_charts.py [--analyste]

--analyste : même contrôle avec le compte en lecture seule (roles.py), puis vérifie ce qui doit lui être refusé.
"""
import json
import sys

from provision import BASE, CHARTS, SPARK_CHARTS, Api


def check_forbidden(api, chart_id) -> bool:
    """Le compte « analyste » consulte le dashboard, rien de plus : chaque action doit répondre 403."""
    tries = {
        "modifier un graphique": api.s.put(f"{BASE}/api/v1/chart/{chart_id}", json={"description": "essai"}),
        "créer un dashboard": api.s.post(f"{BASE}/api/v1/dashboard/", json={"dashboard_title": "essai"}),
        "requête SQL libre (SQL Lab)": api.s.post(f"{BASE}/api/v1/sqllab/execute/", json={"database_id": 1, "sql": "SELECT 1"}),
        "ajouter une base de données": api.s.post(f"{BASE}/api/v1/database/", json={"database_name": "essai"}),
    }
    for action, r in tries.items():
        print(f"{'refusé' if r.status_code == 403 else 'ANOMALIE'}  {action} (HTTP {r.status_code})")
    return all(r.status_code == 403 for r in tries.values())


def main():
    analyst = "--analyste" in sys.argv
    api = Api("analyste", "SUPERSET_ANALYST_PASSWORD") if analyst else Api()
    ok = 0
    charts = CHARTS + [c for c in SPARK_CHARTS if api.find("chart", "slice_name", c[0])]
    for name, *_ in charts:
        cid = api.find("chart", "slice_name", name)[0]
        ch = api.s.get(f"{BASE}/api/v1/chart/{cid}").json()["result"]
        p = json.loads(ch["params"])
        ds_id = int(p["datasource"].split("__")[0])
        metrics = p.get("metrics") or ([p["metric"]] if p.get("metric") else [])
        cols = list(p.get("groupby") or [])
        if p.get("x_axis"):
            cols = [p["x_axis"]] + cols
        if p.get("query_mode") == "raw":
            cols, metrics = p["all_columns"], []
        where = " AND ".join(f["sqlExpression"] for f in p.get("adhoc_filters", []))
        q = {"datasource": {"id": ds_id, "type": "table"}, "result_format": "json", "result_type": "full",
             "queries": [{"columns": cols, "metrics": metrics, "row_limit": p.get("row_limit", 100),
                          "extras": {"where": where} if where else {}, "orderby": []}]}
        r = api.s.post(f"{BASE}/api/v1/chart/data", json=q)
        if r.status_code == 200:
            res = r.json()["result"][0]
            filled = any(v for row in res["data"] for v in row.values())     # ni zéro ligne, ni total vide ou nul
            ok += filled
            print(f"{'OK  ' if filled else 'VIDE'} {name:<55} {res['rowcount']:>5} lignes  "
                  f"ex: {json.dumps(res['data'][:1], default=str)[:110]}")
        else:
            print(f"KO   {name:<55} {r.status_code} {r.text[:200]}")
    print(f"{ok}/{len(charts)} graphiques renvoient des données" + (" au compte analyste" if analyst else ""))
    good = ok == len(charts) and (not analyst or check_forbidden(api, cid))
    sys.exit(0 if good else 1)


if __name__ == "__main__":
    main()
