"""Captures d'écran des interfaces ShopPulse pour le rapport et les slides -> docs/captures/*.png

Prérequis : la stack tourne (profils viz et ml), Chrome installé sur l'hôte, `pip install playwright`.
Les mots de passe sont lus dans .env (jamais affichés).
Usage (sur l'hôte, depuis la racine du dépôt) :
    python livrables/build/captures.py                 # grafana, superset, airflow, mlflow, datadocs, minio
    python livrables/build/captures.py grafana airflow # seulement certaines
    GRAFANA_PLAGE=<début>,<fin> python livrables/build/captures.py grafana_kafka   # période passée (epoch en ms)
"""
import glob
import json
import os
import sys
import time
import urllib.parse
import urllib.request

from playwright.sync_api import sync_playwright

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
OUT = os.path.join(ROOT, "docs", "captures")
CHROME = os.environ.get("CHROME_PATH", r"C:\Program Files\Google\Chrome\Application\chrome.exe")
VIEW = {"width": 1600, "height": 900}


def env():
    vals = {}
    with open(os.path.join(ROOT, ".env"), encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                vals[k] = v
    return vals


E = env()


def shot(page, name, full_page=False, clip=None):
    path = os.path.join(OUT, f"{name}.png")
    page.screenshot(path=path, full_page=full_page, **({"clip": clip} if clip else {}))
    print("capture :", path)


GRAFANA = {  # capture -> (uid, hauteur de fenêtre, plage de temps, rangée où commence le cadre, dernier graphique gardé)
    "grafana_temps_reel": ("shoppulse-rt", 1215, "now-1h", None, None),                 # monitoring du flux
    "grafana_relances": ("shoppulse-rt", 1960, "now-1h", "Relances temps réel", None),  # scoring temps réel
    "grafana_kafka": ("shoppulse-kafka", 1000, "now-1h", None, "Débit de traitement par requête Spark"),  # Prometheus
}


def grafana(ctx, names=None):
    p = ctx.new_page()
    p.goto("http://localhost:3000/login")
    p.fill("input[name=user]", "admin")
    p.fill("input[name=password]", E["GRAFANA_ADMIN_PASSWORD"])
    p.click("button[type=submit]")
    p.wait_for_url(lambda u: "/login" not in u)         # sinon la page suivante est annulée par la redirection
    p.wait_for_load_state("networkidle")
    for name in names or ["grafana_temps_reel"]:
        uid, height, since, row, last = GRAFANA[name]
        p.set_viewport_size({"width": 1600, "height": height})
        start, end = os.environ.get("GRAFANA_PLAGE", f"{since},now").split(",")
        r = p.goto(f"http://localhost:3000/d/{uid}?orgId=1&kiosk&from={start}&to={end}")
        time.sleep(8)
        if r is None or r.status >= 400 or p.locator("text=Dashboard not found").count():
            raise RuntimeError(f"tableau de bord {uid} introuvable")
        clip = None
        if row or last:
            top = p.get_by_text(row).first.bounding_box()["y"] - 14 if row else 0
            panels = p.locator("[data-viz-panel-key]", has_text=last) if last else p.locator("[data-viz-panel-key]")
            boxes = [b for b in (e.bounding_box() for e in panels.all()) if b]
            clip = {"x": 0, "y": top, "width": 1600, "height": max(b["y"] + b["height"] for b in boxes) - top + 12}
        shot(p, name, clip=clip)


def superset(ctx):
    p = ctx.new_page()
    p.goto("http://localhost:8088/login/")
    p.fill("input[name=username]", "admin")
    p.fill("input[name=password]", E["SUPERSET_ADMIN_PASSWORD"])
    p.click("input[type=submit], button[type=submit]")
    p.wait_for_load_state("networkidle")
    p.set_viewport_size({"width": 1600, "height": 1400})
    p.goto("http://localhost:8088/superset/dashboard/shoppulse/?standalone=1")
    p.wait_for_load_state("networkidle")
    time.sleep(12)
    shot(p, "superset_dashboard")
    p.mouse.wheel(0, 1300)
    time.sleep(5)
    shot(p, "superset_dashboard_suite")


def airflow(ctx):
    p = ctx.new_page()
    p.goto("http://localhost:8080/login/")
    p.fill("input[name=username]", "admin")
    p.fill("input[name=password]", E["AIRFLOW_ADMIN_PASSWORD"])
    p.click("input[type=submit], button[type=submit]")
    p.wait_for_load_state("networkidle")
    runs = p.request.get("http://localhost:8080/api/v1/dags/shoppulse_decisionnel/dagRuns"
                         "?order_by=-execution_date&limit=1").json()["dag_runs"]
    run = ("&dag_run_id=" + urllib.parse.quote(runs[0]["dag_run_id"], safe="")) if runs else ""
    for tab, name, width, height in (("graph", "airflow_dag_graphe", 1280, 640), ("gantt", "airflow_dag_gantt", 960, 760)):
        p.set_viewport_size({"width": width, "height": height})                           # dernière exécution, en couleur
        p.goto(f"http://localhost:8080/dags/shoppulse_decisionnel/grid?tab={tab}{run}")
        p.wait_for_load_state("networkidle")
        time.sleep(6)
        top = p.get_by_text("Duration", exact=True).first.bounding_box()["y"] - 44        # sous les filtres et la légende
        last = p.get_by_text("catalogue_metadonnees", exact=True).first.bounding_box()
        if tab == "graph":                                     # remonte le graphe, trop bas dans le cadre
            p.mouse.move(700, top + 200)
            p.mouse.down()
            p.mouse.move(700, top + 95, steps=8)
            p.mouse.up()
            p.mouse.move(700, top + 140)
            time.sleep(1)
        shot(p, name, clip={"x": 0, "y": top, "width": width, "height": last["y"] + last["height"] - top + 14})


def mlflow(ctx):
    api = "http://localhost:5000/api/2.0/mlflow"
    exp = json.load(urllib.request.urlopen(f"{api}/experiments/get-by-name?experiment_name=shoppulse-conversion"))
    exp_id = exp["experiment"]["experiment_id"]
    req = urllib.request.Request(f"{api}/runs/search", method="POST", headers={"Content-Type": "application/json"},
                                 data=json.dumps({"experiment_ids": [exp_id], "max_results": 20,
                                                  "order_by": ["attributes.start_time DESC"]}).encode())
    runs = json.load(urllib.request.urlopen(req))["runs"]
    latest = {}
    for r in runs:  # dernier run des deux modèles finaux, sans les essais de la grille
        if r["info"]["run_name"] in ("logistic_regression", "gbt") and r["info"]["status"] == "FINISHED":
            latest.setdefault(r["info"]["run_name"], r["info"]["run_id"])
    for artifact, name in (("pr_curve.png", "ml_pr_curve"), ("feature_importances.png", "ml_importances")):
        data = urllib.request.urlopen(f"http://localhost:5000/get-artifact?path={artifact}&run_uuid={latest['gbt']}").read()
        with open(os.path.join(OUT, f"{name}.png"), "wb") as fh:
            fh.write(data)
        print("artefact MLflow :", name)
    p = ctx.new_page()
    p.set_viewport_size({"width": 1240, "height": 1100})
    p.goto(f"http://localhost:5000/#/experiments/{exp_id}")
    p.wait_for_load_state("networkidle")
    time.sleep(5)
    p.get_by_role("button", name="Columns").first.click()       # métriques utiles à la place des colonnes par défaut
    time.sleep(1)
    for col in ("Dataset", "Source", "val_auc_pr", "auc_pr", "auc_roc", "maxDepth", "maxIter"):
        p.get_by_placeholder("Search columns").fill(col)
        time.sleep(0.8)
        for node in p.locator("[data-testid=column-selector-tree] [class*=tree-treenode]").all():
            if node.inner_text().strip() == col:
                node.locator("[class*=tree-checkbox]").first.click()
                break
        time.sleep(0.5)
    p.keyboard.press("Escape")
    p.mouse.click(600, 1060)
    grid = p.locator("[role=row]", has_text="recherche_hyper").first         # déplie la grille d'hyperparamètres
    grid.locator("button, [role=button]").first.click()
    p.get_by_title("Hide experiment list").click()
    p.mouse.move(600, 1060)                                                  # sinon l'infobulle du titre s'affiche
    time.sleep(2)
    rows = [b for b in (r.bounding_box() for r in p.locator("[role=row][row-index]").all()) if b]
    shot(p, "mlflow_experience", clip={"x": 0, "y": 0, "width": 1240, "height": max(b["y"] + b["height"] for b in rows) + 14})
    ids = json.dumps(list(latest.values()))
    p.set_viewport_size({"width": 840, "height": 1900})
    p.goto(f"http://localhost:5000/#/compare-runs?runs={ids}&experiments={json.dumps([exp_id])}")
    p.wait_for_load_state("networkidle")
    time.sleep(6)
    for title in ("Visualizations", "Run details"):              # replie les deux premiers blocs
        p.get_by_text(title, exact=True).first.click()
        time.sleep(1)
    p.get_by_text("Show diff only").first.click()                # seulement les paramètres qui diffèrent
    recall = p.get_by_text("recall", exact=True).first
    recall.evaluate("e => { const t = e.closest('table'); t.style.maxHeight = t.style.height = 'none'; }")  # sans ascenseur
    time.sleep(1)
    top = p.get_by_text("Parameters", exact=True).first.bounding_box()["y"] - 10
    box = recall.bounding_box()
    shot(p, "mlflow_comparaison", clip={"x": 0, "y": top, "width": 840, "height": box["y"] + box["height"] + 14 - top})
    p.set_viewport_size(VIEW)
    p.goto("http://localhost:5000/#/models/shoppulse_conversion")
    p.wait_for_load_state("networkidle")
    time.sleep(4)
    p.keyboard.press("Escape")                                   # ferme l'annonce de la nouvelle interface
    time.sleep(1)
    shot(p, "mlflow_registre")


def datadocs(ctx):
    site = os.path.join(ROOT, "quality", "gx", "uncommitted", "data_docs", "local_site")
    pages = sorted(glob.glob(os.path.join(site, "validations", "**", "*.html"), recursive=True), key=os.path.getmtime)
    p = ctx.new_page()
    p.set_viewport_size({"width": 1400, "height": 1000})
    # servies par nginx : dernière validation du checkpoint (détail des attentes), sinon la page d'accueil
    page = os.path.relpath(pages[-1], site).replace("\\", "/") if pages else "index.html"
    p.goto("http://localhost:8090/" + urllib.parse.quote(page))
    p.wait_for_load_state("networkidle")
    time.sleep(3)
    top = p.get_by_text("Overview", exact=True).last.bounding_box()["y"] - 28       # bilan + première colonne contrôlée
    end = p.get_by_text("event_time", exact=True).last.bounding_box()["y"] - 18
    shot(p, "gx_data_docs", clip={"x": 0, "y": top, "width": 1400, "height": end - top})


def minio(ctx):
    p = ctx.new_page()
    p.goto("http://localhost:9002/login")
    p.wait_for_load_state("networkidle")
    p.fill("input#accessKey", E["MINIO_ROOT_USER"])
    p.fill("input#secretKey", E["MINIO_ROOT_PASSWORD"])
    p.click("button[type=submit]")
    p.wait_for_load_state("networkidle")
    time.sleep(3)
    for url, name in [("http://localhost:9002/browser/lakehouse", "minio_lakehouse"),
                      ("http://localhost:9002/browser/lakehouse/Z29sZC8=", "minio_gold")]:  # gold/
        p.goto(url)
        time.sleep(4)
        p.keyboard.press("Escape")   # ferme l'avis de licence sans l'accepter
        time.sleep(1)
        if p.locator("text=What is the GNU AGPL v3?").count():
            print("avis de licence MinIO toujours affiché : capture", name, "non prise")
            continue
        shot(p, name)


def openmetadata(ctx):
    base = "http://localhost:8585"
    p = ctx.new_page()
    p.set_viewport_size({"width": 1600, "height": 1000})
    p.goto(f"{base}/signin", wait_until="commit", timeout=120000)     # premier chargement : ~25 s
    p.wait_for_selector("input#email", timeout=120000)
    p.fill("input#email", "admin@open-metadata.org")
    p.fill("input#password", E["OPENMETADATA_ADMIN_PASSWORD"])
    p.click("button[type=submit]")
    p.wait_for_url(lambda u: "signin" not in u, timeout=60000)
    time.sleep(5)
    p.set_viewport_size({"width": 1600, "height": 1500})
    p.goto(f"{base}/table/postgresql_shoppulse.shop.public.customers", wait_until="commit", timeout=120000)
    time.sleep(25)
    p.keyboard.press("Escape")          # ferme l'annonce de nouveautés
    time.sleep(1)
    shot(p, "openmetadata_pii")
    rows = [p.locator("tr", has=p.get_by_text(c, exact=True)).last.bounding_box() for c in ("customer_id", "email")]
    shot(p, "openmetadata_colonnes", clip={"x": rows[0]["x"], "y": rows[0]["y"], "width": min(rows[0]["width"], 975),
                                           "height": rows[1]["y"] + rows[1]["height"] - rows[0]["y"]})
    lignage(ctx, f"{base}/table/lakehouse_delta.lakehouse.gold.sessions/lineage?fullscreen=true")


def lignage(ctx, url):
    """Lignage de gold/sessions en deux images, pour rester lisible sur une page A4 : amont, puis aval."""
    ctx = ctx.browser.new_context(viewport={"width": 1900, "height": 1000}, device_scale_factor=3, locale="fr-FR",
                                  storage_state=ctx.storage_state(indexed_db=True))     # même session, image plus fine
    p = ctx.new_page()
    p.goto(url, wait_until="commit", timeout=120000)
    time.sleep(30)
    p.keyboard.press("Escape")
    fit = p.locator("[data-testid=fit-screen]")
    if fit.count():                     # menu « ajuster » -> tout le graphe dans la fenêtre
        fit.first.click()
        p.get_by_text("Plein Écran", exact=True).last.click(timeout=5000)
        time.sleep(1)
        p.keyboard.press("Escape")
        p.mouse.move(700, 900)
        time.sleep(3)
    p.add_style_tag(content=".react-flow__minimap, .react-flow__panel {display: none !important}")
    nodes = [n.bounding_box() for n in p.locator(".react-flow__node").all()]
    columns = sorted({round(n["x"]) for n in nodes})
    middle = columns[len(columns) // 2]             # colonne répétée en bas de la première image et en haut de la seconde
    for name, part in (("openmetadata_lignage_amont", [n for n in nodes if round(n["x"]) <= middle]),
                       ("openmetadata_lignage_aval", [n for n in nodes if round(n["x"]) >= middle])):
        left, top = min(n["x"] for n in part) - 8, min(n["y"] for n in part) - 8
        right, bottom = max(n["x"] + n["width"] for n in part) + 8, max(n["y"] + n["height"] for n in part) + 8
        shot(p, name, clip={"x": left, "y": top, "width": right - left, "height": bottom - top})
    ctx.close()


CAPTURES = {"openmetadata": openmetadata, "grafana": grafana, "superset": superset, "airflow": airflow, "mlflow": mlflow,
            "datadocs": datadocs, "minio": minio}
CAPTURES.update({n: (lambda ctx, n=n: grafana(ctx, [n])) for n in GRAFANA})   # ex. grafana_relances


def main():
    os.makedirs(OUT, exist_ok=True)
    wanted = sys.argv[1:] or ["grafana", "superset", "airflow", "mlflow", "datadocs", "minio"]
    failed = []
    with sync_playwright() as pw:
        kw = {"executable_path": CHROME} if os.path.exists(CHROME) else {}
        browser = pw.chromium.launch(**kw)
        for name in wanted:
            ctx = browser.new_context(viewport=VIEW, device_scale_factor=1.5, locale="fr-FR")
            try:
                CAPTURES[name](ctx)
            except Exception as exc:  # une interface indisponible ne bloque pas les autres
                print(f"capture {name} impossible : {exc.__class__.__name__}: {str(exc)[:200]}")
                failed.append(name)
            finally:
                ctx.close()
        browser.close()
    if failed:
        sys.exit(f"captures non refaites (les anciennes images restent en place) : {', '.join(failed)}")


if __name__ == "__main__":
    main()
