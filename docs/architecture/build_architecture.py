"""Schéma d'architecture ShopPulse -> docs/architecture.svg et docs/architecture.png.

Le schéma est décrit ici (boîtes + flèches) pour rester versionnable et modifiable.
Rendu PNG : Chrome headless via Playwright (Chrome installé sur la machine).
Usage (sur l'hôte) : python docs/architecture/build_architecture.py
"""
import html
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
DOCS = os.path.dirname(HERE)
W, H = 1800, 1134

INK, MUTED, LINE = "#1f2933", "#52606d", "#7b8794"
LANE_BG, LANE_BORDER = "#f5f7fa", "#d9e2ec"
ACCENT = "#2f5d8a"

STYLE = {
    "source": ("#ffffff", "#9aa5b1"),
    "kafka": ("#eef2f7", "#52606d"),
    "spark": ("#fff4e6", "#d9822b"),
    "bronze": ("#f3e1cf", "#a0643c"),
    "silver": ("#e8ebef", "#7b8794"),
    "gold": ("#fbefc4", "#c99a06"),
    "ops": ("#e6f0fa", "#2f5d8a"),
    "viz": ("#e9f5ec", "#3f8a55"),
    "gov": ("#f3eefa", "#6b4fa0"),
}

out = []


def esc(s):
    return html.escape(s, quote=True)


def text(x, y, s, size=13, weight=400, color=INK, anchor="middle", italic=False):
    st = ' font-style="italic"' if italic else ""
    out.append(f'<text x="{x}" y="{y}" font-size="{size}" font-weight="{weight}" fill="{color}" '
               f'text-anchor="{anchor}"{st}>{esc(s)}</text>')


def box(x, y, w, h, title, lines=(), kind="source", title_size=14, dashed=False):
    fill, stroke = STYLE[kind]
    dash = ' stroke-dasharray="6 4"' if dashed else ""
    out.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="9" fill="{fill}" stroke="{stroke}" '
               f'stroke-width="1.6"{dash}/>')
    n = len(lines)
    total = title_size + 4 + n * 16
    ty = y + (h - total) / 2 + title_size
    text(x + w / 2, ty, title, size=title_size, weight=700)
    for i, ln in enumerate(lines):
        text(x + w / 2, ty + 20 + i * 16, ln, size=11.5, color=MUTED)
    return (x, y, w, h)


def lane(x, y, w, h, title):
    out.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="14" fill="{LANE_BG}" stroke="{LANE_BORDER}"/>')
    text(x + w / 2, y + 26, title, size=15, weight=700, color=ACCENT)


def arrow(points, label=None, lx=None, ly=None, dashed=False, color=LINE, anchor="middle"):
    d = "M " + " L ".join(f"{px},{py}" for px, py in points)
    dash = ' stroke-dasharray="7 5"' if dashed else ""
    out.append(f'<path d="{d}" fill="none" stroke="{color}" stroke-width="1.8"{dash} marker-end="url(#arr)"/>')
    if label:
        if lx is None:
            (x1, y1), (x2, y2) = points[0], points[1]
            lx, ly = (x1 + x2) / 2, (y1 + y2) / 2 - 7
        for i, part in enumerate(label.split("\n")):
            out.append(f'<text x="{lx}" y="{ly + i * 14}" font-size="11.5" fill="{INK}" text-anchor="{anchor}" '
                       f'paint-order="stroke" stroke="#ffffff" stroke-width="4">{esc(part)}</text>')


def build():
    out.append(f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}" '
               f'font-family="Segoe UI, Helvetica, Arial, sans-serif">')
    out.append('<defs><marker id="arr" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" '
               f'orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="{LINE}"/></marker></defs>')
    out.append(f'<rect width="{W}" height="{H}" fill="#ffffff"/>')
    text(40, 44, "ShopPulse : plateforme décisionnelle e-commerce", size=24, weight=700, anchor="start")
    text(40, 70, "Architecture Kappa (un seul traitement, flux et rejeu) et médaillon Delta Lake "
                 "Bronze / Silver / Gold", size=14, color=MUTED, anchor="start")
    out.append('<g transform="translate(0,28)">')

    top, lh = 92, 778
    lane(30, top, 250, lh, "Sources")
    lane(300, top, 230, lh, "Ingestion (Kafka 4)")
    lane(550, top, 320, lh, "Traitement (Spark 3.5)")
    lane(890, top, 280, lh, "Lakehouse (MinIO S3)")
    lane(1190, top, 290, lh, "Orchestration et ML")
    lane(1500, top, 270, lh, "Restitution")

    # Sources
    box(50, 150, 210, 96, "Simulateur du site", ["rejeu REES46 (oct. 2019)", "clics + anomalies injectées",
                                                   "2 000 événements/s"], "source")
    box(50, 360, 210, 84, "PostgreSQL « shop »", ["clients synthétiques (Faker)", "commandes, consentement"],
        "source")
    box(50, 560, 210, 84, "Debezium 2.7", ["Kafka Connect", "lecture du WAL (pgoutput)"], "source")

    # Kafka
    box(320, 150, 190, 96, "ecom.events", ["clics JSON, 3 partitions", "rétention 30 jours",
                                           "= journal de rejeu"], "kafka")
    box(320, 560, 190, 84, "shop.public.*", ["CDC clients", "CDC commandes"], "kafka")
    box(320, 742, 190, 100, "Prometheus", ["débit par topic", "(kafka-exporter) ; retard", "et durée des lots (Spark)"], "ops")

    # Spark streaming
    out.append('<rect x="565" y="138" width="290" height="604" rx="12" fill="#fffaf3" stroke="#d9822b" '
               'stroke-width="1.6"/>')
    text(710, 162, "Structured Streaming", size=14, weight=700)
    text(710, 180, "spark/pipeline.py + transforms.py", size=11.5, color=MUTED)
    box(585, 194, 250, 66, "Bronze : brut sans perte", ["+ ingestion_ts, source, offset Kafka"], "spark",
        title_size=13)
    box(585, 274, 250, 110, "Silver : qualité", ["règles de rejet -> quarantaine (motif)",
                                                 "Great Expectations par micro-batch",
                                                 "dédoublonnage sur event_id",
                                                 "pseudonymisation SHA-256 salée"], "spark", title_size=13)
    box(585, 398, 250, 66, "Silver : CDC", ["MERGE clients / commandes", "PII masquées"], "spark",
        title_size=13)
    box(585, 478, 250, 82, "Gold : sessionisation", ["fenêtre de session 30 min", "conversion, abandon de panier",
                                                     "watermark (événements tardifs)"], "spark", title_size=13)
    box(585, 574, 250, 98, "Scoring temps réel", ["paniers récents notés par le", "modèle champion (MLflow) ;",
                                                  "relance après 30 min sans clic"], "spark", title_size=13)
    text(710, 696, "exactement-une-fois : txnAppId (Delta)", size=11.5, color=MUTED)
    text(710, 712, "et batch_log (PostgreSQL)", size=11.5, color=MUTED)
    box(585, 760, 250, 88, "Rejeu Kappa v2", ["relecture du topic depuis l'origine", "nouvelle règle : 15 min",
                                              "-> gold/sessions_v2"], "spark", title_size=13, dashed=True)

    # Lakehouse
    out.append('<rect x="905" y="138" width="250" height="714" rx="12" fill="#ffffff" stroke="#bcccdc" '
               'stroke-width="1.4"/>')
    text(1030, 162, "Delta Lake 3.2", size=14, weight=700)
    text(1030, 180, "ACID, time travel, VACUUM", size=11.5, color=MUTED)
    box(922, 196, 216, 90, "Bronze", ["bronze/events", "bronze/cdc"], "bronze")
    box(922, 320, 216, 120, "Silver", ["silver/events", "silver/events_quarantine", "silver/customers",
                                       "silver/orders"], "silver")
    box(922, 474, 216, 364, "Gold", ["gold/sessions", "gold/sessions_v2", "gold/cube_sales",
                                     "gold/kpi_daily, kpi_hourly", "gold/top_products", "gold/ml_features",
                                     "gold/session_scores", "gold/live_scores", "", "quality/ge_results",
                                     "governance/erasure_log"], "gold")

    # Orchestration / ML
    box(1205, 154, 260, 160, "Airflow 2.10", ["DAG shoppulse_decisionnel (10 tâches)", "fraîcheur -> qualité GX",
                                              "-> effacements RGPD -> fin de flux", "-> features -> entraînement",
                                              "-> scoring -> cube", "-> maintenance -> catalogue"], "ops")
    box(1205, 338, 260, 82, "Spark SQL", ["cube GROUP BY CUBE", "jour x catégorie x marque, KPI"], "ops")
    box(1205, 444, 260, 82, "Spark MLlib", ["régression logistique vs GBT", "grille d'hyperparamètres, split temporel"],
        "ops")
    box(1205, 550, 260, 82, "MLflow 2.19", ["suivi des runs, artefacts", "registre : « champion » et son seuil"],
        "ops")
    box(1205, 656, 260, 82, "Great Expectations", ["checkpoint d'entrée Silver", "Data Docs HTML (nginx)"], "ops")
    box(1205, 762, 260, 82, "Scoring batch", ["p(achat) par session", "relances : abandon + consentement"],
        "ops")

    # Restitution
    box(1515, 154, 240, 84, "Spark Thrift Server", ["tables Gold en SQL direct", "(hive://, sans copie)"], "viz")
    box(1515, 300, 240, 100, "Superset 4.1", ["dashboard métier : cube,", "conversion, abandon, relances",
                                              "rôle lecteur"], "viz")
    box(1515, 466, 240, 110, "PostgreSQL « serving »", ["tables Gold publiées (JDBC)", "monitoring temps réel",
                                                        "rôle bi_reader en", "lecture seule"], "viz")
    box(1515, 656, 240, 110, "Grafana", ["flux, CA, quarantaine, GX,", "relances en direct,", "Kafka et Spark (Prometheus)"],
        "viz")

    # Flèches : sources -> Kafka
    arrow([(260, 198), (320, 198)], "clics", 290, 190)
    arrow([(155, 246), (155, 360)], "commandes", 160, 306, anchor="start")
    arrow([(155, 444), (155, 560)], "WAL", 160, 506, anchor="start")
    arrow([(260, 602), (320, 602)])
    # Kafka -> Spark
    arrow([(510, 198), (548, 198), (548, 219), (585, 219)])
    arrow([(510, 602), (548, 602), (548, 239), (585, 239)])
    arrow([(510, 222), (529, 222), (529, 804), (585, 804)], "relecture", 557, 796, dashed=True)
    # Spark -> Delta
    arrow([(835, 227), (922, 241)], "écrit", 878, 224)
    arrow([(835, 329), (922, 360)])
    arrow([(835, 431), (922, 405)])
    arrow([(835, 519), (922, 540)])
    arrow([(835, 623), (922, 640)])
    arrow([(835, 804), (922, 780)], dashed=True)
    # médaillon
    arrow([(1030, 286), (1030, 320)])
    arrow([(1030, 440), (1030, 474)])
    # Delta -> jobs batch et serveur Thrift
    arrow([(1138, 656), (1180, 656)], "lit", 1159, 648)
    out.append(f'<path d="M 1180,803 L 1180,136 L 1492,136 L 1492,196" fill="none" stroke="{LINE}" '
               f'stroke-width="1.8"/>')
    arrow([(1492, 196), (1515, 196)])
    for y in (234, 379, 485, 591, 697, 803):
        arrow([(1180, y), (1205, y)])
    # jobs -> serving
    arrow([(1465, 379), (1490, 379), (1490, 521), (1515, 521)], "publie", 1488, 538, anchor="middle")
    # streaming -> serving (monitoring temps réel et relances)
    arrow([(838, 138), (838, 84), (1784, 84), (1784, 521), (1755, 521)],
          "temps réel : kpi_minute, sessions_minute, rejects_minute, quality_runs, paniers_live", 1180, 78)
    # vers les outils de restitution
    arrow([(1635, 238), (1635, 300)], "SQL", 1642, 273, anchor="start")
    arrow([(1635, 466), (1635, 400)], "SQL", 1642, 437, anchor="start")
    arrow([(1635, 576), (1635, 656)], "SQL", 1642, 620, anchor="start")
    # supervision : Kafka et pipeline -> Prometheus -> Grafana
    arrow([(415, 644), (415, 742)], "métriques", 420, 698, anchor="start")
    arrow([(415, 842), (415, 886), (1635, 886), (1635, 766)], "supervision de Kafka et de Spark Streaming", 1030, 880)

    # Gouvernance
    gy = 906
    out.append(f'<rect x="30" y="{gy}" width="1740" height="168" rx="14" fill="#faf8fd" stroke="#d6cbe9"/>')
    text(900, gy + 28, "Gouvernance et RGPD (transverse)", size=15, weight=700, color="#6b4fa0")
    items = [
        ("Pseudonymisation", ["user_key = SHA-256(sel + id)", "dès l'entrée en Silver"]),
        ("Minimisation", ["nom supprimé, email et", "téléphone masqués en Silver"]),
        ("Consentement", ["relance uniquement si", "marketing_consent = vrai"]),
        ("Droit à l'effacement", ["PostgreSQL + CDC + Delta", "+ VACUUM, journal d'audit"]),
        ("Conservation", ["Bronze 90 j, quarantaine 30 j", "Kafka 30 j"]),
        ("Accès", ["un compte MinIO par composant,", "debezium et bi_reader limités"]),
        ("OpenMetadata", ["catalogue, responsables,", "lignage, étiquettes PII"]),
    ]
    bw, gap = 226, 18
    x0 = 30 + (1740 - (len(items) * bw + (len(items) - 1) * gap)) / 2
    for i, (t, ls) in enumerate(items):
        box(x0 + i * (bw + gap), gy + 46, bw, 100, t, ls, "gov", title_size=13)

    out.append("</g></svg>")
    return "\n".join(out)


def main():
    svg = build()
    svg_path = os.path.join(DOCS, "architecture.svg")
    with open(svg_path, "w", encoding="utf-8", newline="\n") as f:
        f.write(svg)
    png_path = os.path.join(DOCS, "architecture.png")
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        print("playwright absent : seul le SVG est produit", file=sys.stderr)
        return
    chrome = os.environ.get("CHROME_PATH", r"C:\Program Files\Google\Chrome\Application\chrome.exe")
    with sync_playwright() as p:
        kw = {"executable_path": chrome} if os.path.exists(chrome) else {}
        b = p.chromium.launch(**kw)
        page = b.new_page(viewport={"width": W, "height": H}, device_scale_factor=2)
        page.set_content(f"<html><body style='margin:0'>{svg}</body></html>")
        page.locator("svg").screenshot(path=png_path)
        b.close()
    print("écrit :", svg_path, png_path)


if __name__ == "__main__":
    main()
