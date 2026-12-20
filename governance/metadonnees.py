"""Métadonnées métier de ShopPulse : descriptions, responsables, lignage, classification des données personnelles.

Source unique (sans dépendance) pour :
- governance/catalog.py              catalogue de secours (docs/catalogue/ et serving.data_catalog) ;
- governance/rgpd_erase.py, rgpd_audit.py    tables à purger et à contrôler (TABLES_A_EFFACER) ;
- infra/openmetadata/ingest.py       catalogue OpenMetadata (profil gov).

Les schémas, eux, ne sont jamais recopiés ici : ils sont lus dans les tables.
"""

H, A = "Hibatallah BAETOUTY", "Abdelali SAHIA"

# (couche, table) -> description, responsable, sources, colonnes sensibles {colonne: classification}
TABLES = {
    ("bronze", "events"): ("Clics bruts du site tels que reçus de Kafka (JSON), sans perte", H,
                           ["kafka:ecom.events"], {"payload": "PII indirecte (user_id en clair)"}),
    ("bronze", "cdc"): ("Événements CDC Debezium bruts (clients, commandes)", H,
                        ["kafka:shop.public.customers", "kafka:shop.public.orders"],
                        {"payload": "PII directe (nom, email, téléphone)",
                         "kafka_key": "PII indirecte (identifiant client en clair)"}),
    ("silver", "events"): ("Événements typés, conformes, dédupliqués ; client pseudonymisé", H,
                           ["bronze/events"], {"user_key": "pseudonyme (SHA-256 salé)"}),
    ("silver", "events_quarantine"): ("Événements rejetés par les contrôles qualité, avec motif", H,
                                      ["bronze/events"], {"user_key": "pseudonyme"}),
    ("silver", "customers"): ("Référentiel clients à jour (MERGE CDC), PII masquées", H,
                              ["bronze/cdc"], {"user_key": "pseudonyme", "email_masked": "PII masquée",
                                               "phone_masked": "PII masquée", "city": "quasi-identifiant"}),
    ("silver", "orders"): ("Commandes à jour (MERGE CDC) : statut paid/shipped/delivered/cancelled", H,
                           ["bronze/cdc"], {"user_key": "pseudonyme"}),
    ("gold", "sessions"): ("Une ligne par session terminée : activité, panier, conversion, abandon", H,
                           ["silver/events"], {"user_key": "pseudonyme"}),
    ("gold", "ml_features"): ("Features ML par session + historique client", A,
                              ["gold/sessions", "silver/customers"], {"user_key": "pseudonyme", "city": "quasi-identifiant"}),
    ("gold", "session_scores"): ("Probabilité d'achat (modèle champion) et cibles de relance", A,
                                 ["gold/ml_features", "mlflow:shoppulse_conversion@champion"],
                                 {"user_key": "pseudonyme"}),
    ("gold", "live_scores"): ("Scoring temps réel : une ligne par notation d'un panier en cours ou inactif", A,
                              ["silver/events", "gold/sessions", "silver/customers",
                               "mlflow:shoppulse_conversion@champion"], {"user_key": "pseudonyme"}),
    ("gold", "sessions_fin_de_flux"): ("Clés des sessions ajoutées à Gold par la clôture de fin de flux", H,
                                       ["silver/events"], {}),
    ("gold", "cube_sales"): ("Cube OLAP jour x catégorie x marque (Spark SQL GROUP BY CUBE)", A,
                             ["silver/events"], {}),
    ("gold", "kpi_daily"): ("Indicateurs de décision quotidiens (conversion, abandon, CA)", A,
                            ["gold/sessions"], {}),
    ("gold", "kpi_hourly"): ("Profil horaire de l'activité", A, ["silver/events"], {}),
    ("gold", "top_products"): ("200 produits au plus fort chiffre d'affaires", A, ["silver/events"], {}),
    ("quality", "ge_results"): ("Résultats Great Expectations par micro-batch", H, ["silver/events"], {}),
    ("governance", "erasure_log"): ("Journal d'audit des effacements RGPD : pseudonyme et nombre de lignes", A,
                                    ["shop.erasure_requests"], {"user_key": "pseudonyme"}),
}

# Droit à l'effacement : tables purgées puis auditées, c'est-à-dire toutes celles qui portent le pseudonyme du client,
# plus la sortie du rejeu Kappa. Le journal d'audit est exclu : il garde la trace de la demande.
TABLES_A_EFFACER = [table for table, (*_, sensibles) in TABLES.items()
                    if "user_key" in sensibles and table != ("governance", "erasure_log")] + [("gold", "sessions_v2")]

# Topics Kafka : description, responsable, source, champs [(nom, type, description, classification)]
TOPICS = {
    "ecom.events": ("Clics du site (vue, ajout au panier, achat), une ligne JSON par événement ; clé = session", H,
                    None, [
                        ("event_id", "STRING", "Identifiant de l'événement, sert à la déduplication", ""),
                        ("event_time", "STRING", "Heure du clic sur le site (UTC)", ""),
                        ("event_type", "STRING", "view, cart ou purchase", ""),
                        ("product_id", "LONG", "Produit consulté ou acheté", ""),
                        ("category_id", "LONG", "Catégorie du produit", ""),
                        ("category_code", "STRING", "Arborescence de la catégorie (ex. electronics.smartphone)", ""),
                        ("brand", "STRING", "Marque", ""),
                        ("price", "DOUBLE", "Prix en dollars", ""),
                        ("user_id", "LONG", "Identifiant client en clair", "PII indirecte (identifiant en clair)"),
                        ("user_session", "STRING", "Identifiant de session du navigateur", ""),
                    ]),
    "shop.public.customers": ("Modifications de la table clients capturées par Debezium (CDC)", H, "shop.customers", [
        ("customer_id", "LONG", "Identifiant client", "PII indirecte (identifiant en clair)"),
        ("first_name", "STRING", "Prénom", "PII directe"),
        ("last_name", "STRING", "Nom", "PII directe"),
        ("email", "STRING", "Adresse email", "PII directe"),
        ("phone", "STRING", "Téléphone", "PII directe"),
        ("city", "STRING", "Ville", "quasi-identifiant"),
        ("marketing_consent", "BOOLEAN", "Consentement marketing", ""),
    ]),
    "shop.public.orders": ("Modifications de la table commandes capturées par Debezium (CDC)", H, "shop.orders", [
        ("order_id", "LONG", "Identifiant de commande", ""),
        ("customer_id", "LONG", "Identifiant client", "PII indirecte (identifiant en clair)"),
        ("user_session", "STRING", "Session d'achat", ""),
        ("product_id", "LONG", "Produit", ""),
        ("price", "DOUBLE", "Prix en dollars", ""),
        ("status", "STRING", "paid, shipped, delivered ou cancelled", ""),
    ]),
}

# (base, table) -> description, responsable, sources, colonnes sensibles
POSTGRES = {
    ("shop", "customers"): ("Référentiel clients du site (synthétique, Faker) : seule table PostgreSQL avec l'identité en clair", H,
                            [], {"customer_id": "PII indirecte (identifiant en clair)", "first_name": "PII directe",
                                 "last_name": "PII directe", "email": "PII directe", "phone": "PII directe",
                                 "city": "quasi-identifiant"}),
    ("shop", "orders"): ("Commandes créées par le site à chaque achat", H, [],
                         {"customer_id": "PII indirecte (identifiant en clair)"}),
    ("shop", "erasure_requests"): ("Demandes de droit à l'effacement (RGPD art. 17), traitées par le DAG", A, [],
                                   {"customer_id": "PII indirecte (identifiant en clair)"}),
    ("serving", "cube_sales"): ("Cube des ventes publié pour Superset", A, ["gold/cube_sales"], {}),
    ("serving", "kpi_daily"): ("Indicateurs quotidiens publiés pour Superset", A, ["gold/kpi_daily"], {}),
    ("serving", "kpi_hourly"): ("Profil horaire publié pour Superset", A, ["gold/kpi_hourly"], {}),
    ("serving", "top_products"): ("Produits au plus fort chiffre d'affaires, publiés pour Superset", A, ["gold/top_products"], {}),
    ("serving", "relances_daily"): ("Relances ciblées par jour (scoring batch)", A, ["gold/session_scores"], {}),
    ("serving", "paniers_live"): ("Paniers notés en temps réel : relance programmée, envoyée ou annulée", A,
                                  ["gold/live_scores"], {"user_key": "pseudonyme"}),
    ("serving", "kpi_minute"): ("Activité par minute (panneaux temps réel de Grafana)", H, ["silver/events"], {}),
    ("serving", "sessions_minute"): ("Sessions terminées par minute (Grafana)", H, ["gold/sessions"], {}),
    ("serving", "rejects_minute"): ("Événements rejetés par minute et par motif (Grafana)", H,
                                    ["silver/events_quarantine"], {}),
    ("serving", "quality_runs"): ("Contrôles Great Expectations par micro-batch (Grafana)", H,
                                  ["quality/ge_results"], {}),
    ("serving", "data_catalog"): ("Catalogue de secours produit par governance/catalog.py", A, [], {}),
    ("serving", "batch_log"): ("Journal technique des micro-batchs déjà publiés (exactement-une-fois)", H, [], {}),
}

# Tableaux de bord : clé -> titre, outil, adresse, description, tables lues
DASHBOARDS = {
    "pilotage_ecommerce": ("ShopPulse - Pilotage e-commerce", "superset", "http://localhost:8088/superset/dashboard/shoppulse/",
                           "Ventes, conversion, abandon de panier, relances ciblées", H,
                           ["serving.kpi_daily", "serving.cube_sales", "serving.top_products", "serving.kpi_hourly",
                            "serving.relances_daily", "serving.data_catalog", "gold/cube_sales", "gold/sessions"]),
    "monitoring_temps_reel": ("ShopPulse - Monitoring temps réel", "grafana", "http://localhost:3000/d/shoppulse-rt",
                              "Débit, latence, qualité et relances en direct", H,
                              ["serving.kpi_minute", "serving.sessions_minute", "serving.rejects_minute",
                               "serving.quality_runs", "serving.paniers_live"]),
}

# Description des colonnes, commune à toutes les tables où elles apparaissent
COLONNES = {
    "payload": "Message JSON d'origine (identifiant client masqué dans la quarantaine)",
    "kafka_key": "Clé du message Kafka : session pour les clics, clé primaire pour le CDC",
    "topic": "Topic d'origine", "partition": "Partition Kafka", "offset": "Position dans la partition (rejeu possible)",
    "kafka_ts": "Heure d'écriture dans Kafka", "ingestion_ts": "Heure d'arrivée dans le lakehouse",
    "ingest_date": "Jour d'ingestion (partition)", "source": "Système d'origine",
    "event_id": "Identifiant unique de l'événement (clé de déduplication)", "event_time": "Heure du clic sur le site (UTC)",
    "event_date": "Jour du clic (partition)", "event_type": "view, cart ou purchase",
    "product_id": "Produit", "category_id": "Catégorie du produit", "category_code": "Arborescence de la catégorie",
    "category_l1": "Premier niveau de la catégorie", "brand": "Marque, en minuscules", "price": "Prix en dollars",
    "user_key": "Client pseudonymisé : SHA-256(sel secret + identifiant)",
    "user_session": "Identifiant de session du navigateur (avec session_start : clé d'une session)",
    "reject_reason": "Motif de rejet par les règles de qualité", "cdc_op": "Opération Debezium : c, u, d ou r",
    "cdc_ts": "Heure de la modification dans PostgreSQL", "email_masked": "Email masqué (a***@domaine)",
    "phone_masked": "Téléphone masqué (derniers chiffres seulement)", "city": "Ville du client",
    "marketing_consent": "Accord du client pour être relancé", "created_at": "Création de l'enregistrement",
    "updated_at": "Dernière modification", "order_id": "Identifiant de commande",
    "session_start": "Premier clic de la session", "session_end": "Dernier clic de la session + délai d'inactivité",
    "duration_s": "Durée de la session en secondes", "n_events": "Nombre de clics", "n_views": "Produits consultés (clics)",
    "n_carts": "Ajouts au panier", "n_purchases": "Achats", "n_products": "Produits distincts (estimation)",
    "n_categories": "Catégories distinctes (estimation)", "n_brands": "Marques distinctes (estimation)", "avg_view_price": "Prix moyen consulté",
    "max_price": "Prix le plus élevé consulté", "cart_value": "Valeur du panier en dollars",
    "revenue": "Chiffre d'affaires en dollars", "main_category": "Première catégorie consultée dans la session",
    "session_date": "Jour de la session (partition)", "start_hour": "Heure de début (0 à 23)",
    "day_of_week": "Jour de la semaine", "converted": "Au moins un achat", "abandoned": "Panier sans achat",
    "abandon_gap_min": "Seuil d'inactivité qui clôt la session (minutes)", "logic_version": "Version de la logique métier",
    "cart_ratio": "Ajouts au panier / (vues + 1)", "views_per_product": "Vues par produit distinct",
    "prev_sessions": "Sessions précédentes du client", "prev_conversions": "Sessions précédentes converties",
    "prev_conv_rate": "Taux de conversion passé", "prev_carts": "Ajouts au panier passés",
    "days_since_prev": "Jours depuis la session précédente (-1 : première visite)",
    "tenure_days": "Ancienneté du client en jours", "consent": "Consentement marketing (0 ou 1)",
    "label": "Cible : la session a abouti à un achat", "p_achat": "Probabilité d'achat prédite par le modèle champion",
    "cible_relance": "Panier à relancer : fort potentiel, consentement, pas d'achat", "scored_at": "Heure de la notation",
    "grouping_level": "Niveau d'agrégation du cube (GROUPING_ID)", "reject_count": "Événements rejetés",
    "statut": "en_cours, inactif ou achat", "model_version": "Version du modèle dans le registre MLflow",
    "programmee_at": "Relance programmée (panier en cours à fort potentiel)", "relance_at": "Relance envoyée (30 min sans clic)",
    "annulee_at": "Relance annulée par un achat", "max_latency_s": "Délai maximal entre Kafka et Silver",
    "customer_id": "Identifiant client en clair", "first_name": "Prénom", "last_name": "Nom", "email": "Adresse email",
    "phone": "Téléphone", "run_ts": "Heure du contrôle", "failed": "Attentes en échec", "row_count": "Lignes contrôlées",
}


def etiquettes(classification: str) -> list[str]:
    """Classification en clair -> étiquettes du catalogue (classifications PII standard et RGPD du projet).

    Un pseudonyme reste une donnée personnelle (RGPD art. 4.5) : il est étiqueté, mais non « sensible ».
    """
    c = classification.lower()
    if not c:
        return []
    if c.startswith("pii directe"):
        return ["PII.Sensitive", "RGPD.DonneeDirecte"]
    if c.startswith("pii indirecte"):
        return ["PII.Sensitive", "RGPD.IdentifiantEnClair"]
    if c.startswith("pii masquée"):
        return ["PII.NonSensitive", "RGPD.DonneeMasquee"]
    if c.startswith("pseudonyme"):
        return ["PII.NonSensitive", "RGPD.Pseudonyme"]
    if c.startswith("quasi-identifiant"):
        return ["PII.NonSensitive", "RGPD.QuasiIdentifiant"]
    raise ValueError(f"classification inconnue : {classification}")
