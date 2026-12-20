# Catalogue de métadonnées ShopPulse

_Généré automatiquement par `governance/catalog.py`._

| Table | Description | Responsable | Sources | Lignes | Taille (Mo) | Colonnes sensibles |
|---|---|---|---|---:|---:|---|
| `bronze.events` | Clics bruts du site tels que reçus de Kafka (JSON), sans perte | Hibatallah BAETOUTY | kafka:ecom.events | 10,616,573 | 1241.1 | payload (PII indirecte (user_id en clair)) |
| `bronze.cdc` | Événements CDC Debezium bruts (clients, commandes) | Hibatallah BAETOUTY | kafka:shop.public.customers, kafka:shop.public.orders | 3,577,823 | 451.7 | kafka_key (PII indirecte (identifiant client en clair)), payload (PII directe (nom, email, téléphone)) |
| `silver.events` | Événements typés, conformes, dédupliqués ; client pseudonymisé | Hibatallah BAETOUTY | bronze/events | 10,593,105 | 1271.2 | user_key (pseudonyme (SHA-256 salé)) |
| `silver.events_quarantine` | Événements rejetés par les contrôles qualité, avec motif | Hibatallah BAETOUTY | bronze/events | 5,276 | 5.3 | user_key (pseudonyme) |
| `silver.customers` | Référentiel clients à jour (MERGE CDC), PII masquées | Hibatallah BAETOUTY | bronze/cdc | 3,022,289 | 206.9 | user_key (pseudonyme), email_masked (PII masquée), phone_masked (PII masquée), city (quasi-identifiant) |
| `silver.orders` | Commandes à jour (MERGE CDC) : statut paid/shipped/delivered/cancelled | Hibatallah BAETOUTY | bronze/cdc | 186,003 | 22.8 | user_key (pseudonyme) |
| `gold.sessions` | Une ligne par session terminée : activité, panier, conversion, abandon | Hibatallah BAETOUTY | silver/events | 2,356,691 | 295.5 | user_key (pseudonyme) |
| `gold.ml_features` | Features ML par session + historique client | Abdelali SAHIA | gold/sessions, silver/customers | 2,356,691 | 251.9 | user_key (pseudonyme), city (quasi-identifiant) |
| `gold.session_scores` | Probabilité d'achat (modèle champion) et cibles de relance | Abdelali SAHIA | gold/ml_features, mlflow:shoppulse_conversion@champion | 2,356,691 | 266.6 | user_key (pseudonyme) |
| `gold.live_scores` | Scoring temps réel : une ligne par notation d'un panier en cours ou inactif | Abdelali SAHIA | silver/events, gold/sessions, silver/customers, mlflow:shoppulse_conversion@champion | 277,117 | 51.1 | user_key (pseudonyme) |
| `gold.sessions_fin_de_flux` | Clés des sessions ajoutées à Gold par la clôture de fin de flux | Hibatallah BAETOUTY | silver/events | 393 | 0.0 | - |
| `gold.cube_sales` | Cube OLAP jour x catégorie x marque (Spark SQL GROUP BY CUBE) | Abdelali SAHIA | silver/events | 5,875 | 0.2 | - |
| `gold.kpi_daily` | Indicateurs de décision quotidiens (conversion, abandon, CA) | Abdelali SAHIA | gold/sessions | 31 | 0.0 | - |
| `gold.kpi_hourly` | Profil horaire de l'activité | Abdelali SAHIA | silver/events | 72 | 0.0 | - |
| `gold.top_products` | 200 produits au plus fort chiffre d'affaires | Abdelali SAHIA | silver/events | 200 | 0.0 | - |
| `quality.ge_results` | Résultats Great Expectations par micro-batch | Hibatallah BAETOUTY | silver/events | 361 | 0.8 | - |
| `governance.erasure_log` | Journal d'audit des effacements RGPD : pseudonyme et nombre de lignes | Abdelali SAHIA | shop.erasure_requests | 1 | 0.0 | user_key (pseudonyme) |

## bronze.events

Clics bruts du site tels que reçus de Kafka (JSON), sans perte  
Chemin : `s3a://lakehouse/bronze/events` · partitions : ['ingest_date'] · dernière opération : DELETE (2026-12-20 02:23:16)

| Colonne | Type | Description | Classification |
|---|---|---|---|
| kafka_key | string | Clé du message Kafka : session pour les clics, clé primaire pour le CDC | - |
| payload | string | Message JSON d'origine (identifiant client masqué dans la quarantaine) | PII indirecte (user_id en clair) |
| topic | string | Topic d'origine | - |
| partition | int | Partition Kafka | - |
| offset | bigint | Position dans la partition (rejeu possible) | - |
| kafka_ts | timestamp | Heure d'écriture dans Kafka | - |
| ingestion_ts | timestamp | Heure d'arrivée dans le lakehouse | - |
| source | string | Système d'origine | - |
| ingest_date | date | Jour d'ingestion (partition) | - |

## bronze.cdc

Événements CDC Debezium bruts (clients, commandes)  
Chemin : `s3a://lakehouse/bronze/cdc` · partitions : ['ingest_date'] · dernière opération : DELETE (2026-12-20 02:23:27)

| Colonne | Type | Description | Classification |
|---|---|---|---|
| kafka_key | string | Clé du message Kafka : session pour les clics, clé primaire pour le CDC | PII indirecte (identifiant client en clair) |
| payload | string | Message JSON d'origine (identifiant client masqué dans la quarantaine) | PII directe (nom, email, téléphone) |
| topic | string | Topic d'origine | - |
| partition | int | Partition Kafka | - |
| offset | bigint | Position dans la partition (rejeu possible) | - |
| kafka_ts | timestamp | Heure d'écriture dans Kafka | - |
| ingestion_ts | timestamp | Heure d'arrivée dans le lakehouse | - |
| source | string | Système d'origine | - |
| ingest_date | date | Jour d'ingestion (partition) | - |

## silver.events

Événements typés, conformes, dédupliqués ; client pseudonymisé  
Chemin : `s3a://lakehouse/silver/events` · partitions : ['event_date'] · dernière opération : DELETE (2026-12-20 02:23:37)

| Colonne | Type | Description | Classification |
|---|---|---|---|
| event_id | string | Identifiant unique de l'événement (clé de déduplication) | - |
| event_time | timestamp | Heure du clic sur le site (UTC) | - |
| event_date | date | Jour du clic (partition) | - |
| event_type | string | view, cart ou purchase | - |
| product_id | bigint | Produit | - |
| category_id | bigint | Catégorie du produit | - |
| category_code | string | Arborescence de la catégorie | - |
| category_l1 | string | Premier niveau de la catégorie | - |
| brand | string | Marque, en minuscules | - |
| price | double | Prix en dollars | - |
| user_key | string | Client pseudonymisé : SHA-256(sel secret + identifiant) | pseudonyme (SHA-256 salé) |
| user_session | string | Identifiant de session du navigateur (avec session_start : clé d'une session) | - |
| kafka_ts | timestamp | Heure d'écriture dans Kafka | - |
| ingestion_ts | timestamp | Heure d'arrivée dans le lakehouse | - |

## silver.events_quarantine

Événements rejetés par les contrôles qualité, avec motif  
Chemin : `s3a://lakehouse/silver/events_quarantine` · partitions : - · dernière opération : WRITE (2026-12-12 19:38:47)

| Colonne | Type | Description | Classification |
|---|---|---|---|
| reject_reason | string | Motif de rejet par les règles de qualité | - |
| event_id | string | Identifiant unique de l'événement (clé de déduplication) | - |
| event_type | string | view, cart ou purchase | - |
| price | double | Prix en dollars | - |
| user_key | string | Client pseudonymisé : SHA-256(sel secret + identifiant) | pseudonyme |
| payload | string | Message JSON d'origine (identifiant client masqué dans la quarantaine) | - |
| kafka_ts | timestamp | Heure d'écriture dans Kafka | - |
| ingestion_ts | timestamp | Heure d'arrivée dans le lakehouse | - |

## silver.customers

Référentiel clients à jour (MERGE CDC), PII masquées  
Chemin : `s3a://lakehouse/silver/customers` · partitions : - · dernière opération : MERGE (2026-12-20 02:22:58)

| Colonne | Type | Description | Classification |
|---|---|---|---|
| cdc_op | string | Opération Debezium : c, u, d ou r | - |
| user_key | string | Client pseudonymisé : SHA-256(sel secret + identifiant) | pseudonyme |
| email_masked | string | Email masqué (a***@domaine) | PII masquée |
| phone_masked | string | Téléphone masqué (derniers chiffres seulement) | PII masquée |
| city | string | Ville du client | quasi-identifiant |
| marketing_consent | boolean | Accord du client pour être relancé | - |
| created_at | timestamp | Création de l'enregistrement | - |
| updated_at | timestamp | Dernière modification | - |
| cdc_ts | timestamp | Heure de la modification dans PostgreSQL | - |

## silver.orders

Commandes à jour (MERGE CDC) : statut paid/shipped/delivered/cancelled  
Chemin : `s3a://lakehouse/silver/orders` · partitions : - · dernière opération : MERGE (2026-12-20 02:23:02)

| Colonne | Type | Description | Classification |
|---|---|---|---|
| cdc_op | string | Opération Debezium : c, u, d ou r | - |
| order_id | bigint | Identifiant de commande | - |
| user_key | string | Client pseudonymisé : SHA-256(sel secret + identifiant) | pseudonyme |
| user_session | string | Identifiant de session du navigateur (avec session_start : clé d'une session) | - |
| product_id | bigint | Produit | - |
| price | double | Prix en dollars | - |
| status | string | - | - |
| event_time | timestamp | Heure du clic sur le site (UTC) | - |
| created_at | timestamp | Création de l'enregistrement | - |
| updated_at | timestamp | Dernière modification | - |
| cdc_ts | timestamp | Heure de la modification dans PostgreSQL | - |

## gold.sessions

Une ligne par session terminée : activité, panier, conversion, abandon  
Chemin : `s3a://lakehouse/gold/sessions` · partitions : ['session_date'] · dernière opération : OPTIMIZE (2026-12-20 04:08:01)

| Colonne | Type | Description | Classification |
|---|---|---|---|
| user_session | string | Identifiant de session du navigateur (avec session_start : clé d'une session) | - |
| user_key | string | Client pseudonymisé : SHA-256(sel secret + identifiant) | pseudonyme |
| session_start | timestamp | Premier clic de la session | - |
| session_end | timestamp | Dernier clic de la session + délai d'inactivité | - |
| duration_s | bigint | Durée de la session en secondes | - |
| n_events | bigint | Nombre de clics | - |
| n_views | bigint | Produits consultés (clics) | - |
| n_carts | bigint | Ajouts au panier | - |
| n_purchases | bigint | Achats | - |
| n_products | bigint | Produits distincts (estimation) | - |
| n_categories | bigint | Catégories distinctes (estimation) | - |
| n_brands | bigint | Marques distinctes (estimation) | - |
| avg_view_price | double | Prix moyen consulté | - |
| max_price | double | Prix le plus élevé consulté | - |
| cart_value | double | Valeur du panier en dollars | - |
| revenue | double | Chiffre d'affaires en dollars | - |
| main_category | string | Première catégorie consultée dans la session | - |
| session_date | date | Jour de la session (partition) | - |
| start_hour | int | Heure de début (0 à 23) | - |
| day_of_week | int | Jour de la semaine | - |
| converted | boolean | Au moins un achat | - |
| abandoned | boolean | Panier sans achat | - |
| abandon_gap_min | int | Seuil d'inactivité qui clôt la session (minutes) | - |
| logic_version | string | Version de la logique métier | - |

## gold.ml_features

Features ML par session + historique client  
Chemin : `s3a://lakehouse/gold/ml_features` · partitions : ['session_date'] · dernière opération : OPTIMIZE (2026-12-20 04:08:28)

| Colonne | Type | Description | Classification |
|---|---|---|---|
| user_session | string | Identifiant de session du navigateur (avec session_start : clé d'une session) | - |
| user_key | string | Client pseudonymisé : SHA-256(sel secret + identifiant) | pseudonyme |
| session_start | timestamp | Premier clic de la session | - |
| session_date | date | Jour de la session (partition) | - |
| marketing_consent | boolean | Accord du client pour être relancé | - |
| n_views | bigint | Produits consultés (clics) | - |
| n_carts | bigint | Ajouts au panier | - |
| n_products | bigint | Produits distincts (estimation) | - |
| n_categories | bigint | Catégories distinctes (estimation) | - |
| n_brands | bigint | Marques distinctes (estimation) | - |
| avg_view_price | double | Prix moyen consulté | - |
| cart_value | double | Valeur du panier en dollars | - |
| duration_s | bigint | Durée de la session en secondes | - |
| start_hour | int | Heure de début (0 à 23) | - |
| day_of_week | int | Jour de la semaine | - |
| cart_ratio | double | Ajouts au panier / (vues + 1) | - |
| views_per_product | double | Vues par produit distinct | - |
| prev_sessions | bigint | Sessions précédentes du client | - |
| prev_conversions | bigint | Sessions précédentes converties | - |
| prev_conv_rate | double | Taux de conversion passé | - |
| prev_carts | bigint | Ajouts au panier passés | - |
| days_since_prev | double | Jours depuis la session précédente (-1 : première visite) | - |
| tenure_days | int | Ancienneté du client en jours | - |
| consent | int | Consentement marketing (0 ou 1) | - |
| main_category | string | Première catégorie consultée dans la session | - |
| city | string | Ville du client | quasi-identifiant |
| label | double | Cible : la session a abouti à un achat | - |

## gold.session_scores

Probabilité d'achat (modèle champion) et cibles de relance  
Chemin : `s3a://lakehouse/gold/session_scores` · partitions : ['session_date'] · dernière opération : OPTIMIZE (2026-12-20 04:08:45)

| Colonne | Type | Description | Classification |
|---|---|---|---|
| user_session | string | Identifiant de session du navigateur (avec session_start : clé d'une session) | - |
| user_key | string | Client pseudonymisé : SHA-256(sel secret + identifiant) | pseudonyme |
| session_start | timestamp | Premier clic de la session | - |
| session_date | date | Jour de la session (partition) | - |
| p_achat | double | Probabilité d'achat prédite par le modèle champion | - |
| label | double | Cible : la session a abouti à un achat | - |
| abandoned | boolean | Panier sans achat | - |
| cart_value | double | Valeur du panier en dollars | - |
| marketing_consent | boolean | Accord du client pour être relancé | - |
| cible_relance | boolean | Panier à relancer : fort potentiel, consentement, pas d'achat | - |
| scored_at | timestamp | Heure de la notation | - |

## gold.live_scores

Scoring temps réel : une ligne par notation d'un panier en cours ou inactif  
Chemin : `s3a://lakehouse/gold/live_scores` · partitions : ['session_date'] · dernière opération : WRITE (2026-12-20 05:35:01)

| Colonne | Type | Description | Classification |
|---|---|---|---|
| user_session | string | Identifiant de session du navigateur (avec session_start : clé d'une session) | - |
| session_start | timestamp | Premier clic de la session | - |
| session_date | date | Jour de la session (partition) | - |
| user_key | string | Client pseudonymisé : SHA-256(sel secret + identifiant) | pseudonyme |
| statut | string | en_cours, inactif ou achat | - |
| event_time_ref | timestamp | - | - |
| n_events | bigint | Nombre de clics | - |
| n_views | bigint | Produits consultés (clics) | - |
| n_carts | bigint | Ajouts au panier | - |
| cart_value | double | Valeur du panier en dollars | - |
| duration_s | bigint | Durée de la session en secondes | - |
| main_category | string | Première catégorie consultée dans la session | - |
| marketing_consent | boolean | Accord du client pour être relancé | - |
| p_achat | double | Probabilité d'achat prédite par le modèle champion | - |
| cible_relance | boolean | Panier à relancer : fort potentiel, consentement, pas d'achat | - |
| model_version | int | Version du modèle dans le registre MLflow | - |
| batch_id | int | - | - |
| scored_at | timestamp | Heure de la notation | - |

## gold.sessions_fin_de_flux

Clés des sessions ajoutées à Gold par la clôture de fin de flux  
Chemin : `s3a://lakehouse/gold/sessions_fin_de_flux` · partitions : - · dernière opération : WRITE (2026-12-20 03:45:44)

| Colonne | Type | Description | Classification |
|---|---|---|---|
| user_session | string | Identifiant de session du navigateur (avec session_start : clé d'une session) | - |
| session_start | timestamp | Premier clic de la session | - |
| session_date | date | Jour de la session (partition) | - |
| closed_at | timestamp | - | - |
| motif | string | - | - |

## gold.cube_sales

Cube OLAP jour x catégorie x marque (Spark SQL GROUP BY CUBE)  
Chemin : `s3a://lakehouse/gold/cube_sales` · partitions : - · dernière opération : WRITE (2026-12-20 04:06:43)

| Colonne | Type | Description | Classification |
|---|---|---|---|
| event_date | date | Jour du clic (partition) | - |
| category | string | - | - |
| brand | string | Marque, en minuscules | - |
| grouping_level | bigint | Niveau d'agrégation du cube (GROUPING_ID) | - |
| events | bigint | - | - |
| views | bigint | - | - |
| carts | bigint | - | - |
| purchases | bigint | - | - |
| revenue | double | Chiffre d'affaires en dollars | - |
| sessions | bigint | - | - |

## gold.kpi_daily

Indicateurs de décision quotidiens (conversion, abandon, CA)  
Chemin : `s3a://lakehouse/gold/kpi_daily` · partitions : - · dernière opération : WRITE (2026-12-20 04:06:50)

| Colonne | Type | Description | Classification |
|---|---|---|---|
| day | date | - | - |
| sessions | bigint | - | - |
| sessions_converties | bigint | - | - |
| taux_conversion | decimal(6,4) | - | - |
| sessions_avec_panier | bigint | - | - |
| sessions_abandonnees | bigint | - | - |
| taux_abandon_panier | double | - | - |
| valeur_paniers_abandonnes | double | - | - |
| chiffre_affaires | double | - | - |
| panier_moyen | double | - | - |
| duree_moyenne_s | double | - | - |

## gold.kpi_hourly

Profil horaire de l'activité  
Chemin : `s3a://lakehouse/gold/kpi_hourly` · partitions : - · dernière opération : WRITE (2026-12-20 04:07:01)

| Colonne | Type | Description | Classification |
|---|---|---|---|
| hour | int | - | - |
| event_type | string | view, cart ou purchase | - |
| events | bigint | - | - |
| revenue | double | Chiffre d'affaires en dollars | - |

## gold.top_products

200 produits au plus fort chiffre d'affaires  
Chemin : `s3a://lakehouse/gold/top_products` · partitions : - · dernière opération : WRITE (2026-12-20 04:07:13)

| Colonne | Type | Description | Classification |
|---|---|---|---|
| product_id | bigint | Produit | - |
| category_code | string | Arborescence de la catégorie | - |
| brand | string | Marque, en minuscules | - |
| ventes | bigint | - | - |
| chiffre_affaires | double | - | - |

## quality.ge_results

Résultats Great Expectations par micro-batch  
Chemin : `s3a://lakehouse/quality/ge_results` · partitions : - · dernière opération : WRITE (2026-12-12 19:38:49)

| Colonne | Type | Description | Classification |
|---|---|---|---|
| run_ts | timestamp | Heure du contrôle | - |
| suite | string | - | - |
| batch_id | bigint | - | - |
| success | boolean | - | - |
| evaluated | int | - | - |
| successful | int | - | - |
| failed | string | Attentes en échec | - |
| row_count | bigint | Lignes contrôlées | - |

## governance.erasure_log

Journal d'audit des effacements RGPD : pseudonyme et nombre de lignes  
Chemin : `s3a://lakehouse/governance/erasure_log` · partitions : - · dernière opération : WRITE (2026-12-20 02:26:56)

| Colonne | Type | Description | Classification |
|---|---|---|---|
| request_id | bigint | - | - |
| user_key | string | Client pseudonymisé : SHA-256(sel secret + identifiant) | pseudonyme |
| processed_at | timestamp | - | - |
| details | string | - | - |
| rows_deleted | bigint | - | - |
