# ShopPulse : plateforme décisionnelle e-commerce

Projet *Processus Décisionnel Big Data* (EMSI). Binôme : **Hibatallah BAETOUTY** et **Abdelali SAHIA**.

ShopPulse ingère en continu le parcours des visiteurs d'un site e-commerce, calcule les indicateurs de
vente, prédit quelles sessions vont aboutir à un achat et repère les paniers abandonnés. Les relances
ne visent que les clients qui ont donné leur consentement.

## Livrables

| Livrable | Fichiers |
|---|---|
| Rapport technique (20 pages) | [PDF](livrables/Rapport_ShopPulse.pdf) · [Word](livrables/Rapport_ShopPulse.docx) |
| Support de soutenance (15 diapositives) | [PDF](livrables/Soutenance_ShopPulse.pdf) · [PowerPoint](livrables/Soutenance_ShopPulse.pptx) |
| Fiche de contribution individuelle | [PDF](livrables/Fiche_contribution_ShopPulse.pdf) · [Word](livrables/Fiche_contribution_ShopPulse.docx) |
| Fiche de proposition du sujet | [PDF](Fiche_Proposition_ShopPulse.pdf) |
| Catalogue des données | [docs/catalogue/catalogue.md](docs/catalogue/catalogue.md) |
| Chiffres clés | [tableau de synthèse](#résultats-obtenus) · [JSON](resultats/chiffres_cles.json) |

## Architecture : Kappa, médaillon Delta Lake

![Schéma d'architecture de ShopPulse](docs/architecture.png)

<details>
<summary>Version simplifiée en texte (Mermaid)</summary>

```mermaid
flowchart TB
  subgraph Sources
    SIM[Simulateur du site<br/>rejeu REES46] -->|clics JSON| K[(Kafka<br/>ecom.events)]
    SIM -->|commandes| PG[(PostgreSQL shop<br/>clients, commandes)]
    PG -->|WAL| DBZ[Debezium<br/>Kafka Connect] -->|CDC| K2[(Kafka<br/>shop.public.*)]
  end
  subgraph Lakehouse["Lakehouse Delta Lake sur MinIO (S3)"]
    B[Bronze<br/>brut + horodatage + source]
    S[Silver<br/>typé, dédupliqué, pseudonymisé<br/>+ quarantaine]
    G[Gold<br/>sessions, cube, KPI, features, scores]
  end
  K --> SP[Spark Structured Streaming<br/>pipeline unique] --> B
  K2 --> SP
  B -->|Great Expectations| S --> G
  G --> AF[Airflow DAG<br/>qualité, ML, cube, RGPD]
  AF --> ML[Spark MLlib + MLflow<br/>registre de modèles]
  S --> LV[Scoring temps réel<br/>modèle champion] -->|relances| SV
  ML -.->|alias champion| LV
  G --> TH[Spark Thrift Server<br/>SQL direct sur Delta] --> SS
  G --> SV[(PostgreSQL serving)]
  SV --> SS[Superset<br/>dashboard métier]
  SV --> GF[Grafana<br/>monitoring temps réel]
  K --> KX[kafka-exporter<br/>Prometheus] --> GF
  Lakehouse -.-> OM[OpenMetadata<br/>catalogue, lignage, tags PII]
  K -. rejeu .-> RP[Retraitement Kappa<br/>gold/sessions_v2]
```

</details>

**Pourquoi Kappa ?** Les données sont des événements par nature (clics, CDC). La même logique métier
(sessionisation, conversion, abandon de panier) sert à l'historique et au temps réel : elle n'est écrite
qu'une fois (`spark/transforms.py`). Pour changer cette logique, on **rejoue le journal Kafka**
(démonstration ci-dessous). Limites : la rétention Kafka (30 jours) borne la fenêtre de rejeu et un
rejeu complet coûte du calcul ; la couche Bronze garde le brut en Delta pendant 90 jours (time travel) et
sert de journal de secours.

| Couche | Tables | Contenu |
|---|---|---|
| Bronze | `bronze/events`, `bronze/cdc` | messages Kafka bruts, `ingestion_ts`, `source`, offset |
| Silver | `silver/events`, `silver/events_quarantine`, `silver/customers`, `silver/orders` | typé, dédupliqué (`event_id`), client pseudonymisé, PII masquées, CDC appliqué par MERGE |
| Gold | `gold/sessions`, `gold/cube_sales`, `gold/kpi_daily`, `gold/kpi_hourly`, `gold/top_products`, `gold/ml_features`, `gold/session_scores`, `gold/live_scores` | tables métier pour le SQL, le ML et les dashboards |

## Stack

| Volet | Outil |
|---|---|
| Ingestion | Kafka 4 (KRaft), Debezium 2.7 (Kafka Connect) sur PostgreSQL 16 |
| Lakehouse et qualité | Delta Lake 3.2 sur MinIO (S3), Great Expectations 1.x |
| Traitement | Spark 3.5 (Structured Streaming, Spark SQL, Thrift Server, MLlib) |
| MLOps | Airflow 2.10, MLflow 2.19 (suivi + registre) |
| Restitution | Superset 4.1 (métier), Grafana 13.4 (temps réel), Prometheus + kafka-exporter (bus Kafka) |
| Gouvernance | OpenMetadata 1.13 (catalogue, lignage, tags PII), pseudonymisation, droit à l'effacement, rétention, un compte MinIO par composant |

## Démarrage

Prérequis : Git, Docker (Docker Desktop, ou Docker Engine et son plugin Compose) avec **10 Go de RAM ou plus** (7 Go en
procédant par étapes, voir « Mémoire » plus bas) et environ 30 Go de disque, 40 Go avec OpenMetadata. La plateforme a été
essayée sur des processeurs x86-64 (Intel, AMD) seulement.

- **Windows** : taper les commandes dans Git Bash, pas dans PowerShell, et commencer par `export MSYS_NO_PATHCONV=1`
  (sinon Git Bash réécrit les chemins destinés aux conteneurs).
- **macOS** : le récepteur AirPlay occupe le port 5000, celui de MLflow ; le désactiver dans les réglages.
- **Linux avec Docker Engine** : les conteneurs écrivent dans le dépôt avec l'uid 50000. Après l'étape 1, leur ouvrir les
  dossiers de sortie :

  ```bash
  mkdir -p quality/gx/uncommitted/data_docs/local_site
  chmod -R a+rwX data/prepared resultats docs/catalogue quality/gx
  ```

**1. Dépôt et secrets.** Le script crée `.env`, jamais versionné, avec une valeur aléatoire pour chaque mot de passe.
Un seul exemplaire par ordinateur : un second dossier piloterait les mêmes conteneurs et les mêmes données.

```bash
git clone <adresse du dépôt> shoppulse
cd shoppulse
bash infra/generer_env.sh
```

**2. Données.** Octobre 2019 du jeu REES46 (1,7 Go).

```bash
curl -L -o data/raw/2019-Oct.csv.gz https://data.rees46.com/datasets/marketplace/2019-Oct.csv.gz
```

**3. Infrastructure et image commune** (Airflow, Spark, Delta, Great Expectations, MLflow).

```bash
docker compose up -d postgres minio minio-init kafka connect connect-init
docker compose build streaming
```

**4. Préparation, une seule fois.** Échantillon trié (environ 10 min), puis 3 millions de clients synthétiques (Faker).

```bash
docker compose --profile setup run --rm prep
docker compose --profile setup run --rm seed
```

**5. Flux temps réel et simulateur du site.** Le rejeu du mois dure environ 1 h 30 à 2 000 événements par seconde
(`REPLAY_RATE` dans `.env`). Il se suit dans Grafana et il est terminé quand `docker logs sp-producer` affiche
« rejeu terminé » et que le dashboard « Kafka et Spark Streaming » est revenu à 0 message non lu.

```bash
docker compose --profile viz up -d grafana prometheus kafka-exporter
docker compose up -d streaming
docker compose --profile replay up -d producer
```

**6. MLOps, une fois le rejeu terminé.** Avec moins de 12 Go pour Docker, arrêter d'abord le flux :
`docker compose stop streaming` (voir « Mémoire » plus bas). Dans Airflow, activer le DAG `shoppulse_decisionnel` : cela lance déjà une
exécution, il ne faut pas en déclencher une seconde. Attendre que ses 10 tâches soient vertes (30 à 40 min ; la tâche
`cloture_fin_de_flux` commence par attendre 10 minutes sans nouvelle donnée).

```bash
docker compose --profile ml up -d mlflow airflow
```

**7. Restitution, une fois le DAG terminé.** Création du dashboard Superset, contrôle de ses 15 graphiques, puis compte
`analyste` en lecture seule.

```bash
docker compose --profile viz up -d --build superset thrift datadocs
docker exec sp-superset python /app/pythonpath/provision.py
docker exec -w /app/pythonpath sp-superset python check_charts.py
docker exec sp-superset python /app/pythonpath/roles.py
```

**8. Catalogue OpenMetadata** (facultatif, environ 3 Go de RAM).

```bash
docker compose --profile gov up -d openmetadata
docker compose --profile gov run --rm om-ingest
```

**9. Chiffres clés.** Les jobs lancés à la main passent par le service `batch`. Celui-ci écrit
`resultats/chiffres_cles.json` ; les blocs « rejeu v2 » et « RGPD » y sont repris des fichiers déjà présents dans
`resultats/` tant que ces deux démonstrations n'ont pas été refaites. Pour une ligne « Scoring temps réel » complète,
relancer d'abord le flux s'il a été arrêté à l'étape 6 (`docker compose up -d streaming`), puis attendre un peu plus d'une heure
qu'il ait noté tout le mois : dans le dashboard Grafana « Kafka et Spark Streaming », la requête `live_scoring` ne lit alors plus
aucune ligne.

```bash
docker compose run --rm --no-deps batch python -m spark.jobs.lake_stats
```

Le DAG et ce job réécrivent des fichiers versionnés, `docs/catalogue/` et `resultats/`, avec les mesures de la nouvelle
exécution. Pour retrouver ceux du rapport : `git restore docs/catalogue resultats`.

**Mémoire.** Mesures sur une machine qui donne 15 Go à Docker : flux 4 Go, MinIO 3 Go, Airflow 2 Go au repos, Kafka et
Thrift environ 1 Go chacun. Le flux et le DAG ne tiennent pas ensemble avec moins de 12 Go : arrêter le streaming
(`docker compose stop streaming`) une fois le rejeu terminé, avant de lancer le DAG, puis le relancer
(`docker compose up -d streaming`) pour les démonstrations en direct. Avec 7 Go, mettre aussi
`STREAMING_DRIVER_MEMORY=2g` et `AIRFLOW_DRIVER_MEMORY=1536m` dans `.env`, et arrêter Superset et Airflow pendant le rejeu
Kappa (garder Grafana, qui en montre l'avancement).

**Remise à zéro** complète (les clients sont conservés) ; tout le lakehouse est effacé, il faut ensuite rejouer le mois :
`docker compose stop producer streaming && docker compose run --rm --no-deps batch python -m generator.reset_demo --yes`.
Plus de 30 jours après l'étape 4, Kafka n'a plus les messages des clients : les régénérer avant le rejeu, sinon presque
aucune relance n'est ciblée (`docker compose --profile setup run --rm seed python -m generator.seed_customers --force`).

| Service | URL | Identifiants |
|---|---|---|
| Airflow | http://localhost:8080 | `admin` / `AIRFLOW_ADMIN_PASSWORD` |
| MLflow | http://localhost:5000 | - |
| Superset | http://localhost:8088 | `admin` / `SUPERSET_ADMIN_PASSWORD`, ou `analyste` / `SUPERSET_ANALYST_PASSWORD` (lecture seule) |
| Grafana | http://localhost:3000 | `admin` / `GRAFANA_ADMIN_PASSWORD` |
| OpenMetadata | http://localhost:8585 | `admin@open-metadata.org` / `OPENMETADATA_ADMIN_PASSWORD` |
| Prometheus | http://localhost:9090 | - |
| Data Docs Great Expectations | http://localhost:8090 | - |
| MinIO (console) | http://localhost:9002 (`docker compose up -d minio-console`) | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| Spark SQL (Thrift, JDBC/Hive) | `localhost:10000`, base `gold`, sans authentification, accès local seulement | - |
| Spark UI (streaming) | http://localhost:4040 | - |
| Kafka UI (optionnel) | http://localhost:8085 | `docker compose --profile tools up -d kafka-ui` |

## Démonstrations

**Flux en direct.** Une fois le mois rejoué, le site simulé peut continuer : les mêmes parcours repartent avec des dates de
novembre, sans rien effacer. Ctrl+C arrête l'envoi ; la position est gardée pour la fois suivante.

```bash
docker compose --profile replay run --rm producer python -m generator.replay_events --suite
```

**Rejeu Kappa (changement de logique).** Le seuil d'inactivité qui clôt une session passe de 30 à 15 min :

```bash
docker compose run --rm --no-deps --name sp-replay -e STATE_STORE=memory streaming \
       python -m spark.pipeline --replay v2 --gap 15
```

Le topic `ecom.events` est relu depuis le début avec la nouvelle logique vers `gold/sessions_v2`. L'avancement se suit
dans le dashboard Grafana « Kafka et Spark Streaming ». Quand il ne reste aucun message à lire, arrêter le rejeu dans un
autre terminal, puis comparer le résultat à `gold/sessions` sur la même période :

```bash
docker stop sp-replay
docker compose run --rm --no-deps batch python -m spark.jobs.compare_versions --version v2
```

Pour refaire ce rejeu, supprimer d'abord sa table et son checkpoint, sinon les lots déjà écrits sont ignorés
(exactement-une-fois) :

```bash
docker compose run --rm --no-deps batch python -m spark.jobs.drop_table gold/sessions_v2
docker compose run --rm --no-deps streaming bash -c "rm -rf /checkpoints/replay_sessions_v2"
```

Pour montrer un rejeu en direct sans toucher aux tables, ajouter `--essai` : le journal est relu et les sessions
sont recalculées, mais rien n'est écrit.

**Scoring temps réel des paniers.** Dès qu'un modèle « champion » existe dans MLflow, le streaming note à
chaque micro-batch les sessions récentes qui contiennent un panier (`ml/live_scoring.py`, mêmes règles de
session et mêmes variables que l'entraînement) et publie le résultat dans `serving.paniers_live` :

- panier en cours à fort potentiel : relance **programmée** ;
- 30 minutes sans clic et toujours pas d'achat, client consentant : relance **envoyée** ;
- achat entre-temps : relance **annulée**.

Grafana affiche les relances au fil de l'eau (rangée « Relances temps réel ») et l'historique des notations
reste dans `gold/live_scores`. Au premier démarrage, le scoring rattrape tout Silver avant de suivre le direct.
Le seuil de décision est celui du modèle (tag MLflow `seuil_decision`, choisi à l'entraînement pour une précision
de 60 %) ; un nouveau champion est pris en compte en moins de deux minutes. Réglages, à mettre dans `.env` avant
`docker compose up -d streaming` : `LIVE_SCORING=0` pour couper le scoring, `RELANCE_THRESHOLD` pour forcer un seuil,
`LIVE_MAX_FILES` pour la taille des lots. Pour renoter tout l'historique avec le modèle courant (l'état précédent est
archivé) :

```bash
docker compose stop streaming
docker compose run --rm --no-deps batch python -m spark.jobs.restart_live_scoring
docker compose up -d streaming
```

**Supervision du bus Kafka.** Le dashboard Grafana « Kafka et Spark Streaming (Prometheus) » suit le débit par topic, les
messages que chaque requête Spark n'a pas encore lus, les lignes lues et la durée des micro-batchs, en flux normal comme
pendant un rejeu (métriques du pipeline sur le port 9108, lues par Prometheus).

**Cube en Spark SQL direct.** Le service `thrift` (Spark Thrift Server) expose les tables Delta de la couche Gold
sans les copier ; Superset s'y connecte en `hive://` en plus de PostgreSQL (2 graphiques « Spark SQL »).
Tout client JDBC Hive convient, par exemple depuis le conteneur Superset :

```bash
docker exec sp-superset python -c "from pyhive import hive; c = hive.connect('thrift', 10000, auth='NOSASL').cursor(); \
  c.execute('SELECT category, revenue FROM gold.cube_sales WHERE grouping_level = 5 ORDER BY revenue DESC LIMIT 5'); print(c.fetchall())"
```

**Qualité.** Le simulateur injecte des anomalies (prix négatifs, sessions vides, types inconnus, dates
invalides), écartées dans `silver/events_quarantine` avec leur motif, et des doublons d'envoi, supprimés à
l'entrée de Silver grâce à `event_id`. Chaque micro-batch est validé par Great Expectations (`quality/ge_results`) ; la tâche Airflow
`qualite_entree_silver` publie les Data Docs, servies par nginx sur http://localhost:8090 et liées depuis
Superset et Grafana.

**Fin de flux.** Quand le flux s'arrête, les dernières sessions restent ouvertes : aucun événement plus récent ne
fait avancer le temps, donc le filigrane ne les clôt pas. La tâche Airflow `cloture_fin_de_flux` les recalcule avec
la même règle et les ajoute à `gold/sessions` dès que le flux est inactif depuis 10 minutes ; juste après un rejeu, elle
attend la fin de ce délai. Si le flux reprend, il ne les écrit pas une seconde fois (clés conservées dans
`gold/sessions_fin_de_flux`). À la main, streaming arrêté :
`docker compose run --rm --no-deps batch python -m spark.jobs.close_open_sessions`.

**Modèle et seuil.** `ml/train.py` compare une régression logistique et un GBT. Les hyperparamètres du GBT
(profondeur 4, 6 ou 8 ; 40 ou 80 arbres) sont choisis sur une validation temporelle, et le seuil de décision est le
plus bas qui atteint 60 % de précision sur cette validation. Chaque essai est un run MLflow ; le run final du
GBT porte en artefacts la courbe précision-rappel des deux modèles et l'importance des variables. Réglages, à mettre dans `.env` avant
`docker compose --profile ml up -d airflow` : `ML_TUNING_FRACTION` (part des sessions utilisée pour la grille) et
`ML_TARGET_PRECISION`.

**Droit à l'effacement (RGPD).** Choisir un client qui a des commandes, puis audit, effacement et nouvel audit :

```bash
docker exec sp-postgres psql -U postgres -d shop -c "SELECT customer_id, count(*) FROM orders GROUP BY 1 ORDER BY 2 DESC LIMIT 5"
docker compose run --rm --no-deps batch python -m governance.rgpd_audit --customer-id <id>
docker compose run --rm --no-deps batch python -m governance.rgpd_erase --customer-id <id>
docker compose run --rm --no-deps batch python -m governance.rgpd_audit --customer-id <id>
```

Suppression dans PostgreSQL (propagée par CDC), dans toutes les tables Delta, puis `VACUUM` des anciennes
versions. Pendant que le simulateur envoie des clics, le flux écrit dans les mêmes tables toutes les 15 secondes et Delta peut refuser
un DELETE : l'effacement réessaie alors, jusqu'à 10 fois. Pour une démonstration, arrêter d'abord le simulateur et attendre
qu'il ne reste aucun message à lire dans Grafana. Un journal d'audit (`governance/erasure_log`) garde le numéro de la demande, sa date, le
pseudonyme et le nombre de lignes. Deux limites : la demande reste dans `shop.erasure_requests` avec l'identifiant du client
(preuve de la demande, lue par le simulateur pour ne plus rien envoyer pour ce client) ; les messages restent dans Kafka jusqu'à la fin de leur rétention (30 jours). Un rejeu Kappa lancé dans ce délai
recrée les sessions du client dans `gold/sessions_v2` ; relancer alors l'effacement, qui purge aussi cette table.
Avec `--etape avant`, puis `--etape apres`, l'audit remplace aussi la preuve de `resultats/rgpd_demo.json`.

## Résultats obtenus

Source unique des chiffres : `resultats/chiffres_cles.json` (+ `ml_metrics.json`, `rejeu_v2.json`,
`rgpd_demo.json`, `quality_last_run.json`). Après une nouvelle exécution : `lake_stats`, puis
`python livrables/build/maj_docs.py` (Python 3 sur l'ordinateur, `python3` sous Linux et macOS) met à jour ce tableau.

<!-- chiffres:debut -->
| Indicateur | Valeur |
|---|---|
| Dataset | oct. 2019 : 42 448 764 événements, 3 022 290 utilisateurs, 166 794 produits ; échantillon 1/4 : 10 605 862 événements, 755 002 utilisateurs |
| Bronze / Silver | 10 616 589 messages reçus (10 616 573 après effacement RGPD) / 10 593 105 événements conformes, 0 doublon, 5 276 en quarantaine (4 motifs) |
| Qualité | 361/361 micro-batchs Great Expectations conformes ; checkpoint Airflow 8/8 |
| Gold | 2 356 691 sessions ; conversion 6,70 % ; abandon panier 49,27 % ; valeur abandonnée 33,47 M$ |
| Chiffre d'affaires | Gold 57,320 M$ ; Silver 57,320 M$ ; écart 0 $ |
| ML | GBT champion : AUC-ROC 0,962, AUC-PR 0,731, rappel 0,907, précision 0,338 (seuil 0,5) ; régression logistique : 0,901 / 0,470 ; split temporel < 24/10 |
| Seuil optimisé | 0,85 (précision visée 60 %) : précision 0,626, rappel 0,698, F1 0,660 |
| Relances (batch) | 25 352 paniers abandonnés ciblés, clients consentants uniquement, 13,42 M$ de paniers |
| Scoring temps réel | 143 720 sessions avec panier notées ; 25 357 relances (13,42 M$) ; 632 annulées par un achat |
| Clôture de fin de flux | 393 sessions ouvertes ajoutées à Gold, écart de CA 8 195 $ -> 0 $ |
| Rejeu Kappa v2 (15 min) | 2 390 054 sessions (1,4 % de plus), durée moyenne 207,8 s (contre 228,7 s) |
| RGPD | client 493690536 : 59 lignes dans 13 emplacements contrôlés avant, 0 après |
<!-- chiffres:fin -->

Le rapport, les diapositives et la fiche de contribution lisent ces mêmes fichiers. Pour les régénérer (Node.js ; Word et
PowerPoint sous Windows pour les PDF) :

```bash
cd livrables/build && npm ci && cd ../..
node livrables/build/rapport.js
node livrables/build/slides.js
node livrables/build/fiche_contribution.js
powershell -ExecutionPolicy Bypass -File livrables/build/exporter_pdf.ps1
```

## Gouvernance et RGPD

- **Pseudonymisation** : `user_id` remplacé dès Silver par `user_key` = SHA-256(sel secret + id).
- **Minimisation** : nom et prénom supprimés en Silver, email et téléphone masqués, Gold sans nom,
  email ni téléphone : agrégats, pseudonymes et, pour le modèle, la ville.
- **Consentement** : la relance n'est proposée que si `marketing_consent = true`.
- **Effacement** : `governance/rgpd_erase.py` (CLI + tâche Airflow sur `shop.erasure_requests`).
- **Conservation** : Bronze 90 jours, quarantaine 30 jours (`governance/maintenance.py` ; les anciens fichiers partent avec le
  `VACUUM`, 7 jours plus tard), Kafka 30 jours (topic des clics : réglé à sa création par `spark/pipeline.py` ou
  `generator/replay_events.py` ; topics CDC : `docker-compose.yml`).
- **Secrets** : dans `.env` (non versionné) ; chaque conteneur ne reçoit que les siens et ne peut pas lire ce fichier.
- **PostgreSQL** : compte `debezium` limité à la réplication de 2 tables, compte `bi_reader` en lecture seule sur
  `serving` pour Superset et Grafana (aucun accès à la base opérationnelle).
- **MinIO** : un compte par composant, avec une politique limitée à ses couches (`infra/minio/policies/`) ; le compte
  root est réservé à l'administration (`minio-init` et la console). `docker compose run --rm droits-minio` essaie chaque compte sur chaque zone :

  | Compte | Utilisé par | Droits |
  |---|---|---|
  | `svc-streaming` | pipeline Spark | lecture et écriture Bronze, Silver, sessions et scores Gold, qualité |
  | `svc-batch` | Airflow, service `batch` | lecture et écriture sur tout le lakehouse |
  | `svc-mlflow` | MLflow | bucket `mlflow` seulement |
  | `svc-bi` | Spark Thrift Server | lecture seule de la couche Gold |
  | `svc-catalogue` | OpenMetadata | journaux Delta (schémas, volumes), aucune donnée |

- **Superset** : le rôle `ShopPulse_Lecteur` (compte `analyste`) consulte le dashboard sans rien modifier et sans
  SQL libre ; contrôle : `docker exec -w /app/pythonpath sp-superset python check_charts.py --analyste`.
- **Catalogue** : OpenMetadata décrit les topics Kafka, les bases PostgreSQL, les tables Delta, le modèle, les
  pipelines et les dashboards, avec une personne responsable par volet, le lignage de bout en bout et les colonnes
  personnelles étiquetées (`infra/openmetadata/ingest.py`). Sur une petite machine, `governance/catalog.py` produit
  le catalogue de secours : `docs/catalogue/` et la table `serving.data_catalog`. Les deux lisent les mêmes
  définitions, `governance/metadonnees.py`.

## Tests et intégration continue

`tests/` couvre les règles partagées par le flux et le rejeu (rejets, déduplication, sessionisation, fin de flux), les
décisions du scoring temps réel, le choix du seuil, la reprise du simulateur, la liste des tables couvertes par le droit
à l'effacement et `docker-compose.yml` (chaque service reçoit ce que son code exige, aucun ne voit `.env`). Les jeux de
données sont construits à la main ; ni Kafka, ni MinIO, ni MLflow ne sont nécessaires.

```bash
docker compose run --rm --no-deps -e PSEUDO_SALT=sel-de-test batch \
       bash -c "pip install -q pytest==8.3.4 ruff==0.8.4 && ruff check --no-cache . && pytest -p no:cacheprovider"
```

GitHub Actions lance `ruff` puis `pytest` à chaque envoi sur `main` et à chaque pull request (`.github/workflows/ci.yml`).

## Arborescence

```
docker-compose.yml   toute la plateforme, par profils (setup, replay, ml, viz, gov, batch, tools)
.env.example         secrets et réglages à renseigner ; infra/generer_env.sh en tire le fichier .env
data/                jeu de données téléchargé (raw/) puis préparé (prepared/) ; seuls les dossiers vides sont versionnés
airflow/dags/        DAG shoppulse_decisionnel
docker/runtime/      image unique (Airflow + Spark + Delta + GX + MLflow)
docker/superset/     Superset + pilotes PostgreSQL et Hive
generator/           préparation du dataset, clients synthétiques, simulateur du site
spark/               pipeline Kappa (pipeline.py, transforms.py) et jobs batch (cube, qualité...)
quality/             attentes Great Expectations
ml/                  features, entraînement MLlib + MLflow, scoring batch et temps réel
governance/          RGPD, maintenance, catalogue
infra/               init PostgreSQL, connecteur Debezium, comptes MinIO, Superset, Grafana, Prometheus, nginx, OpenMetadata
tests/               tests unitaires (pytest) ; .github/workflows/ : intégration continue
docs/                architecture, catalogue généré, captures d'écran
resultats/           chiffres clés produits par les jobs (source unique pour rapport et slides)
resultats/historique/  mesures des exécutions précédentes, non citées dans le rapport
livrables/           rapport, support de soutenance, fiche de contribution et leurs scripts (build/)
```

## Répartition

Construction en binôme sur l'ensemble de la chaîne, avec une personne responsable par volet :

- **Hibatallah BAETOUTY** : ingestion (Kafka, Debezium), lakehouse Bronze/Silver/Gold, qualité Great
  Expectations, Superset et Grafana.
- **Abdelali SAHIA** : cube Spark SQL, features et modèle MLlib, Airflow et MLflow, gouvernance et RGPD.

## Source des données

[eCommerce behavior data from multi category store](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store)
(octobre 2019), fourni par [REES46](https://rees46.com/) et publié sur Kaggle. Les droits restent à ses auteurs ; l'usage
est gratuit à condition de citer la source. Les clients du projet (noms, emails, téléphones) sont entièrement synthétiques.
