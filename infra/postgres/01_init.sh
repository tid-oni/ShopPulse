#!/bin/bash
# Initialisation PostgreSQL : bases de service + base métier "shop" (source CDC).
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" <<-EOSQL
  CREATE DATABASE shop;
  CREATE DATABASE airflow;
  CREATE DATABASE mlflow;
  CREATE DATABASE superset;
  CREATE DATABASE serving;
  CREATE ROLE debezium WITH LOGIN REPLICATION PASSWORD '${CDC_DB_PASSWORD}';
  -- Compte BI en lecture seule (Superset, Grafana) : aucun accès à la base opérationnelle "shop"
  CREATE ROLE bi_reader WITH LOGIN PASSWORD '${BI_READER_PASSWORD}';
  REVOKE CONNECT ON DATABASE shop FROM PUBLIC;
EOSQL

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname shop <<-EOSQL
  -- Référentiel clients (données personnelles : nom, email, téléphone)
  CREATE TABLE customers (
    customer_id        BIGINT PRIMARY KEY,          -- = user_id du dataset REES46
    first_name         TEXT NOT NULL,
    last_name          TEXT NOT NULL,
    email              TEXT NOT NULL,
    phone              TEXT,
    city               TEXT,
    marketing_consent  BOOLEAN NOT NULL DEFAULT FALSE,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
  );

  -- Commandes créées par le site à chaque événement "purchase"
  CREATE TABLE orders (
    order_id      BIGSERIAL PRIMARY KEY,
    customer_id   BIGINT NOT NULL,
    user_session  TEXT,
    product_id    BIGINT NOT NULL,
    price         NUMERIC(10,2) NOT NULL,
    status        TEXT NOT NULL DEFAULT 'paid',   -- paid | shipped | delivered | cancelled
    event_time    TIMESTAMPTZ NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
  );
  CREATE INDEX orders_customer_idx ON orders (customer_id);

  -- Demandes d'exercice du droit à l'effacement (RGPD art. 17), hors périmètre CDC
  CREATE TABLE erasure_requests (
    request_id    BIGSERIAL PRIMARY KEY,
    customer_id   BIGINT NOT NULL,
    requested_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    status        TEXT NOT NULL DEFAULT 'pending',   -- pending | done
    processed_at  TIMESTAMPTZ
  );

  GRANT CONNECT ON DATABASE shop TO debezium;
  GRANT USAGE ON SCHEMA public TO debezium;
  GRANT SELECT ON customers, orders TO debezium;
  CREATE PUBLICATION dbz_publication FOR TABLE customers, orders;
EOSQL

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname serving <<-EOSQL
  -- Tables de service temps réel lues par Grafana (alimentées par le streaming Spark)
  CREATE TABLE kpi_minute (
    minute            TIMESTAMPTZ PRIMARY KEY,
    events            BIGINT,
    views             BIGINT,
    carts             BIGINT,
    purchases         BIGINT,
    revenue           DOUBLE PRECISION,
    max_latency_s     DOUBLE PRECISION,     -- délai max Kafka -> Silver dans la minute
    updated_at        TIMESTAMPTZ DEFAULT now()
  );
  CREATE TABLE sessions_minute (
    minute            TIMESTAMPTZ PRIMARY KEY,
    sessions_closed   BIGINT,
    converted         BIGINT,
    abandoned         BIGINT,
    abandoned_value   DOUBLE PRECISION,
    updated_at        TIMESTAMPTZ DEFAULT now()
  );
  -- Scoring temps réel des paniers (modèle champion), une ligne par session avec panier
  CREATE TABLE paniers_live (
    user_session      TEXT,
    session_start     TIMESTAMPTZ,
    user_key          TEXT,                 -- pseudonyme, jamais l'identifiant client
    statut            TEXT,                 -- en_cours | inactif | achat
    p_achat           DOUBLE PRECISION,
    cart_value        DOUBLE PRECISION,
    n_carts           INT,
    n_views           INT,
    main_category     TEXT,
    marketing_consent BOOLEAN,
    cible_relance     BOOLEAN,
    model_version     INT,
    event_time        TIMESTAMPTZ,          -- heure d'événement à laquelle la session a été notée
    first_scored_at   TIMESTAMPTZ,
    last_scored_at    TIMESTAMPTZ,
    programmee_at     TIMESTAMPTZ,          -- panier en cours à fort potentiel
    relance_at        TIMESTAMPTZ,          -- 30 min sans clic : relance envoyée
    annulee_at        TIMESTAMPTZ,          -- achat après programmation : relance annulée
    PRIMARY KEY (user_session, session_start)
  );
  GRANT USAGE ON SCHEMA public TO bi_reader;
  GRANT SELECT ON ALL TABLES IN SCHEMA public TO bi_reader;
  ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA public GRANT SELECT ON TABLES TO bi_reader;
EOSQL
