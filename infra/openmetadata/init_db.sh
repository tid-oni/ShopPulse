#!/bin/bash
# Prépare PostgreSQL pour OpenMetadata (idempotent : fonctionne aussi sur un volume déjà initialisé).
# - openmetadata_db : base du catalogue, propriété d'un rôle dédié ;
# - catalog_reader  : rôle d'ingestion. Il lit la structure des tables (pg_catalog) de shop et serving,
#   mais n'a aucun droit SELECT : le catalogue ne voit jamais les données clients.
set -euo pipefail
export PGHOST=postgres PGUSER=postgres PGPASSWORD="$POSTGRES_PASSWORD"

psql -v ON_ERROR_STOP=1 -q -d postgres <<'SQL'
\getenv om_pw OPENMETADATA_DB_PASSWORD
\getenv cat_pw CATALOG_READER_PASSWORD
SELECT 'CREATE ROLE openmetadata_user LOGIN'
 WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'openmetadata_user') \gexec
SELECT 'CREATE ROLE catalog_reader LOGIN'
 WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'catalog_reader') \gexec
ALTER ROLE openmetadata_user PASSWORD :'om_pw';
ALTER ROLE catalog_reader PASSWORD :'cat_pw';
SELECT 'CREATE DATABASE openmetadata_db OWNER openmetadata_user'
 WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'openmetadata_db') \gexec
GRANT CONNECT ON DATABASE shop, serving TO catalog_reader;
SQL
echo "base openmetadata_db et rôle catalog_reader prêts"
