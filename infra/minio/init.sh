#!/bin/sh
# Buckets, politiques et comptes MinIO par composant (idempotent : rejoué à chaque démarrage de la stack).
# Le compte root ne sert qu'ici et à la console. Matrice des droits vérifiée par : docker compose run --rm droits-minio
set -eu

# MinIO répond parfois quelques secondes avant d'accepter les commandes d'administration : réessayer pendant une minute
pret() { mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" && mc admin info local; }
essais=0
until pret > /tmp/etat 2>&1; do
  essais=$((essais + 1))
  [ "$essais" -lt 30 ] || { cat /tmp/etat; exit 1; }
  sleep 2
done
mc mb -p local/lakehouse local/mlflow

compte() {   # compte <nom> <mot de passe>
  [ -n "$2" ] || { echo "mot de passe du compte svc-$1 absent du .env (voir .env.example)"; exit 1; }
  mc admin policy create local "shoppulse-$1" "/init/policies/$1.json" > /dev/null
  mc admin user add local "svc-$1" "$2" > /dev/null
  mc admin policy attach local "shoppulse-$1" --user "svc-$1" > /dev/null 2>&1 || true   # déjà attachée
  mc admin user info local "svc-$1" | grep -q "shoppulse-$1" || { echo "politique non attachée à svc-$1"; exit 1; }
  echo "compte svc-$1 prêt (politique shoppulse-$1)"
}
compte streaming "$MINIO_STREAMING_PASSWORD"
compte batch     "$MINIO_BATCH_PASSWORD"
compte mlflow    "$MINIO_MLFLOW_PASSWORD"
compte bi        "$MINIO_BI_PASSWORD"
compte catalogue "$MINIO_CATALOGUE_PASSWORD"
