#!/usr/bin/env bash
# Crée .env à partir de .env.example, avec une valeur aléatoire à la place de chaque « change-me ».
# Usage, depuis la racine du dépôt (Git Bash sous Windows) : bash infra/generer_env.sh
# N'écrase jamais un .env existant : les bases déjà créées gardent leurs mots de passe d'origine.
set -euo pipefail
cd "$(dirname "$0")/.."
# Un .env vide n'est pas un vrai .env : Docker le crée quand un conteneur démarre avant ce script (voir docker-compose.yml)
[ ! -s .env ] || { echo ".env existe déjà : rien n'est modifié"; exit 1; }
# Un second dossier sur le même ordinateur désigne les mêmes conteneurs et les mêmes volumes : avec de nouveaux mots de passe,
# PostgreSQL refuserait les connexions et les comptes MinIO de la plateforme en place seraient remplacés
volume="${COMPOSE_PROJECT_NAME:-$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' .env.example)}_pg-data"
if docker volume inspect "$volume" > /dev/null 2>&1 &&
   MSYS_NO_PATHCONV=1 docker run --rm --pull never -v "$volume:/pg:ro" postgres:16 test -s /pg/PG_VERSION 2> /dev/null; then
  echo "ShopPulse est déjà installé sur cet ordinateur (volume $volume) : travailler dans son dossier d'origine,"
  echo "ou copier ici son fichier .env pour piloter les mêmes données. Rien n'est créé."
  exit 1
fi
command -v openssl > /dev/null || { echo "openssl est introuvable : remplir .env à la main (voir .env.example)"; exit 1; }

umask 077
while IFS= read -r ligne || [ -n "$ligne" ]; do
  cle=${ligne%%=*}
  case "$ligne" in
    OPENMETADATA_FERNET_KEY=change-me*) echo "$cle=$(openssl rand -base64 32 | tr '+/' '-_')" ;;      # format imposé
    OPENMETADATA_ADMIN_PASSWORD=change-me*) echo "$cle=Om-$(openssl rand -hex 12)" ;;                 # règle d'OpenMetadata
    [A-Z]*=change-me*) echo "$cle=$(openssl rand -hex 16)" ;;
    *) echo "$ligne" ;;
  esac
done < .env.example > .env.tmp
mv -f .env.tmp .env
echo ".env créé : $(grep -c '=change-me' .env.example) valeurs aléatoires"
