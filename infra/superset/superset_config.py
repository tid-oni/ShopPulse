import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = os.environ["SUPERSET_DB_URI"]
WTF_CSRF_ENABLED = True
WTF_CSRF_EXEMPT_LIST = []
FEATURE_FLAGS = {"DASHBOARD_NATIVE_FILTERS": True}
BABEL_DEFAULT_LOCALE = "fr"
LANGUAGES = {"fr": {"flag": "fr", "name": "Français"}, "en": {"flag": "us", "name": "English"}}
ROW_LIMIT = 50000
# Sécurité : refuse une connexion à SQLite, qui lirait les fichiers du conteneur. L'écriture depuis SQL Lab et l'envoi de
# fichiers sont fermés par les valeurs par défaut de chaque base (allow_dml et allow_file_upload à faux)
PREVENT_UNSAFE_DB_CONNECTIONS = True
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 300}
