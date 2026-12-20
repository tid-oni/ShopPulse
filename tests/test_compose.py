"""docker-compose.yml : chaque service reçoit ce que son code exige, et aucun ne voit les secrets des autres."""
import re
from pathlib import Path

import pytest
import yaml

RACINE = Path(__file__).resolve().parents[1]
TEXTE = (RACINE / "docker-compose.yml").read_text(encoding="utf-8")
SERVICES = yaml.safe_load(TEXTE)["services"]
EXIGEE = re.compile(r"""os\.environ\[["'](\w+)["']\]""")        # os.environ["X"] : erreur si X manque


def module_lance(service: dict):
    """Module Python du projet lancé par le service (python -m <module>), ou None."""
    args = (service.get("entrypoint") or []) + (service.get("command") or []) if isinstance(
        service.get("command") or [], list) and isinstance(service.get("entrypoint") or [], list) else []
    return args[args.index("-m") + 1] if "-m" in args else None


def variables_exigees(module: str) -> set:
    code = (RACINE / (module.replace(".", "/") + ".py")).read_text(encoding="utf-8")
    noms = set(EXIGEE.findall(code))
    if "spark_session(" in code:          # toute session Spark configure l'accès S3 (spark/common.py)
        noms |= {"S3_ACCESS_KEY", "S3_SECRET_KEY"}
    return noms


LANCES = {nom: m for nom, s in SERVICES.items() if (m := module_lance(s))}


def test_services_python_trouves():
    assert {"prep", "seed", "producer", "streaming", "batch", "thrift", "droits-minio", "om-ingest"} <= set(LANCES)


@pytest.mark.parametrize("nom", sorted(LANCES))
def test_variables_exigees_par_le_code(nom):
    """Sans elles, le service s'arrête sur KeyError : c'est arrivé à prep quand chaque composant a eu son compte MinIO."""
    manquantes = variables_exigees(LANCES[nom]) - set(SERVICES[nom].get("environment") or {})
    assert not manquantes, f"{nom} ({LANCES[nom]}) : {sorted(manquantes)}"


def test_env_masque_partout_ou_le_depot_est_monte():
    for nom, service in SERVICES.items():
        volumes = service.get("volumes") or []
        if any(v.startswith("./:/opt/shoppulse") for v in volumes):
            assert "/dev/null:/opt/shoppulse/.env:ro" in volumes, nom


def test_variables_du_compose_documentees():
    """Chaque variable lue dans .env figure dans .env.example, au besoin en commentaire si elle est facultative."""
    exemple = set(re.findall(r"^#? ?(\w+)=", (RACINE / ".env.example").read_text(encoding="utf-8"), re.M))
    lues = set(re.findall(r"(?<!\$)\$\{(\w+)", TEXTE))
    lues |= {k for s in SERVICES.values() for k, v in (s.get("environment") or {}).items() if v is None}
    assert lues <= exemple, sorted(lues - exemple)
