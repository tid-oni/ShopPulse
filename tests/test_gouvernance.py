"""Métadonnées de gouvernance : elles pilotent les deux catalogues et le droit à l'effacement."""
import pytest

from governance.metadonnees import DASHBOARDS, POSTGRES, TABLES, TABLES_A_EFFACER, TOPICS, etiquettes


def test_effacement_couvre_toutes_les_tables_avec_pseudonyme():
    with_key = {t for t, (*_, sensitive) in TABLES.items() if "user_key" in sensitive}
    assert with_key - set(TABLES_A_EFFACER) == {("governance", "erasure_log")}     # garde la trace de la demande
    assert ("gold", "live_scores") in TABLES_A_EFFACER and ("gold", "sessions_v2") in TABLES_A_EFFACER
    assert ("gold", "sessions_fin_de_flux") not in TABLES_A_EFFACER                 # clés de session seulement
    assert len(TABLES_A_EFFACER) == len(set(TABLES_A_EFFACER))


def test_chaque_classification_a_une_etiquette():
    used = [c for m in [*TABLES.values(), *POSTGRES.values()] for c in m[3].values()]
    used += [field[3] for m in TOPICS.values() for field in m[3] if field[3]]
    assert used and all(any(e.startswith("RGPD.") for e in etiquettes(c)) for c in used)
    with pytest.raises(ValueError):
        etiquettes("classification inventée")


def test_lignage_sans_source_inconnue():
    assets = {f"{layer}/{name}" for layer, name in TABLES} | {f"{db}.{table}" for db, table in POSTGRES}
    assets |= {f"kafka:{t}" for t in TOPICS} | {"mlflow:shoppulse_conversion@champion"}
    sources = [s for m in [*TABLES.values(), *POSTGRES.values()] for s in m[2]]
    sources += [m[2] for m in TOPICS.values() if m[2]] + [s for m in DASHBOARDS.values() for s in m[-1]]
    assert set(sources) <= assets
