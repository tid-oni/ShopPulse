"""Modèle champion du registre MLflow et seuil de décision associé.

Partagé par le scoring batch (ml/score.py) et le scoring temps réel (ml/live_scoring.py) : les deux notent
avec la même version et le même seuil. Le seuil est choisi à l'entraînement pour une précision cible
(ml/threshold.py) et enregistré comme tag « seuil_decision » de la version du modèle.
MLflow est importé à l'appel : les tests unitaires n'en ont pas besoin.
"""
import os

MODEL_NAME = "shoppulse_conversion"
ALIAS = "champion"
THRESHOLD_TAG = "seuil_decision"


def decision_threshold(tags: dict) -> float:
    """RELANCE_THRESHOLD si la variable est définie, sinon le seuil du modèle, sinon 0,5 (modèle sans tag)."""
    return float(os.environ.get("RELANCE_THRESHOLD") or tags.get(THRESHOLD_TAG, 0.5))


def champion() -> tuple[int, float]:
    """(version, seuil de décision) du modèle portant l'alias « champion »."""
    from mlflow.tracking import MlflowClient
    mv = MlflowClient().get_model_version_by_alias(MODEL_NAME, ALIAS)
    return int(mv.version), decision_threshold(mv.tags)


def load(version: int):
    import mlflow.spark
    return mlflow.spark.load_model(f"models:/{MODEL_NAME}/{version}")
