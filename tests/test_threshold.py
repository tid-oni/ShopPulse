"""Tests du choix du seuil de décision (ml/threshold.py) et de son application (ml/registry.py)."""
import pytest
from pyspark.ml.functions import array_to_vector
from pyspark.sql import functions as F

from ml.registry import decision_threshold
from ml.threshold import best_threshold, curve

# (probabilité prédite, étiquette) : 4 achats, 6 sessions sans achat
SCORES = [(0.95, 1), (0.91, 1), (0.85, 0), (0.75, 1), (0.65, 0), (0.55, 1), (0.45, 0), (0.35, 0), (0.15, 0), (0.05, 0)]


@pytest.fixture(scope="module")
def points(spark):
    df = spark.createDataFrame(SCORES, "p double, label int")
    pred = df.withColumn("probability", array_to_vector(F.array(1 - F.col("p"), F.col("p"))))
    return {p["seuil"]: p for p in curve(pred, bins=10)}


def test_courbe_precision_rappel(points):
    assert len(points) == 10
    assert points[0.0]["precision"] == pytest.approx(0.4) and points[0.0]["rappel"] == 1.0
    assert points[0.7]["precision"] == pytest.approx(3 / 4) and points[0.7]["rappel"] == pytest.approx(3 / 4)
    assert points[0.9]["precision"] == 1.0 and points[0.9]["rappel"] == pytest.approx(0.5)


def test_rappel_decroit_quand_le_seuil_monte(points):
    recalls = [points[s]["rappel"] for s in sorted(points)]
    assert recalls == sorted(recalls, reverse=True)


def test_seuil_le_plus_bas_qui_atteint_la_precision_cible(points):
    # 0,5 -> 4 achats sur 6 prédits (0,67) ; 0,4 -> 4 sur 7 (0,57)
    assert best_threshold(points.values(), 0.6)["seuil"] == 0.5


def test_precision_cible_hors_de_portee():
    pts = [{"seuil": 0.2, "precision": 0.3, "rappel": 0.9, "predits_positifs": 10},
           {"seuil": 0.8, "precision": 0.5, "rappel": 0.1, "predits_positifs": 2},
           {"seuil": 0.9, "precision": 1.0, "rappel": 0.0, "predits_positifs": 0}]   # personne au-dessus de 0,9
    assert best_threshold(pts, 0.9)["seuil"] == 0.8


def test_seuil_du_modele_et_variable_d_environnement(monkeypatch):
    monkeypatch.delenv("RELANCE_THRESHOLD", raising=False)
    assert decision_threshold({"seuil_decision": "0.83"}) == 0.83
    assert decision_threshold({}) == 0.5                 # modèle enregistré avant l'ajout du tag
    monkeypatch.setenv("RELANCE_THRESHOLD", "0.7")
    assert decision_threshold({"seuil_decision": "0.83"}) == 0.7
