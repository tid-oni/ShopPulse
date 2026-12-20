"""Choix du seuil de décision à partir de la courbe précision-rappel (fonctions sans MLflow, testées en CI)."""
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from ml.features import LABEL


def probas(pred):
    return pred.select(vector_to_array("probability")[1].alias("p"), F.col(LABEL).alias("y"))


def curve(pred, bins=100):
    """Précision et rappel pour chaque seuil k/bins, en une seule agrégation (cumuls côté driver)."""
    rows = (probas(pred).withColumn("b", F.least(F.floor(F.col("p") * bins), F.lit(bins - 1)).cast("int"))
            .groupBy("b").agg(F.sum("y").alias("pos"), F.count(F.lit(1)).alias("n")).collect())
    pos = {r["b"]: r["pos"] for r in rows}
    n = {r["b"]: r["n"] for r in rows}
    total_pos = sum(pos.values())
    out, tp, pp = [], 0.0, 0
    for b in range(bins - 1, -1, -1):          # seuil décroissant : on cumule les tranches au-dessus
        tp += pos.get(b, 0)
        pp += n.get(b, 0)
        out.append({"seuil": round(b / bins, 2), "precision": tp / pp if pp else 1.0,
                    "rappel": tp / total_pos if total_pos else 0.0, "predits_positifs": pp})
    return sorted(out, key=lambda r: r["seuil"])


def best_threshold(points, target):
    """Plus petit seuil (donc meilleur rappel) qui atteint la précision cible ; à défaut, le plus précis."""
    used = [p for p in points if p["predits_positifs"] > 0]
    ok = [p for p in used if p["precision"] >= target]
    return min(ok, key=lambda p: p["seuil"]) if ok else max(used, key=lambda p: p["precision"])
