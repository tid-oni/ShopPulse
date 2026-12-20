"""Entraînement Spark MLlib + suivi MLflow : probabilité qu'une session aboutisse à un achat.

- découpage temporel : on apprend sur le passé et on évalue sur les jours suivants (pas de fuite)
- classes déséquilibrées : pondération des sessions converties (weightCol)
- recherche d'hyperparamètres du GBT évaluée sur une validation TEMPORELLE : les derniers jours de la
  période d'apprentissage. TrainValidationSplit et CrossValidator tirent la validation au hasard et
  mélangeraient passé et futur : la grille est donc parcourue ici, chaque essai = un run MLflow.
- deux familles comparées : régression logistique (référence) et GBTClassifier ; le champion est choisi sur
  l'AUC-PR de VALIDATION (le jeu de test ne sert qu'au constat final)
- seuil de décision optimisé sur la validation pour une précision cible (ML_TARGET_PRECISION), enregistré
  comme tag « seuil_decision » de la version du modèle (ml/registry.py : scoring batch et temps réel)
- artefacts MLflow : courbe précision-rappel (png + csv), importance des variables (png + json)
"""
import itertools
import json
import os
import tempfile

import mlflow
import mlflow.spark
from mlflow.tracking import MlflowClient
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import functions as F

from ml.features import CATEGORICAL, LABEL, NUMERIC
from ml.registry import ALIAS, MODEL_NAME, THRESHOLD_TAG
from ml.threshold import best_threshold, curve, probas
from spark.common import lake, spark_session

EXPERIMENT = "shoppulse-conversion"
TEST_FRACTION_DAYS = float(os.environ.get("TEST_FRACTION_DAYS", "0.25"))
VAL_FRACTION_DAYS = float(os.environ.get("VAL_FRACTION_DAYS", "0.2"))
TUNING_FRACTION = float(os.environ.get("ML_TUNING_FRACTION", "0.3"))   # échantillon pour la grille
TARGET_PRECISION = float(os.environ.get("ML_TARGET_PRECISION", "0.6"))
GBT_GRID = {"maxDepth": [4, 6, 8], "maxIter": [40, 80]}
RES = "/opt/shoppulse/resultats"


def split_by_days(df, fraction):
    days = [r[0] for r in df.select("session_date").distinct().orderBy("session_date").collect()]
    if len(days) <= 3:  # trop peu de jours : découpage aléatoire
        a, b = df.randomSplit([1 - fraction, fraction], seed=42)
        return a, b, f"aleatoire_{int((1 - fraction) * 100)}_{int(fraction * 100)}"
    cut = days[int(len(days) * (1 - fraction))]
    return df.where(F.col("session_date") < cut), df.where(F.col("session_date") >= cut), f"temporel<{cut}"


def with_weight(df):
    pos = df.where(F.col(LABEL) == 1).count()
    n = df.count()
    w_pos = (n - pos) / max(pos, 1)
    return df.withColumn("weight", F.when(F.col(LABEL) == 1, F.lit(w_pos)).otherwise(F.lit(1.0))), n, pos, w_pos


def preprocessing():
    idx = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in CATEGORICAL]
    ohe = OneHotEncoder(inputCols=[f"{c}_idx" for c in CATEGORICAL], outputCols=[f"{c}_ohe" for c in CATEGORICAL])
    asm = VectorAssembler(inputCols=NUMERIC + [f"{c}_ohe" for c in CATEGORICAL], outputCol="features_raw",
                          handleInvalid="keep")
    return idx + [ohe, asm]


def logistic():
    return [StandardScaler(inputCol="features_raw", outputCol="features"),
            LogisticRegression(labelCol=LABEL, weightCol="weight", maxIter=50, regParam=0.01)]


def gbt(maxDepth=6, maxIter=40, stepSize=0.1):
    return [GBTClassifier(labelCol=LABEL, featuresCol="features_raw", weightCol="weight",
                          maxIter=maxIter, maxDepth=maxDepth, stepSize=stepSize, seed=42)]


def metrics(pred, threshold=0.5):
    ev_roc = BinaryClassificationEvaluator(labelCol=LABEL, metricName="areaUnderROC")
    ev_pr = BinaryClassificationEvaluator(labelCol=LABEL, metricName="areaUnderPR")
    m = {"auc_roc": ev_roc.evaluate(pred), "auc_pr": ev_pr.evaluate(pred)}
    hit = F.col("p") >= threshold
    c = probas(pred).select(
        F.sum((hit & (F.col("y") == 1)).cast("int")).alias("tp"),
        F.sum((hit & (F.col("y") == 0)).cast("int")).alias("fp"),
        F.sum((~hit & (F.col("y") == 1)).cast("int")).alias("fn"),
        F.sum((~hit & (F.col("y") == 0)).cast("int")).alias("tn"),
    ).first()
    tp, fp, fn, tn = (c["tp"] or 0), (c["fp"] or 0), (c["fn"] or 0), (c["tn"] or 0)
    m["precision"] = tp / (tp + fp) if tp + fp else 0.0
    m["recall"] = tp / (tp + fn) if tp + fn else 0.0
    m["f1"] = 2 * m["precision"] * m["recall"] / (m["precision"] + m["recall"]) if m["precision"] + m["recall"] else 0.0
    m["accuracy"] = (tp + tn) / max(tp + tn + fp + fn, 1)
    m.update(tp=tp, fp=fp, fn=fn, tn=tn)
    return m


def importances(model):
    imp = model.stages[-1].featureImportances.toArray().tolist()
    names = NUMERIC + [f"{c}_ohe" for c in CATEGORICAL]
    # les modalités d'une variable catégorielle (one-hot) sont regroupées : len(labels) colonnes chacune
    # (StringIndexer handleInvalid=keep ajoute une modalité, OneHotEncoder dropLast en retire une)
    vals = imp[:len(NUMERIC)]
    cursor = len(NUMERIC)
    for i, _ in enumerate(CATEGORICAL):
        size = len(model.stages[i].labels)
        vals.append(sum(imp[cursor:cursor + size]))
        cursor += size
    if cursor != len(imp):  # garde-fou : tout le bloc catégoriel dans une seule entrée
        vals = imp[:len(NUMERIC)] + [sum(imp[len(NUMERIC):])] + [0.0] * (len(CATEGORICAL) - 1)
    return sorted(zip(names, vals), key=lambda x: -x[1])


PLOT = {"logistic_regression": ("Régression logistique", "#7B8794"), "gbt": ("GBT", "#1B998B")}


def log_plots(curves, chosen, imp):
    """Courbe précision-rappel et importance des variables, en artefacts du run MLflow."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams.update({"font.size": 12, "axes.spines.top": False, "axes.spines.right": False})
    size = (7, 5.2)
    with tempfile.TemporaryDirectory() as d:
        fig, ax = plt.subplots(figsize=size)
        for name, pts in curves.items():
            label, color = PLOT.get(name, (name, None))
            ax.plot([p["rappel"] for p in pts], [p["precision"] for p in pts], label=label, color=color, lw=2.2)
        ax.axhline(TARGET_PRECISION, color="#E8A33D", lw=1, ls="--")
        ax.scatter([chosen["rappel"]], [chosen["precision"]], color="#E8A33D", edgecolor="black", s=70, zorder=5,
                   label=f"seuil retenu : {chosen['seuil']:.2f}".replace(".", ","))
        ax.set(xlabel="Rappel", ylabel="Précision", title="Courbe précision-rappel (période de test)",
               xlim=(0, 1), ylim=(0, 1.02))
        ax.grid(alpha=.3)
        ax.legend(frameon=False, loc="upper right")
        fig.tight_layout()
        fig.savefig(os.path.join(d, "pr_curve.png"), dpi=120)
        with open(os.path.join(d, "pr_curve.csv"), "w") as fh:
            fh.write("modele,seuil,precision,rappel,predits_positifs\n")
            for name, pts in curves.items():
                for p in pts:
                    fh.write(f"{name},{p['seuil']},{p['precision']:.4f},{p['rappel']:.4f},{p['predits_positifs']}\n")
        fig, ax = plt.subplots(figsize=size)
        top = imp[:12][::-1]
        bars = ax.barh([n for n, _ in top], [v for _, v in top], color="#1B998B")
        ax.bar_label(bars, [f"{100 * v:.1f} %".replace(".", ",") for _, v in top], padding=3, fontsize=10)
        ax.set_title("Importance des variables (GBT)")
        ax.set_xlim(0, 1.18 * top[-1][1])
        ax.xaxis.set_visible(False)
        ax.spines["bottom"].set_visible(False)
        fig.tight_layout()
        fig.savefig(os.path.join(d, "feature_importances.png"), dpi=120)
        with open(os.path.join(d, "feature_importances.json"), "w") as fh:
            json.dump(imp, fh, indent=2)
        mlflow.log_artifacts(d)


def main():
    spark = spark_session("shoppulse-train", driver_memory="2g")
    df = spark.read.format("delta").load(lake("gold", "ml_features")).cache()
    train_full, test, split = split_by_days(df, TEST_FRACTION_DAYS)
    train_in, val, split_val = split_by_days(train_full, VAL_FRACTION_DAYS)
    train_full, n, pos, w_pos = with_weight(train_full)
    train_in = with_weight(train_in)[0].cache()
    val = val.cache()
    tuning = train_in.sampleBy(LABEL, {0.0: TUNING_FRACTION, 1.0: TUNING_FRACTION}, seed=42).cache()
    ev_pr = BinaryClassificationEvaluator(labelCol=LABEL, metricName="areaUnderPR")
    mlflow.set_experiment(EXPERIMENT)

    # 1. recherche d'hyperparamètres sur la validation temporelle
    essais = []
    with mlflow.start_run(run_name="recherche_hyperparametres"):
        mlflow.log_params({"split_validation": split_val, "fraction_echantillon": TUNING_FRACTION,
                           "grille_gbt": json.dumps(GBT_GRID)})
        configs = [("logistic_regression", {})] + [
            ("gbt", dict(zip(GBT_GRID, v))) for v in itertools.product(*GBT_GRID.values())]
        for family, params in configs:
            stages = logistic() if family == "logistic_regression" else gbt(**params)
            with mlflow.start_run(run_name=f"{family} {params or ''}".strip(), nested=True):
                model = Pipeline(stages=preprocessing() + stages).fit(tuning)
                auc_pr = ev_pr.evaluate(model.transform(val))
                mlflow.log_params({"model": family, **params})
                mlflow.log_metric("val_auc_pr", auc_pr)
            essais.append({"modele": family, "params": params, "val_auc_pr": round(auc_pr, 4)})
            print("essai", family, params, f"AUC-PR validation {auc_pr:.4f}")
    best_gbt = max((e for e in essais if e["modele"] == "gbt"), key=lambda e: e["val_auc_pr"])

    # 2. modèles finaux réentraînés sur toute la période d'apprentissage, constat sur le test
    finals = {"logistic_regression": ({}, logistic), "gbt": (best_gbt["params"], gbt)}
    results, curves = {}, {}
    for name, (params, make) in finals.items():
        with mlflow.start_run(run_name=name) as run:
            # seuil choisi sur la validation (modèle appris sur train_in), jamais sur le test
            val_model = Pipeline(stages=preprocessing() + make(**params)).fit(train_in)
            val_auc_pr = ev_pr.evaluate(val_model.transform(val))
            chosen = best_threshold(curve(val_model.transform(val)), TARGET_PRECISION)
            model = Pipeline(stages=preprocessing() + make(**params)).fit(train_full)
            pred = model.transform(test).cache()
            m = metrics(pred, 0.5)
            m_opt = metrics(pred, chosen["seuil"])
            curves[name] = curve(pred)
            pred.unpersist()
            mlflow.log_params({"model": name, "split": split, "train_rows": n, "test_rows": test.count(),
                               "positive_rate_train": round(pos / max(n, 1), 4), "positive_weight": round(w_pos, 2),
                               "features": len(NUMERIC) + len(CATEGORICAL), **params,
                               "precision_cible": TARGET_PRECISION, "seuil_decision": chosen["seuil"]})
            mlflow.log_metrics({**{k: float(v) for k, v in m.items()}, "val_auc_pr": val_auc_pr,
                                **{f"seuil_opt_{k}": float(v) for k, v in m_opt.items() if k in
                                   ("precision", "recall", "f1", "tp", "fp")}})
            if name == "gbt":
                imp = importances(model)
                log_plots(curves, {"seuil": chosen["seuil"], "precision": m_opt["precision"],
                                   "rappel": m_opt["recall"]}, imp)
            mlflow.spark.log_model(model, artifact_path="model", registered_model_name=MODEL_NAME)
            results[name] = {"metrics": m, "val_auc_pr": val_auc_pr, "seuil": chosen["seuil"],
                             "metrics_seuil": m_opt, "run_id": run.info.run_id, "params": params}
            print(name, json.dumps({k: round(v, 4) if isinstance(v, float) else v for k, v in m.items()}),
                  f"seuil optimisé {chosen['seuil']} -> précision {m_opt['precision']:.3f} rappel {m_opt['recall']:.3f}")

    best = max(results, key=lambda k: results[k]["val_auc_pr"])
    client = MlflowClient()
    version = next(v.version for v in client.search_model_versions(f"name='{MODEL_NAME}'")
                   if v.run_id == results[best]["run_id"])
    # le seuil avant l'alias : le scoring temps réel ne voit jamais un champion sans seuil
    client.set_model_version_tag(MODEL_NAME, version, THRESHOLD_TAG, str(results[best]["seuil"]))
    client.set_registered_model_alias(MODEL_NAME, ALIAS, version)
    print(f"champion : {best} (version {version}, AUC-PR validation {results[best]['val_auc_pr']:.4f}, "
          f"seuil {results[best]['seuil']})")

    out = {"champion": best, "version": int(version), "split": split, "split_validation": split_val,
           "selection": "AUC-PR de validation", "precision_cible": TARGET_PRECISION,
           "seuil_decision": results[best]["seuil"], "recherche_hyperparametres": essais,
           "gbt_retenu": best_gbt["params"],
           "models": {k: {**v["metrics"], "val_auc_pr": v["val_auc_pr"], "seuil_optimise": v["seuil"],
                          "seuil_optimise_metrics": v["metrics_seuil"]} for k, v in results.items()}}
    os.makedirs(RES, exist_ok=True)
    with open(f"{RES}/ml_metrics.json", "w") as fh:
        json.dump(out, fh, indent=2)
    if "gbt" in results:
        with open(f"{RES}/ml_importances.json", "w") as fh:
            json.dump([[k, round(v, 4)] for k, v in imp], fh, indent=2)   # même format que l'artefact MLflow


if __name__ == "__main__":
    main()
