"""Copie l'importance des variables du dernier run GBT (artefact MLflow feature_importances.json)
dans resultats/ml_importances.json, source du rapport.

    python -m ml.export_importances
"""
import json
import tempfile

from mlflow.tracking import MlflowClient

EXPERIMENT = "shoppulse-conversion"


def main():
    c = MlflowClient()
    exp = c.get_experiment_by_name(EXPERIMENT)
    run = c.search_runs([exp.experiment_id], "tags.mlflow.runName = 'gbt'",
                        order_by=["attributes.start_time DESC"], max_results=1)[0]
    with tempfile.TemporaryDirectory() as d:
        with open(c.download_artifacts(run.info.run_id, "feature_importances.json", d)) as fh:
            imp = json.load(fh)
    with open("/opt/shoppulse/resultats/ml_importances.json", "w") as fh:
        json.dump([[k, round(v, 4)] for k, v in imp], fh, indent=2)
    print(f"run {run.info.run_id} : {len(imp)} variables, top 3 = {imp[:3]}")


if __name__ == "__main__":
    main()
