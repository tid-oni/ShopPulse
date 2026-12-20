"""DAG ShopPulse : orchestration de la chaîne décisionnelle (MLOps).

Le flux temps réel (Kafka -> Bronze -> Silver -> Gold sessions) tourne en continu dans le service
"streaming" (Kappa). Ce DAG orchestre tout ce qui s'appuie dessus :

  fraicheur_flux -> qualite_entree_silver -> effacements_rgpd -> cloture_fin_de_flux -> features
  -> entrainement (MLflow) -> scoring -> cube_et_kpi -> maintenance_delta -> catalogue

cloture_fin_de_flux n'agit que si le flux est inactif depuis 10 minutes (fin de rejeu ; elle attend la fin de ce
délai) : les sessions restées ouvertes dans l'état du streaming sont ajoutées à Gold avec la même règle de sessionisation.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PY = "cd /opt/shoppulse && python -m"

default_args = {
    "owner": "shoppulse",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="shoppulse_decisionnel",
    description="Qualité, ML (MLlib + MLflow), cube Spark SQL, RGPD et gouvernance",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["shoppulse", "kappa", "mlops"],
) as dag:
    fraicheur = BashOperator(task_id="fraicheur_flux", bash_command=f"{PY} spark.jobs.check_freshness")
    qualite = BashOperator(task_id="qualite_entree_silver", bash_command=f"{PY} spark.jobs.quality_gate")
    rgpd = BashOperator(task_id="effacements_rgpd", bash_command=f"{PY} governance.rgpd_erase --pending")
    cloture = BashOperator(task_id="cloture_fin_de_flux", bash_command=f"{PY} spark.jobs.close_open_sessions")
    features = BashOperator(task_id="features", bash_command=f"{PY} ml.features")
    entrainement = BashOperator(task_id="entrainement_mlflow", bash_command=f"{PY} ml.train")
    scoring = BashOperator(task_id="scoring_sessions", bash_command=f"{PY} ml.score")
    cube = BashOperator(task_id="cube_et_kpi", bash_command=f"{PY} spark.jobs.build_cube")
    maintenance = BashOperator(task_id="maintenance_delta", bash_command=f"{PY} governance.maintenance")
    catalogue = BashOperator(task_id="catalogue_metadonnees", bash_command=f"{PY} governance.catalog")

    fraicheur >> qualite >> rgpd >> cloture >> features >> entrainement >> scoring >> cube >> maintenance >> catalogue
