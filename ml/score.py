"""Scoring batch avec le modèle "champion" du registre MLflow.

Produit gold/session_scores : probabilité d'achat par session, et la liste des sessions à relancer
(panier abandonné + probabilité au-dessus du seuil de décision du modèle + consentement marketing).
Les clients sans consentement ne sont jamais ciblés (RGPD).
"""
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from ml import registry
from spark.common import lake, spark_session


def main():
    spark = spark_session("shoppulse-score", driver_memory="2g")
    version, threshold = registry.champion()
    model = registry.load(version)
    print(f"modèle champion version {version}, seuil de décision {threshold}")
    feats = spark.read.format("delta").load(lake("gold", "ml_features"))
    # un même user_session peut contenir plusieurs sessions (coupées par l'inactivité) :
    # la clé d'une session Gold est (user_session, session_start)
    sessions = spark.read.format("delta").load(lake("gold", "sessions")).select(
        "user_session", "session_start", "abandoned")  # cart_value est déjà dans les features
    pred = (model.transform(feats)
            .withColumn("p_achat", vector_to_array("probability")[1])
            .join(sessions, ["user_session", "session_start"], "left")
            .withColumn("cible_relance",
                        F.col("abandoned") & (F.col("p_achat") >= threshold)
                        & F.coalesce(F.col("marketing_consent"), F.lit(False)))
            .select("user_session", "user_key", "session_start", "session_date", "p_achat", "label",
                    "abandoned", "cart_value", "marketing_consent", "cible_relance")
            .withColumn("scored_at", F.current_timestamp()))
    pred.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .partitionBy("session_date").save(lake("gold", "session_scores"))
    s = spark.read.format("delta").load(lake("gold", "session_scores")).agg(
        F.count(F.lit(1)).alias("sessions"), F.sum(F.col("cible_relance").cast("int")).alias("relances"),
        F.sum(F.when(F.col("cible_relance"), F.col("cart_value"))).alias("valeur_relances")).first()
    print(f"sessions scorées {s['sessions']}, relances ciblées {s['relances']}, "
          f"valeur des paniers à relancer {s['valeur_relances'] or 0:,.0f}")


if __name__ == "__main__":
    main()
