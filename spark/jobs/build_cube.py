"""Cube analytique Spark SQL (couche Gold) + publication vers la base de service (Superset).

Tables Gold produites :
  gold/cube_sales   cube OLAP  jour x catégorie x marque (GROUP BY CUBE) : vues, paniers, achats, CA
  gold/kpi_daily    indicateurs de décision par jour (conversion, abandon, panier moyen...)
  gold/kpi_hourly   profil horaire de l'activité
  gold/top_products les 200 produits au plus fort chiffre d'affaires
Les mêmes tables sont copiées dans PostgreSQL "serving" pour le dashboard Superset.
"""
import os

from spark.common import lake, spark_session

TOP_BRANDS = 40

CUBE_SQL = f"""
WITH top AS (
  SELECT brand FROM silver_events WHERE event_type = 'purchase' AND brand IS NOT NULL
  GROUP BY brand ORDER BY sum(price) DESC LIMIT {TOP_BRANDS}
),
e AS (
  SELECT ev.event_date, coalesce(ev.category_l1, 'inconnue') AS category,
         CASE WHEN top.brand IS NOT NULL THEN ev.brand ELSE 'autres' END AS brand,
         ev.event_type, ev.price, ev.user_session
  FROM silver_events ev LEFT JOIN top ON ev.brand = top.brand
)
SELECT event_date, category, brand,
       grouping_id(event_date, category, brand)                          AS grouping_level,
       count(*)                                                          AS events,
       sum(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END)              AS views,
       sum(CASE WHEN event_type = 'cart' THEN 1 ELSE 0 END)              AS carts,
       sum(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END)          AS purchases,
       round(sum(CASE WHEN event_type = 'purchase' THEN price ELSE 0 END), 2) AS revenue,
       approx_count_distinct(user_session)                               AS sessions
FROM e
GROUP BY CUBE(event_date, category, brand)
"""

KPI_DAILY_SQL = """
SELECT session_date                                              AS day,
       count(*)                                                  AS sessions,
       sum(CASE WHEN converted THEN 1 ELSE 0 END)                AS sessions_converties,
       round(avg(CASE WHEN converted THEN 1.0 ELSE 0.0 END), 4)  AS taux_conversion,
       sum(CASE WHEN n_carts > 0 THEN 1 ELSE 0 END)              AS sessions_avec_panier,
       sum(CASE WHEN abandoned THEN 1 ELSE 0 END)                AS sessions_abandonnees,
       round(sum(CASE WHEN abandoned THEN 1 ELSE 0 END)
             / nullif(sum(CASE WHEN n_carts > 0 THEN 1 ELSE 0 END), 0), 4) AS taux_abandon_panier,
       round(sum(CASE WHEN abandoned THEN cart_value ELSE 0 END), 2)       AS valeur_paniers_abandonnes,
       round(sum(revenue), 2)                                    AS chiffre_affaires,
       round(sum(revenue) / nullif(sum(CASE WHEN converted THEN 1 ELSE 0 END), 0), 2) AS panier_moyen,
       round(avg(duration_s), 1)                                 AS duree_moyenne_s
FROM gold_sessions
GROUP BY session_date
"""

KPI_HOURLY_SQL = """
SELECT hour(event_time) AS hour, event_type, count(*) AS events,
       round(sum(CASE WHEN event_type = 'purchase' THEN price ELSE 0 END), 2) AS revenue
FROM silver_events GROUP BY hour(event_time), event_type
"""

TOP_PRODUCTS_SQL = """
SELECT product_id, first(category_code, true) AS category_code, first(brand, true) AS brand,
       count(*) AS ventes, round(sum(price), 2) AS chiffre_affaires
FROM silver_events WHERE event_type = 'purchase'
GROUP BY product_id ORDER BY chiffre_affaires DESC LIMIT 200
"""


def publish(df, table):
    """Copie une table dans PostgreSQL : TRUNCATE + INSERT, ou table recréée si ses colonnes ont changé."""
    jdbc = {"url": os.environ.get("SERVING_JDBC_URL", "jdbc:postgresql://postgres:5432/serving"), "dbtable": table,
            "user": "postgres", "password": os.environ["POSTGRES_PASSWORD"], "driver": "org.postgresql.Driver"}
    try:
        same = df.sparkSession.read.format("jdbc").options(**jdbc).load().columns == df.columns
    except Exception:  # la table n'existe pas encore
        same = False
    df.write.format("jdbc").mode("overwrite").options(**jdbc).option("truncate", str(same).lower()).save()


def main():
    spark = spark_session("shoppulse-cube", driver_memory="2g", shuffle_partitions=16)
    spark.read.format("delta").load(lake("silver", "events")).createOrReplaceTempView("silver_events")
    spark.read.format("delta").load(lake("gold", "sessions")).createOrReplaceTempView("gold_sessions")

    for name, sql in [("cube_sales", CUBE_SQL), ("kpi_daily", KPI_DAILY_SQL),
                      ("kpi_hourly", KPI_HOURLY_SQL), ("top_products", TOP_PRODUCTS_SQL)]:
        df = spark.sql(sql)
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(lake("gold", name))
        gold = spark.read.format("delta").load(lake("gold", name))
        publish(gold, name)
        print(f"gold/{name} : {gold.count()} lignes -> serving.{name}")

    try:
        scores = spark.read.format("delta").load(lake("gold", "session_scores"))
        scores.createOrReplaceTempView("scores")
        publish(spark.sql("""
            SELECT session_date AS day, count(*) AS sessions_scorees,
                   round(avg(p_achat), 4) AS p_achat_moyenne,
                   sum(CASE WHEN cible_relance THEN 1 ELSE 0 END) AS relances_ciblees,
                   round(sum(CASE WHEN cible_relance THEN cart_value ELSE 0 END), 2) AS valeur_relances
            FROM scores GROUP BY session_date"""), "relances_daily")
        print("serving.relances_daily publié")
    except Exception as exc:  # pas encore de modèle entraîné
        print("scores non disponibles :", exc)


if __name__ == "__main__":
    main()
