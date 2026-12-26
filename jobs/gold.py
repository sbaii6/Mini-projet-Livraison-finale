from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("gold").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

spark.read.format("delta").load("/lake/silver/reviews").createOrReplaceTempView("silver")

# Cube analytique : produit x mois x achat vérifié
cube = spark.sql("""
    SELECT parent_asin, mois, verified, grouping_id() AS niveau,
           COUNT(*) AS nb_avis,
           ROUND(AVG(rating), 2) AS note_moyenne,
           ROUND(AVG(CASE WHEN rating <= 2 THEN 1 ELSE 0 END), 4) AS taux_negatifs
    FROM (SELECT *, date_format(review_ts, 'yyyy-MM') AS mois FROM silver)
    GROUP BY CUBE(parent_asin, mois, verified)
""")

# Alertes : taux d'avis négatifs sur 12 mois nettement supérieur à l'historique
alertes = spark.sql("""
    WITH ref AS (SELECT add_months(MAX(review_ts), -12) AS debut FROM silver),
    p AS (
        SELECT parent_asin,
               COUNT_IF(review_ts >= debut) AS nb_recents,
               AVG(IF(review_ts >= debut, IF(rating <= 2, 1, 0), NULL)) AS taux_recent,
               AVG(IF(review_ts < debut, IF(rating <= 2, 1, 0), NULL)) AS taux_avant
        FROM silver CROSS JOIN ref
        GROUP BY parent_asin)
    SELECT *, taux_recent - taux_avant AS hausse
    FROM p WHERE nb_recents >= 5 AND taux_recent - taux_avant >= 0.2
""")

for name, df in [("cube", cube), ("alertes", alertes)]:
    path = f"/lake/gold/{name}"
    df.write.format("delta").mode("overwrite").save(path)
    print(f"GOLD {name} :", spark.read.format("delta").load(path).count())
spark.stop()
