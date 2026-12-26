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

# Variables du modèle : une ligne par avis, sans identifiant d'utilisateur.
# La note sert uniquement à créer le label (les notes 3, neutres, sont écartées).
features = spark.sql("""
    SELECT parent_asin, ts,
           CASE WHEN rating <= 2 THEN 1.0D ELSE 0.0D END AS label,
           concat_ws(' ', title, review_text) AS texte,
           log1p(length(concat_ws(' ', title, review_text))) AS longueur,
           COALESCE(CAST(verified AS DOUBLE), 0.0D) AS achat_verifie
    FROM silver
    WHERE rating <= 2 OR rating >= 4
""")

for name, df in [("cube", cube), ("alertes", alertes), ("features", features)]:
    path = f"/lake/gold/{name}"
    df.write.format("delta").mode("overwrite").save(path)
    print(f"GOLD {name} :", spark.read.format("delta").load(path).count())
spark.stop()
