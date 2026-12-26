import os

from pyspark.sql import SparkSession


def build(spark, bronze, silver, rejects):
    bronze.createOrReplaceTempView("bronze")
    silver.createOrReplaceTempView("silver")
    rejects.createOrReplaceTempView("rejects")
    flux = spark.sql("""
        WITH b AS (SELECT date_trunc('minute', ingestion_ts) AS minute, COUNT(*) AS bronze
                   FROM bronze GROUP BY 1),
             s AS (SELECT date_trunc('minute', ingestion_ts) AS minute, COUNT(*) AS silver,
                          AVG(IF(rating <= 2, 1, 0)) AS taux_negatifs FROM silver GROUP BY 1),
             r AS (SELECT date_trunc('minute', ingestion_ts) AS minute, COUNT(*) AS rejets
                   FROM rejects GROUP BY 1)
        SELECT COALESCE(b.minute, s.minute, r.minute) AS minute,
               COALESCE(b.bronze, 0) AS bronze, COALESCE(s.silver, 0) AS silver,
               COALESCE(r.rejets, 0) AS rejets, COALESCE(s.taux_negatifs, 0.0) AS taux_negatifs
        FROM b FULL OUTER JOIN s ON b.minute = s.minute
               FULL OUTER JOIN r ON COALESCE(b.minute, s.minute) = r.minute
        ORDER BY minute""")
    kpi = spark.sql("""
        SELECT (SELECT COUNT(*) FROM bronze) AS bronze_total,
               (SELECT COUNT(*) FROM silver) AS silver_total,
               (SELECT COUNT(*) FROM rejects) AS rejets_total,
               ROUND((SELECT COUNT(*) FROM rejects) / (SELECT COUNT(*) FROM bronze), 4) AS taux_rejet,
               (SELECT MAX(ingestion_ts) FROM bronze) AS derniere_ingestion""")
    return {"monitoring_flux": flux, "monitoring_kpi": kpi}


if __name__ == "__main__":
    spark = SparkSession.builder.appName("metrics").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    rd = lambda p: spark.read.format("delta").load(p)
    for name, df in build(spark, rd("/lake/bronze/reviews"), rd("/lake/silver/reviews"),
                          rd("/lake/silver/rejects")).items():
        (df.write.format("jdbc")
         .option("url", "jdbc:postgresql://postgres:5432/amazon")
         .option("driver", "org.postgresql.Driver")
         .option("dbtable", name).option("user", "app")
         .option("password", os.environ["PGPASSWORD"])
         .option("truncate", "true").mode("overwrite").save())
        print("METRICS", name, ":", df.count())
    spark.stop()
