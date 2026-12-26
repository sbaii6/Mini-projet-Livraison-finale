import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat, lit, to_date

spark = SparkSession.builder.appName("export").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

cube = spark.read.format("delta").load("/lake/gold/cube")

# niveau 5 = total par mois, niveau 3 = total par produit
tables = {
    "gold_mensuel": cube.where("niveau = 5").select(
        to_date(concat(col("mois"), lit("-01"))).alias("mois"),
        "nb_avis", "note_moyenne", "taux_negatifs"),
    "gold_produits": cube.where("niveau = 3").select(
        "parent_asin", "nb_avis", "note_moyenne", "taux_negatifs"),
    "gold_alertes": spark.read.format("delta").load("/lake/gold/alertes"),
    "gold_qualite": spark.read.format("delta").load("/lake/quality/results"),
}

for name, df in tables.items():
    (df.write.format("jdbc")
     .option("url", "jdbc:postgresql://postgres:5432/amazon")
     .option("driver", "org.postgresql.Driver")
     .option("dbtable", name)
     .option("user", "app")
     .option("password", os.environ["PGPASSWORD"])
     .option("truncate", "true").mode("overwrite").save())
    print("EXPORT", name, ":", df.count())
spark.stop()
