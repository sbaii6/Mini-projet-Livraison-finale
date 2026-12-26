from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("compare").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
rd = lambda p: spark.read.format("delta").load(p)

v1, v2 = rd("/lake/silver/reviews"), rd("/lake/silver/reviews_v2")
bronze1, bronze2 = rd("/lake/bronze/reviews").count(), rd("/lake/bronze/reviews_v2").count()
print("REJEU Bronze v1 =", bronze1, "| Bronze v2 (relu depuis Kafka) =", bronze2)
print("REJEU Silver v1 =", v1.count(), "| Silver v2 =", v2.count())
print("REJEU rejetés v1 =", rd("/lake/silver/rejects").count(),
      "| rejetés v2 =", rd("/lake/silver/rejects_v2").count())
print("REJEU taux négatifs v1 =", round(v1.selectExpr("avg(IF(rating<=2,1,0))").first()[0], 4),
      "| v2 =", round(v2.selectExpr("avg(IF(rating<=2,1,0))").first()[0], 4))
spark.stop()
