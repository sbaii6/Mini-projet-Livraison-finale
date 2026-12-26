from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp

import transform as t
from quality import validate

spark = SparkSession.builder.appName("silver").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

BRONZE = t.path("bronze", "reviews")
SILVER = t.path("silver", "reviews")
REJECTS = t.path("silver", "rejects")
QUALITY = t.path("quality", "results")


def process(batch, batch_id):
    s = batch.sparkSession
    data = t.parse(batch).persist()

    results = validate(data, t.MIN_TEXT_LEN)
    (s.createDataFrame(results, "controle STRING, succes BOOLEAN, nb_anomalies INT")
     .withColumn("execution_ts", current_timestamp())
     .write.format("delta").mode("append").save(QUALITY))
    for r in results:
        print("CONTROLE :", r)

    data.where(~t.valid()).write.format("delta").mode("append").save(REJECTS)

    (data.where(t.valid())
     .dropDuplicates(["user_id", "parent_asin", "ts"])
     .createOrReplaceTempView("nouveaux"))
    s.sql(f"""MERGE INTO delta.`{SILVER}` t USING nouveaux n
              ON t.user_id = n.user_id AND t.parent_asin = n.parent_asin AND t.ts = n.ts
              WHEN NOT MATCHED THEN INSERT *""")
    data.unpersist()


empty = spark.createDataFrame([], "value STRING, ingestion_ts TIMESTAMP, source STRING")
t.parse(empty).write.format("delta").mode("ignore").save(SILVER)

(spark.readStream.format("delta").load(BRONZE)
 .writeStream.foreachBatch(process)
 .option("checkpointLocation", f"/lake/checkpoints/silver_reviews{t.VERSION}")
 .trigger(availableNow=True)
 .start()
 .awaitTermination())

print("LIGNES SILVER", t.VERSION or "v1", ":", spark.read.format("delta").load(SILVER).count())
spark.stop()
