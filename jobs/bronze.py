from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, lit

spark = SparkSession.builder.appName("bronze").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

import os
VERSION = os.environ.get("VERSION", "")
TABLE = f"/lake/bronze/reviews{VERSION}"

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "amazon.public.reviews")
       .option("startingOffsets", "earliest")
       .load())

# Données brutes, telles que reçues, avec source et horodatage d'ingestion
bronze = raw.select(
    col("key").cast("string").alias("key"),
    col("value").cast("string").alias("value"),
    "topic", "partition", "offset",
    col("timestamp").alias("kafka_ts"),
    current_timestamp().alias("ingestion_ts"),
    lit("debezium.postgres.reviews").alias("source"),
)

(bronze.writeStream.format("delta")
 .option("checkpointLocation", f"/lake/checkpoints/bronze_reviews{VERSION}")
 .trigger(availableNow=True)
 .start(TABLE)
 .awaitTermination())

print("LIGNES BRONZE :", spark.read.format("delta").load(TABLE).count())
spark.stop()
