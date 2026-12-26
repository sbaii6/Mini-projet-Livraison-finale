"""Logique métier unique, partagée par le flux normal et par le rejeu Kappa."""
import os

from pyspark.sql.functions import coalesce, col, from_json, length, lit, trim

# VERSION vide = pipeline normal ; "_v2" = rejeu avec une nouvelle règle
VERSION = os.environ.get("VERSION", "")
MIN_TEXT_LEN = int(os.environ.get("MIN_TEXT_LEN", "1"))

MESSAGE = ("op STRING, after STRUCT<user_id: STRING, asin: STRING, parent_asin: STRING, "
           "rating: DOUBLE, title: STRING, review_text: STRING, verified: BOOLEAN, "
           "helpful_vote: INT, ts: BIGINT>")


def path(couche, nom):
    return f"/lake/{couche}/{nom}{VERSION}"


def parse(df):
    return (df.select(from_json("value", MESSAGE).alias("m"), "ingestion_ts", "source")
            .where("m.op IN ('c', 'r', 'u')")
            .select("m.after.*", "ingestion_ts", "source")
            .withColumn("review_ts", (col("ts") / 1000).cast("timestamp")))


def valid():
    return coalesce(
        col("user_id").isNotNull() & col("parent_asin").isNotNull()
        & col("rating").between(1, 5) & col("review_ts").isNotNull()
        & (length(trim(col("review_text"))) >= MIN_TEXT_LEN), lit(False))
