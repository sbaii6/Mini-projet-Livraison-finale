@echo off
docker compose exec spark /opt/spark/bin/spark-submit --master local[2] --driver-memory 1500m --conf spark.jars.ivy=/ivy --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog --packages io.delta:delta-spark_2.12:3.2.1,org.postgresql:postgresql:42.7.4 /app/metrics.py
