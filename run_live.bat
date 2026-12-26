@echo off
:boucle
echo === cycle %time% ===
docker compose exec spark /opt/spark/bin/spark-submit --master local[2] --driver-memory 1500m --conf spark.jars.ivy=/ivy --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog --packages io.delta:delta-spark_2.12:3.2.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /app/bronze.py
docker compose exec spark /opt/spark/bin/spark-submit --master local[2] --driver-memory 1500m --conf spark.jars.ivy=/ivy --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog --packages io.delta:delta-spark_2.12:3.2.1 /app/silver.py
docker compose exec spark /opt/spark/bin/spark-submit --master local[2] --driver-memory 1500m --conf spark.jars.ivy=/ivy --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog --packages io.delta:delta-spark_2.12:3.2.1,org.postgresql:postgresql:42.7.4 /app/metrics.py
timeout /t 10 /nobreak >nul
goto boucle
