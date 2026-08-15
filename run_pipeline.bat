@echo off
echo ==========================================
echo   Live Traffic Analytics Pipeline Setup
echo ==========================================
echo.

echo [1/6] Starting Infrastructure...
docker-compose up -d

echo [2/6] Starting Kafka Producer (Background)...
start "Traffic Producer" cmd /c "python producer/traffic_dirty_producer.py"

echo Waiting 5 seconds for Kafka to be ready...
timeout /t 5 >nul

echo [3/6] Running Bronze Layer (This will take exactly 2 minutes)...
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/.ivy --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 /opt/spark-apps/traffic_bronze.py

echo [4/6] Running Silver Layer...
docker exec -e RUN_ONCE=1 spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/.ivy --packages io.delta:delta-spark_2.12:3.2.0 /opt/spark-apps/traffic_silver.py

echo [5/6] Running Gold Layer...
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/.ivy --packages io.delta:delta-spark_2.12:3.2.0 /opt/spark-apps/traffic_gold.py

echo [6/6] Extracting Analytics...
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/.ivy --packages io.delta:delta-spark_2.12:3.2.0 /opt/spark-apps/run_sql_analytics.py

echo.
echo ==========================================
echo   Pipeline complete! Starting Dashboard...
echo ==========================================
echo.

cd dashboard
start "Traffic Dashboard" start-dashboard.bat
