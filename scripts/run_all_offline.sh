#!/bin/bash
# scripts/run_all_offline.sh
# Run offline analysis tasks in sequence

# Ensure environment variables are set (if running manually)
: "${HADOOP_HOME:=/opt/hadoop}"
: "${HBASE_HOME:=/opt/hbase}"
: "${SPARK_HOME:=/opt/spark}"

# Path to the jar file (Adjust if necessary)
# In Docker, WORKDIR is /app, so target is /app/target
BASE_DIR=$(dirname "$0")/..
JAR_FILE=$(find "$BASE_DIR/target" -name "flights-*-jar-with-dependencies.jar" | head -n 1)

if [ -z "$JAR_FILE" ]; then
    echo "Error: Jar file not found in $BASE_DIR/target"
    exit 1
fi

echo "Using Jar: $JAR_FILE"

echo "=== Step 1: HDFS -> HBase ==="
$SPARK_HOME/bin/spark-submit \
  --class org.example.flights.offline.SparkHdfsToHBase \
  --master yarn \
  --deploy-mode client \
  --driver-memory 1g \
  --executor-memory 1g \
  --executor-cores 1 \
  --num-executors 1 \
  --jars $HBASE_HOME/lib/hbase-client-2.4.13.jar,$HBASE_HOME/lib/hbase-mapreduce-2.4.13.jar \
  "$JAR_FILE" \
  /flights/raw \
  flights

echo "=== Step 2: HBase -> MySQL (Statistics) ==="
$SPARK_HOME/bin/spark-submit \
  --class org.example.flights.offline.SparkHBaseToMySQL \
  --master yarn \
  --deploy-mode client \
  --driver-memory 1g \
  --executor-memory 1g \
  --jars $HBASE_HOME/lib/hbase-client-2.4.13.jar,$HBASE_HOME/lib/hbase-mapreduce-2.4.13.jar \
  "$JAR_FILE"

echo "=== Offline Analysis Completed ==="

