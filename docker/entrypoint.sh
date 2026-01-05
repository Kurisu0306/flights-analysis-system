#!/bin/bash
set -e

echo "Starting SSH..."
service ssh start

echo "Starting MySQL..."
service mysql start
# Initialize MySQL Database if not exists
if ! mysql -u root -e "use flights"; then
    echo "Initializing MySQL Database..."
    mysql -u root -e "CREATE DATABASE IF NOT EXISTS flights DEFAULT CHARSET utf8mb4;"
    mysql -u root -e "CREATE USER IF NOT EXISTS 'hadoop'@'%' IDENTIFIED BY 'pkusse2025';"
    mysql -u root -e "GRANT ALL PRIVILEGES ON flights.* TO 'hadoop'@'%';"
    mysql -u root -e "FLUSH PRIVILEGES;"
    # Run init SQL
    if [ -f /app/offline/sql/mysql_tables.sql ]; then
        mysql -u root flights < /app/offline/sql/mysql_tables.sql
    fi
fi

# Configure Hadoop/HBase hostname resolution if needed
# Docker containers might have random hostnames, but we set localhost in configs.
# We ensure localhost resolves to 127.0.0.1 which is standard.

if [ ! -d "/opt/hadoop/data/namenode" ]; then
    echo "Formatting Namenode..."
    $HADOOP_HOME/bin/hdfs namenode -format
fi

echo "Starting HDFS..."
$HADOOP_HOME/sbin/start-dfs.sh

echo "Starting YARN..."
$HADOOP_HOME/sbin/start-yarn.sh

echo "Starting Zookeeper..."
$ZOOKEEPER_HOME/bin/zkServer.sh start

echo "Starting HBase..."
$HBASE_HOME/bin/start-hbase.sh
# Start HBase Thrift
$HBASE_HOME/bin/hbase-daemon.sh start thrift

echo "Starting Kafka..."
$KAFKA_HOME/bin/kafka-server-start.sh -daemon $KAFKA_HOME/config/server.properties

# Create Kafka Topic
echo "Waiting for Kafka to start..."
sleep 10
$KAFKA_HOME/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --replication-factor 1 --partitions 1 --topic flights_stream || true

# Initialize HDFS Data
echo "Checking HDFS Data..."
if ! $HADOOP_HOME/bin/hdfs dfs -test -e /flights/raw/flights_2007.csv; then
    echo "Uploading data to HDFS..."
    $HADOOP_HOME/bin/hdfs dfs -mkdir -p /flights/raw
    # Use the small version for demo/first run to save time/space if full file is large
    # or just upload what is there.
    # Assuming the data is in /app/data
    if [ -f /app/data/flights_2007.csv ]; then
        $HADOOP_HOME/bin/hdfs dfs -put /app/data/flights_2007.csv /flights/raw/
    else
        echo "Warning: /app/data/flights_2007.csv not found."
    fi
fi

# Initialize HBase Tables
echo "Initializing HBase Tables..."
echo "create 'flights', 'info'" | $HBASE_HOME/bin/hbase shell -n || true
echo "create 'stream_metrics', 'd'" | $HBASE_HOME/bin/hbase shell -n || true
echo "create 'stream_top_routes', 'd'" | $HBASE_HOME/bin/hbase shell -n || true
echo "create 'stream_delay_rank', 'd'" | $HBASE_HOME/bin/hbase shell -n || true

# Start Realtime Components
mkdir -p /app/logs
echo "Starting Flume..."
nohup $FLUME_HOME/bin/flume-ng agent \
  --conf $FLUME_HOME/conf \
  --conf-file /app/streaming/conf/flume-kafka.conf \
  --name agent \
  -Dflume.root.logger=INFO,console > /app/logs/flume.log 2>&1 &

echo "Starting Spark Streaming Job..."
BASE_DIR=/app
JAR_FILE=$(find "$BASE_DIR/target" -name "flights-*-jar-with-dependencies.jar" | head -n 1)
nohup $SPARK_HOME/bin/spark-submit \
  --class org.example.flights.streaming.SparkStreamingFlights \
  --master yarn \
  --deploy-mode client \
  --driver-memory 512m \
  --executor-memory 512m \
  --executor-cores 1 \
  --num-executors 1 \
  "$JAR_FILE" > /app/logs/spark-streaming.log 2>&1 &

echo "Starting Data Simulator..."
nohup python3 /app/scripts/generate_stream.py > /app/logs/generate_stream.log 2>&1 &

# Start Web App
echo "Starting Web Visualization..."
cd /app/visualization
export FLIGHTS_JOB_WORKDIR=/app
export FLIGHTS_JOB_LOG_DIR=/app/logs
# Define commands for the web app to trigger
export FLIGHTS_JOB_ALL_CMD='bash /app/scripts/run_all_offline.sh' # User needs to create this or we rely on existing
# Since scripts might not exist exactly as named in the guide's env vars, we leave defaults or assume user runs them manually
# But we can try to run the app.

# Run in foreground to keep container alive
python3 app.py

