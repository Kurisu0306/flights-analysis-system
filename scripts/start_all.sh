echo "=== 启动 Zookeeper ==="
zkServer.sh start

echo "=== 启动 HDFS ==="
start-dfs.sh

echo "=== 启动 YARN ==="
start-yarn.sh

echo "=== 启动 HBase ==="
start-hbase.sh

echo "=== 启动 HBase Thrift ==="
hbase-daemon.sh start thrift

echo "=== 启动 Kafka ==="
kafka-server-start.sh -daemon $KAFKA_HOME/config/server.properties

echo "=== 检查服务状态 ==="
jps


# 创建日志目录
mkdir -p /home/ubuntu/flights_analysis_system/logs

echo "=== 启动flume ==="
nohup flume-ng agent \
  --conf $FLUME_HOME/conf \
  --conf-file $FLUME_HOME/conf/flume-kafka.conf \
  --name agent \
  -Dflume.root.logger=INFO,console > /home/ubuntu/flights_analysis_system/logs/flume.log 2>&1 &

echo "=== 启动spark streaming ==="
cd /home/ubuntu/flights_analysis_system
nohup spark-submit \
  --class org.example.flights.streaming.SparkStreamingFlights \
  --master yarn \
  --deploy-mode cluster \
  --driver-memory 512m \
  --executor-memory 512m \
  /home/ubuntu/flights_analysis_system/target/flights-1.0-SNAPSHOT-jar-with-dependencies.jar > /home/ubuntu/flights_analysis_system/logs/spark-streaming.log 2>&1 &

echo "=== 启动模拟数据流 ==="
nohup python3 /home/ubuntu/flights_analysis_system/scripts/generate_stream.py > /home/ubuntu/flights_analysis_system/logs/generate_stream.log 2>&1 &

echo "=== 所有服务启动完成 ==="

echo "=== 启动可视化 Web (app.py) ==="
cd /home/ubuntu/flights_analysis_system/visualization
nohup python3 app.py > /home/ubuntu/flights_analysis_system/logs/app.log 2>&1 &

echo "所有实时链路组件已在后台启动。日志请查看 /home/ubuntu/flights_analysis_system/logs 目录。"
