echo "=== 启动 Zookeeper ==="
zkServer.sh start

echo "=== 启动 HDFS ==="
start-dfs.sh

echo "=== 启动 YARN ==="
start-yarn.sh

echo "=== 启动 HBase ==="
start-hbase.sh

echo "=== 启动 Kafka ==="
kafka-server-start.sh -daemon $KAFKA_HOME/config/server.properties


echo "=== 检查服务状态 ==="
jps

echo "=== 所有服务启动完成 ==="

echo "=== 启动 app.py ==="
cd /home/ubuntu/flights_analysis_system/visualization
python app.py
