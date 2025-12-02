jps# 航班数据离线 + 实时大数据实现说明

## 1. 总体架构

```
Flume  ->  HDFS  ->  Spark 批处理  ->  HBase/Hive -> Spark SQL -> MySQL -> SpringBoot + ECharts
Flume  ->  Kafka -> Spark Streaming -> MySQL -> SpringBoot Ajax/WebSocket
```

离线链路负责跑全量统计，实时链路用于分钟级增量刷新（轮询 或 WebSocket）。

## 2. 离线链路

1. **数据采集**  
   - 配置 `offline/conf/flume-hdfs.conf`，以 spooldir 方式监控 `/data/flights`。  
   - 启动命令：  
     ```
     flume-ng agent --conf conf --conf-file offline/conf/flume-hdfs.conf --name a1 -Dflume.root.logger=INFO,console
     ```
2. **落地 HDFS**  
   - 数据落在 `hdfs://node1:8020/flights/raw`。
3. **入仓 HBase/Hive**  
   - 运行 `offline/spark/SparkHdfsToHBase.scala`，把 CSV 写入 HBase `flights` 表，列族 `info`。  
   - Hive 外部表 DDL 见 `offline/sql/hive_external_table.sql`，可以同步访问 HDFS/HBase。
4. **离线指标计算**  
   - 运行 `offline/spark/SparkHBaseToMySQL.scala` 读取 HBase，计算机场数量、热门航线、最长航线、取消率、每日航班等指标，写入 MySQL。  
   - 建表 SQL 在 `offline/sql/mysql_tables.sql`。
5. **可视化**  
   - SpringBoot + MyBatis/JPA + ECharts，查询 MySQL 表加载大屏；原离线流程与老师 PPT 一致。

## 3. 实时链路

1. **实时采集**  
   - `streaming/conf/flume-kafka.conf` 将 `/data/stream/flights.log` 追加内容推送到 Kafka topic `flights_stream`。
2. **流处理**  
   - `streaming/spark/SparkStreamingFlights.scala` 订阅 Kafka，解析航班记录，实时统计热门航线计数、延误预警等，结果 append 到 MySQL 表 `stream_top_routes`, `stream_delay_alert`。  
   - 如果部署在 Spark 3，可改用 Structured Streaming（同样读取 Kafka 表达式）。
3. **在线展示**  
   - **Ajax 轮询**：SpringBoot 定时查询 `stream_top_routes` / `stream_delay_alert` 表，通过 REST API 提供给前端，ECharts 每 N 秒发起请求刷新数据。  
   - **WebSocket**：在 SpringBoot WebSocket 端监听数据库或 Spark Streaming 侧主动调用 HTTP WebHook，把实时航班消息推送到前端，实现真正的推送模式。

## 4. 运行顺序

1. 初始化 HDFS/HBase/Hive/MySQL：执行 `offline/sql` 脚本。  
2. 启动 Flume -> HDFS；导入原始 CSV。  
3. 运行 `SparkHdfsToHBase`，保证 HBase 表有数据。  
4. 运行 `SparkHBaseToMySQL`，生成离线指标。  
5. 启动 SpringBoot + ECharts 前端展示离线结果。  
6. 启动 Kafka 集群与 `flume-kafka.conf`，产生实时流。  
7. 提交 `SparkStreamingFlights` 到 YARN，持续写入 MySQL 实时表。  
8. Ajax 或 WebSocket 页面开始刷新实时结果。

## 5. 说明

- 样例代码均使用 Scala/Spark 语法，可直接 copy 到 IDEA + Maven 项目。  
- 真实环境中需要在 `spark-submit` 时携带 HBase、Kafka、MySQL 驱动。  
- SpringBoot 层可沿用原有 Web 项目，只需增加 REST 接口与 WebSocket Endpoint。  
- 若需要更贴近生产，可以在 Spark Streaming 中将结果写入 Redis，并由 Web 层读取。

