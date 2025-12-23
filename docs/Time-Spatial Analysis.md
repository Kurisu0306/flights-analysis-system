# ✈️ 进阶功能部署手册：航班流量时空分析 (离线版)

## 1. 实验环境要求

在开始部署前，请确保虚拟机（4GB 内存）已安装并配置好以下基础环境：

- **Hadoop (HDFS)**：用于存储原始航班 CSV 数据。
- **Apache Spark**：用于执行核心分布式聚合计算。
- **MySQL 8.0**：用于存储分析后的时空特征结果数据。
- **Maven**：用于 Scala 项目的编译与打包。

------

## 2. 系统准备与服务启动

为了在有限的内存下保证任务运行，我们需要关闭不必要的 YARN 进程，仅保留核心组件。

1. **强杀残留进程**（防止内存溢出）：

   ```bash
   jps | grep -E 'NameNode|DataNode|ResourceManager|NodeManager|HMaster|HRegionServer|QuorumPeerMain' | awk '{print $1}' | xargs -r kill -9
   ```

2. **启动 HDFS 存储服务**：

   ```bash
   start-dfs.sh
   ```

3. **启动 MySQL 数据库服务**：

   ```bash
   sudo systemctl start mysql
   ```

------

## 3. 数据库初始化

在 MySQL 中创建用于存放“流量趋势”和“机场热力”结果的结构表。

> 说明：项目主界面（`visualization/index.html`）已包含“时空分析”Tab，会通过 Flask 后端从 MySQL 读取这两张表并定时刷新。

执行以下命令：

```bash
mysql -u hadoop -ppkusse2025 -e "
USE flights;
-- 创建全网流量趋势表
CREATE TABLE IF NOT EXISTS hourly_flight_trend (
    hour_of_day INT PRIMARY KEY,
    total_flights BIGINT
);
-- 创建机场时空热力表
CREATE TABLE IF NOT EXISTS airport_traffic_heatmap (
    airport_code VARCHAR(10),
    hour_of_day INT,
    dep_count BIGINT DEFAULT 0,
    arr_count BIGINT DEFAULT 0,
    total_traffic BIGINT DEFAULT 0,
    PRIMARY KEY (airport_code, hour_of_day)
);"
```

------

## 4. 关键驱动预装 (Driver Fix)

针对 Spark 无法自动加载 MySQL 驱动的问题，采取“物理预装”方案。这是确保 JDBC 写入成功的核心步骤。

执行以下命令将驱动拷贝至 Spark 系统目录：

```bash
# 拷贝 Maven 仓库中的驱动包到 Spark 运行库
sudo cp ~/.m2/repository/com/mysql/mysql-connector-j/8.0.33/mysql-connector-j-8.0.33.jar /opt/spark/jars/
# 修改权限确保 Spark 进程可读
sudo chmod 644 /opt/spark/jars/mysql-connector-j-8.0.33.jar
```

------

## 5. 代码开发与目录构建

按照 Maven 标准目录结构创建路径并编写 Scala 代码。

1. **创建包路径**：

   ```bash
   mkdir -p /home/ubuntu/flights_analysis_system/src/main/scala/org/example/flights/offline
   cd /home/ubuntu/flights_analysis_system/src/main/scala/org/example/flights/offline
   ```

2. **创建源文件**：

   ```bash
   nano SparkTrafficAnalysis.scala
   ```

3. 编写核心逻辑：

```scala
package org.example.flights.offline

import org.apache.spark.sql.{SparkSession, SaveMode}
import org.apache.spark.sql.functions._
import java.util.Properties

object SparkTrafficAnalysis {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Spark Traffic Spatio-Temporal Analysis")
      .master("local[*]") 
      .getOrCreate()

    import spark.implicits._

    // 读取数据
    val rawDF = spark.read.option("header", "true").option("inferSchema", "true").csv("/flights/raw")

    // 时间分桶 (Time Bucketing)
    val featureDF = rawDF.filter($"DepTime" =!= "NA")
      .withColumn("DepHour", floor($"DepTime".cast("int") / 100))
      .withColumn("ArrHour", floor(when($"ArrTime" === "NA", 0).otherwise($"ArrTime".cast("int")) / 100))
      .filter($"DepHour" >= 0 && $"DepHour" <= 23)

    featureDF.cache()

    // 1. 全网趋势聚合
    val hourlyTrend = featureDF.groupBy($"DepHour".alias("hour_of_day")).agg(count("*").alias("total_flights"))

    // 2. 机场热力聚合
    val depHeatmap = featureDF.groupBy($"Origin".alias("airport_code"), $"DepHour".alias("hour_of_day")).agg(count("*").alias("dep_count"))
    val arrHeatmap = featureDF.groupBy($"Dest".alias("airport_code"), $"ArrHour".alias("hour_of_day")).agg(count("*").alias("arr_count"))
    val fullHeatmap = depHeatmap.join(arrHeatmap, Seq("airport_code", "hour_of_day"), "outer").na.fill(0)
      .withColumn("total_traffic", $"dep_count" + $"arr_count")

    // 3. JDBC 写入
    val prop = new Properties()
    prop.put("user", "hadoop")
    prop.put("password", "pkusse2025")
    val url = "jdbc:mysql://node1:3306/flights?useSSL=false"

    hourlyTrend.write.mode(SaveMode.Overwrite).jdbc(url, "hourly_flight_trend", prop)
    fullHeatmap.write.mode(SaveMode.Overwrite).jdbc(url, "airport_traffic_heatmap", prop)

    spark.stop()
  }
}
```

------

## 6. 项目编译与打包

使用 Maven 将代码打包成可执行的胖 Jar 包。

```bash
cd /home/ubuntu/flights_analysis_system
mvn clean package -DskipTests
```

------

## 7. 任务提交与运行

在单机环境下提交 Spark 任务，利用所有 CPU 核心并行处理。

```bash
# 环境变量定义
JAR_FILE=/home/ubuntu/flights_analysis_system/target/flights-1.0-SNAPSHOT-jar-with-dependencies.jar

# 提交运行
spark-submit \
  --class org.example.flights.offline.SparkTrafficAnalysis \
  --master "local[*]" \
  --driver-memory 1g \
  $JAR_FILE
```

------

# 📘 本地验证

本手册适用于团队成员合并 PR 后，在本地环境验证离线分析与可视化功能的完整流程。

## 1. 环境依赖自查

在运行前，请确保本地环境满足以下要求：

- **存储与计算**：Hadoop 3.3.x (HDFS) 与 Spark 3.2.x 或以上版本。
- **数据库**：MySQL 8.0（用于结果持久化）。
- **驱动支持**：需将 `mysql-connector-java-8.0.33.jar` 放置在 `$SPARK_HOME/jars/` 目录下，以支持 JDBC 写入。
- **可视化后端**：Python 3.x，需安装 `flask`, `pymysql`, `flask-cors` 库。

## 2. 数据库初始化

请在本地 MySQL 中执行以下 SQL 脚本以初始化结果表：

SQL

```
USE flights;
-- 1. 全网航班趋势表 (离线分析模块三)
CREATE TABLE IF NOT EXISTS hourly_flight_trend (
    hour_of_day INT PRIMARY KEY,
    total_flights INT,
    update_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
-- 2. 机场流量热力表 (离线分析模块三)
CREATE TABLE IF NOT EXISTS airport_traffic_heatmap (
    airport_code VARCHAR(10),
    hour_of_day INT,
    dep_count INT DEFAULT 0,
    arr_count INT DEFAULT 0,
    total_traffic INT DEFAULT 0,
    PRIMARY KEY (airport_code, hour_of_day)
);
```

## 3. 执行步骤

### 第一步：离线特征计算

使用 Spark 提交时空特征分析任务：

Bash

```
cd flights-analysis-system
mvn clean package -DskipTests
spark-submit --class org.example.flights.offline.SparkTrafficAnalysis \
             --master "local[*]" \
             target/flights-1.0-SNAPSHOT-jar-with-dependencies.jar
```

### 第二步：启动可视化展示

1. **启动后端 API**：

   Bash

   ```
   cd visualization
   python3 app.py
   ```

2. **托管前端大屏**（另开终端）：

   Bash

   ```
   cd visualization
   python3 -m http.server 8080
   ```

3. **浏览器访问**：`http://localhost:8080` 即可查看全网峰谷折线图与机场时空热力图。

