package org.example.flights.offline

import org.apache.spark.sql.{SparkSession, SaveMode}
import org.apache.spark.sql.functions._
import java.util.Properties

/**
 * 模块名称：航班流量时空分析 (Spatio-Temporal Analysis)
 * 核心算法：Time Bucketing (时间分桶聚合)
 * 输入数据：HDFS (/flights/raw)
 * 输出数据：MySQL (airport_traffic_heatmap, hourly_flight_trend)
 */
object SparkTrafficAnalysis {
  def main(args: Array[String]): Unit = {
    // 1. 初始化 Spark 环境 (Local 模式适配单机内存)
    val spark = SparkSession.builder()
      .appName("Spark Traffic Spatio-Temporal Analysis")
      .master("local[*]") 
      .getOrCreate()

    import spark.implicits._

    println(">>> [Step 1] 读取 HDFS 原始数据...")
    val rawDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("/flights/raw/flights_2007.csv") // 数据源

    // 2. 数据清洗与特征工程
    // 技术点：将 HHMM 格式的时间 (如 1430) 转换为 HH (14) 的时间桶
    val featureDF = rawDF
      .select($"Origin", $"Dest", $"DepTime", $"ArrTime")
      .filter($"DepTime".isNotNull && $"DepTime" =!= "NA") // 过滤无效数据
      .withColumn("DepHour", floor($"DepTime".cast("int") / 100)) // 起飞时间桶
      .withColumn("ArrClean", when($"ArrTime" === "NA", 0).otherwise($"ArrTime".cast("int")))
      .withColumn("ArrHour", floor($"ArrClean" / 100)) // 降落时间桶
      .filter($"DepHour" >= 0 && $"DepHour" <= 23) // 校验时间合法性

    featureDF.cache() // 开启缓存优化，避免重复计算

    // ==========================================
    // 任务 A: 机场时空热力分析 (Spatial-Temporal)
    // ==========================================
    println(">>> [Step 2] 计算机场热力分布 (Spatial Aggregation)...")
    
    // 计算起飞热度 (Origin + Hour)
    val depHeatmap = featureDF
      .groupBy($"Origin".alias("airport_code"), $"DepHour".alias("hour_of_day"))
      .agg(count("*").alias("dep_count"))

    // 计算降落热度 (Dest + Hour)
    val arrHeatmap = featureDF
      .filter($"ArrHour" >= 0 && $"ArrHour" <= 23)
      .groupBy($"Dest".alias("airport_code"), $"ArrHour".alias("hour_of_day"))
      .agg(count("*").alias("arr_count"))

    // 全外连接合并数据 (Full Outer Join)
    val fullHeatmap = depHeatmap
      .join(arrHeatmap, Seq("airport_code", "hour_of_day"), "outer")
      .na.fill(0)
      .withColumn("total_traffic", $"dep_count" + $"arr_count")

    // ==========================================
    // 任务 B: 全网峰谷趋势分析 (Temporal Series)
    // ==========================================
    println(">>> [Step 3] 计算全网时段峰谷 (Temporal Aggregation)...")
    
    val hourlyTrend = featureDF
      .groupBy($"DepHour".alias("hour_of_day"))
      .agg(count("*").alias("total_flights"))
      .orderBy("hour_of_day")

    // ==========================================
    // 3. 结果持久化 (MySQL)
    // ==========================================
    println(">>> [Step 4] 结果写入 MySQL...")
    
    val prop = new Properties()
    prop.put("user", "hadoop")
    prop.put("password", "pkusse2025")
    val jdbcUrl = "jdbc:mysql://node1:3306/flights?useSSL=false&allowPublicKeyRetrieval=true&rewriteBatchedStatements=true"

    // 写入热力表
    fullHeatmap.write
      .mode(SaveMode.Overwrite)
      .jdbc(jdbcUrl, "airport_traffic_heatmap", prop)

    // 写入趋势表
    hourlyTrend.write
      .mode(SaveMode.Overwrite)
      .jdbc(jdbcUrl, "hourly_flight_trend", prop)

    println(">>> ✅ 任务执行成功！")
    spark.stop()
  }
}
