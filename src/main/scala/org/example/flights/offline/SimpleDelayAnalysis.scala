package org.example.flights.offline

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * 模块名称：简单航班延误分析 (Simple Delay Analysis)
 * 功能：
 * 1. 延误时长分布 (0-15 / 15-60 / >60)
 * 2. 各机场延误率
 * 3. 各航司延误率
 */
object SimpleDelayAnalysis {
  def main(args: Array[String]): Unit = {
    // 1. 初始化 Spark
    val spark = SparkSession.builder()
      .appName("Simple Flight Delay Analysis")
      .master("local[*]")
      .getOrCreate()

    import spark.implicits._

    // 2. 加载数据
    val dataPath = if (args.length > 0) args(0) else "data/flights_2007.csv"
    println(s"正在加载数据: $dataPath ...")

    val rawDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(dataPath)

    // 3. 数据预处理
    // 过滤掉取消的航班 (Cancelled == 1)
    val flightsDF = rawDF
      .filter($"Cancelled" === 0)
      .select(
        $"UniqueCarrier",
        $"Origin",
        $"Dest",
        $"DepDelay".cast("double"),
        $"ArrDelay".cast("double")
      )
      .na.drop() // 丢弃缺失值

    flightsDF.cache()
    val totalFlights = flightsDF.count()
    println(s"有效航班总数: $totalFlights")

    // ==========================================
    // 分析 1: 延误时长分布
    // ==========================================
    println("\n>>> [分析 1] 延误时长分布 (DepDelay)")
    // 0-15: 轻微/无延误
    // 15-60: 中度延误
    // >60: 严重延误
    val delayDistribution = flightsDF
      .withColumn("DelayLevel",
        when($"DepDelay" <= 15, "0-15 min")
          .when($"DepDelay" <= 60, "15-60 min")
          .otherwise("> 60 min")
      )
      .groupBy("DelayLevel")
      .count()
      .withColumn("Percentage", format_number($"count" / totalFlights * 100, 2))
      .orderBy("DelayLevel")

    delayDistribution.show()

    // ==========================================
    // 分析 2: 各机场延误率 (Top 10 繁忙机场)
    // ==========================================
    println("\n>>> [分析 2] 各机场延误率 (Top 10 繁忙机场)")
    // 定义延误：DepDelay > 15
    val airportStats = flightsDF
      .groupBy("Origin")
      .agg(
        count("*").alias("TotalFlights"),
        sum(when($"DepDelay" > 15, 1).otherwise(0)).alias("DelayedFlights")
      )
      .withColumn("DelayRate", format_number($"DelayedFlights" / $"TotalFlights" * 100, 2))
      .orderBy($"TotalFlights".desc)
      .limit(10)

    airportStats.show()

    // ==========================================
    // 分析 3: 各航司延误率
    // ==========================================
    println("\n>>> [分析 3] 各航司延误率")
    val carrierStats = flightsDF
      .groupBy("UniqueCarrier")
      .agg(
        count("*").alias("TotalFlights"),
        sum(when($"DepDelay" > 15, 1).otherwise(0)).alias("DelayedFlights")
      )
      .withColumn("DelayRate", format_number($"DelayedFlights" / $"TotalFlights" * 100, 2))
      .orderBy($"DelayRate".desc)

    carrierStats.show()

    spark.stop()
  }
}
