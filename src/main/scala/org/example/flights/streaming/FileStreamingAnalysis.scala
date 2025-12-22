package org.example.flights.streaming

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types._

/**
 * 模块名称：文件流式分析 (File-based Streaming Analysis)
 * 功能：模拟实时流处理。监听指定目录下的 CSV 文件，实时统计各航空公司的航班数量。
 * 
 * 运行方式：
 * 1. 启动本程序。
 * 2. 运行脚本将 CSV 文件分批移动到 data/streaming_input/ 目录。
 */
object FileStreamingAnalysis {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("File Streaming Analysis")
      .master("local[*]")
      .getOrCreate()

    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")

    // 定义 Schema (必须指定 Schema 才能读取流式 CSV)
    val flightSchema = new StructType()
      .add("Year", IntegerType)
      .add("Month", IntegerType)
      .add("DayofMonth", IntegerType)
      .add("DayOfWeek", IntegerType)
      .add("DepTime", StringType)
      .add("CRSDepTime", IntegerType)
      .add("ArrTime", StringType)
      .add("CRSArrTime", IntegerType)
      .add("UniqueCarrier", StringType)
      .add("FlightNum", IntegerType)
      .add("TailNum", StringType)
      .add("ActualElapsedTime", DoubleType)
      .add("CRSElapsedTime", DoubleType)
      .add("AirTime", DoubleType)
      .add("ArrDelay", DoubleType)
      .add("DepDelay", DoubleType)
      .add("Origin", StringType)
      .add("Dest", StringType)
      .add("Distance", DoubleType)
      .add("TaxiIn", DoubleType)
      .add("TaxiOut", DoubleType)
      .add("Cancelled", IntegerType)
      .add("CancellationCode", StringType)
      .add("Diverted", IntegerType)
      .add("CarrierDelay", DoubleType)
      .add("WeatherDelay", DoubleType)
      .add("NASDelay", DoubleType)
      .add("SecurityDelay", DoubleType)
      .add("LateAircraftDelay", DoubleType)

    // 1. 读取流 (Read Stream)
    val inputDir = "file:///home/ubuntu/flights-analysis-system-main/data/streaming_input"
    println(s"正在监听目录: $inputDir ...")

    val rawStream = spark.readStream
      .schema(flightSchema)
      .option("header", "true")
      .csv(inputDir)

    // 2. 处理逻辑 (Processing)
    // 实时统计：每批次数据中，各航空公司的航班数和平均延误
    val carrierStats = rawStream
      .filter($"Cancelled" === 0)
      .groupBy("UniqueCarrier")
      .agg(
        count("*").alias("FlightCount"),
        avg("DepDelay").alias("AvgDelay")
      )
      .orderBy(desc("FlightCount"))

    // 3. 输出流 (Write Stream)
    // 输出到控制台
    val query = carrierStats.writeStream
      .outputMode("complete") // 每次输出完整的统计结果
      .format("console")
      .option("truncate", "false")
      .option("checkpointLocation", "file:///tmp/spark-checkpoint") // 强制使用本地文件系统作为检查点
      .trigger(Trigger.ProcessingTime("5 seconds")) // 每5秒触发一次处理
      .start()

    query.awaitTermination()
  }
}
