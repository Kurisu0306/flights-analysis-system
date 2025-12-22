package org.example.flights.streaming

import org.apache.spark.SparkConf
import org.apache.spark.streaming.{Seconds, StreamingContext}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 *  Spark Streaming 模拟示例 (文件流)
 *  由于环境限制，我们使用文件流 (File Stream) 模拟实时数据。
 *  1. 监控目录 `data/stream_input`
 *  2. 实时统计：当前批次的航班数、延误航班数
 *  3. 结果打印到控制台
 */
object SparkStreamingFlights {

  def main(args: Array[String]): Unit = {
    // 1. 初始化 StreamingContext
    val conf = new SparkConf().setAppName("SparkStreamingFlights").setMaster("local[*]")
    val ssc = new StreamingContext(conf, Seconds(5)) // 每5秒处理一个批次
    val spark = SparkSession.builder().config(conf).getOrCreate()
    import spark.implicits._

    // 2. 监控目录
    val inputDir = "data/stream_input"
    println(s"正在监控目录: $inputDir ...")
    
    // 3. 读取文本流
    val lines = ssc.textFileStream(inputDir)

    // 4. 处理数据
    lines.foreachRDD { (rdd, time) =>
      if (!rdd.isEmpty()) {
        println(s"========= 批次时间: $time =========")
        
        // 解析 CSV 行
        val df = rdd.map(line => {
          val parts = line.split(",")
          // 简单提取几个字段: Year, Month, Day, DepTime, Carrier, FlightNum, Origin, Dest, DepDelay
          // 假设 CSV 格式与 flights_2007.csv 一致
          // Year(0), Month(1), DayofMonth(2), DayOfWeek(3), DepTime(4), CRSDepTime(5), ArrTime(6), CRSArrTime(7), UniqueCarrier(8), FlightNum(9), TailNum(10), ActualElapsedTime(11), CRSElapsedTime(12), AirTime(13), ArrDelay(14), DepDelay(15), Origin(16), Dest(17)
          try {
             (parts(8), parts(16), parts(17), parts(15)) // Carrier, Origin, Dest, DepDelay
          } catch {
            case _: Exception => ("Unknown", "Unknown", "Unknown", "0")
          }
        }).toDF("Carrier", "Origin", "Dest", "DepDelayStr")

        // 统计本批次概况
        val count = df.count()
        println(s"本批次接收航班数: $count")

        // 统计延误航班 (>15min)
        val delayed = df.filter($"DepDelayStr" =!= "NA" && $"DepDelayStr".cast("double") > 15)
        val delayedCount = delayed.count()
        println(s"本批次延误航班数: $delayedCount")

        if (count > 0) {
          println(f"实时延误率: ${(delayedCount.toDouble / count * 100)}%.2f%%")
          
          println(">>> 热门出发机场 (Top 5):")
          df.groupBy("Origin").count().orderBy(desc("count")).show(5)
        }
      }
    }

    // 5. 启动流计算
    ssc.start()
    ssc.awaitTermination()
  }
}
