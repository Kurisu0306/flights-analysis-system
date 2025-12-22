package org.example.flights.streaming

import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.streaming.kafka010.{ConsumerStrategies, KafkaUtils, LocationStrategies}
import org.apache.spark.streaming.{Seconds, StreamingContext}
import org.apache.spark.rdd.RDD

/**
 * Spark Streaming (DStream) 示例（支持两种输入源）
 * - kafka: 订阅 topic（默认 flights_stream），将统计结果写入 MySQL（用于 Web 展示）
 * - file : 监控目录（默认 data/stream_input），用于无 Kafka 环境下的模拟
 *
 * 用法：
 * - kafka 模式（默认）：SparkStreamingFlights [kafka|file]
 * - file 模式：SparkStreamingFlights file
 *
 * 可选环境变量：
 * - FLIGHTS_STREAM_SOURCE: kafka|file
 * - FLIGHTS_KAFKA_BOOTSTRAP: node1:9092,node2:9092,node3:9092
 * - FLIGHTS_KAFKA_TOPIC: flights_stream
 * - FLIGHTS_MYSQL_URL / FLIGHTS_MYSQL_USER / FLIGHTS_MYSQL_PASSWORD
 * - FLIGHTS_STREAM_INPUT_DIR: data/stream_input
 */
object SparkStreamingFlights {

  def main(args: Array[String]): Unit = {
    val source = sys.env.get("FLIGHTS_STREAM_SOURCE")
      .orElse(args.headOption)
      .getOrElse("kafka")
      .toLowerCase

    val conf = new SparkConf().setAppName("SparkStreamingFlights")
    // 本地测试时更友好：如果用户没指定 master，则默认 local[*]
    if (!conf.contains("spark.master")) {
      conf.setMaster("local[*]")
    }

    val batchSeconds = if (source == "file") 5 else 10
    val ssc = new StreamingContext(conf, Seconds(batchSeconds))
    val spark = SparkSession.builder().config(conf).getOrCreate()
    import spark.implicits._

    def parseRawCsv(rawRdd: RDD[String]) = {
      val df = spark.createDataset(rawRdd).toDF("raw")
      df.selectExpr(
        "split(raw, ',')[0] as Year",
        "split(raw, ',')[1] as Month",
        "split(raw, ',')[2] as DayofMonth",
        "split(raw, ',')[4] as DepTime",
        "split(raw, ',')[8] as UniqueCarrier",
        "split(raw, ',')[9] as FlightNum",
        "split(raw, ',')[16] as Origin",
        "split(raw, ',')[17] as Dest",
        "split(raw, ',')[18] as Distance",
        "split(raw, ',')[15] as DepDelay"
      )
    }

    def handleBatch(rawRdd: RDD[String], writeToMySql: Boolean): Unit = {
      if (!rawRdd.isEmpty()) {
        val parsed = parseRawCsv(rawRdd).cache()

        val total = parsed.count()
        val delayedCount = parsed.filter($"DepDelay".isNotNull && $"DepDelay" =!= "NA" && $"DepDelay".cast("double") > 15).count()
        println(s"本批次接收航班数: $total, 延误航班数(>15min): $delayedCount")

        if (writeToMySql) {
          val mysqlUrl = sys.env.getOrElse(
            "FLIGHTS_MYSQL_URL",
            "jdbc:mysql://node1:3306/flights?useSSL=false&allowPublicKeyRetrieval=true&characterEncoding=utf8"
          )
          val mysqlUser = sys.env.getOrElse("FLIGHTS_MYSQL_USER", "hadoop")
          val mysqlPassword = sys.env.getOrElse("FLIGHTS_MYSQL_PASSWORD", "pkusse2025")

          // Top 航线
          val routeDF = parsed
            .withColumn("route", concat_ws("-", $"Origin", $"Dest"))
            .groupBy("route")
            .count()

          routeDF.write
            .format("jdbc")
            .mode("append")
            .option("url", mysqlUrl)
            .option("user", mysqlUser)
            .option("password", mysqlPassword)
            .option("dbtable", "stream_top_routes")
            .save()

          // 延误预警（DepDelay > 30）
          val alertDF = parsed
            .filter($"DepDelay".isNotNull && $"DepDelay" =!= "NA" && $"DepDelay".cast("double") > 30)
            .select("Year", "Month", "DayofMonth", "FlightNum", "Origin", "Dest", "DepDelay")

          alertDF.write
            .format("jdbc")
            .mode("append")
            .option("url", mysqlUrl)
            .option("user", mysqlUser)
            .option("password", mysqlPassword)
            .option("dbtable", "stream_delay_alert")
            .save()
        } else {
          println(">>> 热门出发机场 (Top 5):")
          parsed.groupBy("Origin").count().orderBy(desc("count")).show(5, truncate = false)
        }
      }
    }

    if (source == "file") {
      val inputDir = sys.env.getOrElse("FLIGHTS_STREAM_INPUT_DIR", "data/stream_input")
      println(s"File-stream 模式：正在监控目录: $inputDir ...")
      val lines = ssc.textFileStream(inputDir)
      lines.foreachRDD { (rdd, time) =>
        println(s"========= 批次时间: $time =========")
        handleBatch(rdd, writeToMySql = false)
      }
    } else {
      val bootstrap = sys.env.getOrElse("FLIGHTS_KAFKA_BOOTSTRAP", "node1:9092,node2:9092,node3:9092")
      val topic = sys.env.getOrElse("FLIGHTS_KAFKA_TOPIC", "flights_stream")
      val kafkaParams = Map[String, Object](
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG -> bootstrap,
        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG -> "org.apache.kafka.common.serialization.StringDeserializer",
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG -> "org.apache.kafka.common.serialization.StringDeserializer",
        ConsumerConfig.GROUP_ID_CONFIG -> "flights-streaming",
        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG -> "latest",
        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG -> (false: java.lang.Boolean)
      )

      val topics = Array(topic)
      val stream = KafkaUtils.createDirectStream[String, String](
        ssc,
        LocationStrategies.PreferConsistent,
        ConsumerStrategies.Subscribe[String, String](topics, kafkaParams)
      )

      println(s"Kafka 模式：bootstrap=$bootstrap, topic=$topic")
      stream.foreachRDD { rdd =>
        handleBatch(rdd.map(_.value()), writeToMySql = true)
      }
    }

    ssc.start()
    ssc.awaitTermination()
  }
}
