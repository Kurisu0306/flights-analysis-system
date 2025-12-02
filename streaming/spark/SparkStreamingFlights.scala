package org.example.flights.streaming

import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.spark.SparkConf
import org.apache.spark.streaming.kafka010.{ConsumerStrategies, KafkaUtils, LocationStrategies}
import org.apache.spark.streaming.{Seconds, StreamingContext}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 *  Spark Streaming (Structured Streaming 1.6 风格) 示例
 *  1. 订阅 kafka topic flights_stream（每行 csv）
 *  2. 统计实时机场数量、热门航线、延误预警
 *  3. 结果写入 MySQL（用于 SpringBoot Ajax 展示）以及通过 WebSocket 推送
 */
object SparkStreamingFlights {

  def main(args: Array[String]): Unit = {
    val conf = new SparkConf().setAppName("SparkStreamingFlights")
    val ssc = new StreamingContext(conf, Seconds(10))
    val spark = SparkSession.builder().config(conf).getOrCreate()
    import spark.implicits._

    val kafkaParams = Map[String, Object](
      ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG -> "node1:9092,node2:9092,node3:9092",
      ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG -> "org.apache.kafka.common.serialization.StringDeserializer",
      ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG -> "org.apache.kafka.common.serialization.StringDeserializer",
      ConsumerConfig.GROUP_ID_CONFIG -> "flights-streaming",
      ConsumerConfig.AUTO_OFFSET_RESET_CONFIG -> "latest",
      ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG -> (false: java.lang.Boolean)
    )

    val topics = Array("flights_stream")

    val stream = KafkaUtils.createDirectStream[String, String](
      ssc,
      LocationStrategies.PreferConsistent,
      ConsumerStrategies.Subscribe[String, String](topics, kafkaParams)
    )

    stream.foreachRDD { rdd =>
      if (!rdd.isEmpty()) {
        val df = rdd.map(_.value()).toDF("raw")
        val parsed = df.selectExpr(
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
        ).cache()

        // Top 航线
        val routeDF = parsed
          .withColumn("route", concat_ws("-", $"Origin", $"Dest"))
          .groupBy("route")
          .count()

        routeDF.write
          .format("jdbc")
          .mode("append")
          .option("url", "jdbc:mysql://node1:3306/flights?useSSL=false&characterEncoding=utf8")
          .option("user", "root")
          .option("password", "hadoop")
          .option("dbtable", "stream_top_routes")
          .save()

        // 延误预警（DepDelay > 30）
        val alertDF = parsed.filter($"DepDelay".cast("double") > 30)
          .select("Year", "Month", "DayofMonth", "FlightNum", "Origin", "Dest", "DepDelay")

        alertDF.write
          .format("jdbc")
          .mode("append")
          .option("url", "jdbc:mysql://node1:3306/flights?useSSL=false&characterEncoding=utf8")
          .option("user", "root")
          .option("password", "hadoop")
          .option("dbtable", "stream_delay_alert")
          .save()
      }
    }

    ssc.start()
    ssc.awaitTermination()
  }
}

