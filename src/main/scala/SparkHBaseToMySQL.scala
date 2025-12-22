package org.example.flights.offline

import org.apache.hadoop.hbase.HBaseConfiguration
import org.apache.hadoop.hbase.client.Result
import org.apache.hadoop.hbase.io.ImmutableBytesWritable
import org.apache.hadoop.hbase.mapreduce.TableInputFormat
import org.apache.hadoop.hbase.util.Bytes
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import scala.util.Try

/**
 *  从 HBase flights 表读取数据，计算离线指标，并写入 MySQL
 *  需要提前在 MySQL 中建好 airportsNum / top_airports / flightsNum 等表
 */
object SparkHBaseToMySQL {

  case class FlightMetrics(origin: String,
                           dest: String,
                           flightNum: String,
                           distance: Double,
                           depDelay: Double,
                           arrDelay: Double,
                           cancelled: Int,
                           cancellationCode: String,
                           year: String,
                           month: String,
                           dayOfMonth: String)

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("SparkHBaseToMySQL")
      .getOrCreate()
    import spark.implicits._

    val hConf = HBaseConfiguration.create()
    hConf.set(TableInputFormat.INPUT_TABLE, "flights")

    val hbaseRDD = spark.sparkContext.newAPIHadoopRDD(
      hConf,
      classOf[TableInputFormat],
      classOf[ImmutableBytesWritable],
      classOf[Result]
    )

    val flightDS = hbaseRDD.map { case (_, result) =>
      def get(col: String): String =
        Option(result.getValue(Bytes.toBytes("info"), Bytes.toBytes(col)))
          .map(Bytes.toString).getOrElse("")

      def toDouble(s: String): Option[Double] = Try(s.toDouble).toOption
      def toInt(s: String): Option[Int] = Try(s.toInt).toOption

      FlightMetrics(
        origin = get("origin"),
        dest = get("dest"),
        flightNum = get("flightNum"),
        distance = toDouble(get("distance")).getOrElse(0.0),
        depDelay = toDouble(get("depDelay")).getOrElse(0.0),
        arrDelay = toDouble(get("arrDelay")).getOrElse(0.0),
        cancelled = toInt(get("cancelled")).getOrElse(0),
        cancellationCode = get("cancellationCode"),
        year = get("year"),
        month = get("month"),
        dayOfMonth = get("dayOfMonth")
      )
    }.toDS().cache()

    val mysqlOptions = Map(
      "url" -> "jdbc:mysql://node1:3306/flights?useSSL=false&allowPublicKeyRetrieval=true&characterEncoding=utf8",
      "user" -> "hadoop",
      "password" -> "pkusse2025", // 替换为你的 MySQL 密码
      "driver" -> "com.mysql.cj.jdbc.Driver"
    )

    def save(df: DataFrame, table: String): Unit = {
      df.write
        .mode(SaveMode.Overwrite)
        .format("jdbc")
        .options(mysqlOptions + ("dbtable" -> table))
        .save()
    }

    // 1. 机场总数
    val airportNum = flightDS.select($"origin").union(flightDS.select($"dest")).distinct().count()
    save(Seq(airportNum).toDF("count"), "airportsNum")

    // 2. 最繁忙机场 Top10
    val topAirports = flightDS.select($"origin".as("airport"))
      .union(flightDS.select($"dest".as("airport")))
      .groupBy("airport")
      .count()
      .orderBy(org.apache.spark.sql.functions.desc("count"))
      .limit(10)
    save(topAirports, "top_airports")

    // 3. 航线数量统计 + Top 航线
    val routeDF = flightDS.select(org.apache.spark.sql.functions.concat_ws("-", $"origin", $"dest").as("route"))
      .groupBy("route")
      .count()
      .cache()
    save(routeDF, "flightsNum")
    save(routeDF.orderBy(org.apache.spark.sql.functions.desc("count")).limit(10), "top_flightsNum")

    // 4. 最长 / 最短航线
    val routeDistance = flightDS
      .select(org.apache.spark.sql.functions.concat_ws("-", $"origin", $"dest").as("route"), $"distance")
      .groupBy("route")
      .agg(org.apache.spark.sql.functions.max("distance").as("distance"))
    save(routeDistance.orderBy(org.apache.spark.sql.functions.desc("distance")).limit(5), "longest_flights")
    save(routeDistance.orderBy(org.apache.spark.sql.functions.asc("distance")).limit(10), "shortest_flights")

    // 5. 取消率
    val cancelDF = flightDS.filter($"cancelled" === 1)
      .groupBy("cancellationCode")
      .count()
    save(cancelDF, "cancellation_stats")

    // 6. 每日航班量
    val dailyDF = flightDS.groupBy("year", "month", "dayOfMonth").count()
      .withColumn("date",
        org.apache.spark.sql.functions.concat_ws("-", $"year", $"month", $"dayOfMonth"))
      .select("date", "count")
    save(dailyDF, "daily_flight_count")

    spark.stop()
  }
}

