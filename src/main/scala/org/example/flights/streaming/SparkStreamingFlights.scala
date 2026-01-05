package org.example.flights.streaming

import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.hadoop.hbase.HBaseConfiguration
import org.apache.hadoop.hbase.TableName
import org.apache.hadoop.hbase.client.{Connection, ConnectionFactory, Put, Table}
import org.apache.hadoop.hbase.util.Bytes
import org.apache.spark.SparkConf
import org.apache.spark.streaming.kafka010.{ConsumerStrategies, KafkaUtils, LocationStrategies}
import org.apache.spark.streaming.{Seconds, StreamingContext}

/**
 * Spark Streaming (DStream) 实时态势感知（写入 HBase，供大屏 HappyBase 读取）
 *
 * 支持两种输入源：
 * - kafka: 订阅 topic（默认 flights_stream）
 * - file : 监控目录（默认 data/stream_input），用于无 Kafka 环境下的模拟
 *
 * 用法：
 * - 默认 kafka：SparkStreamingFlights [kafka|file]
 *
 * 环境变量：
 * - FLIGHTS_STREAM_SOURCE: kafka|file
 * - FLIGHTS_KAFKA_BOOTSTRAP / KAFKA_BOOTSTRAP_SERVERS
 * - FLIGHTS_KAFKA_TOPIC
 * - FLIGHTS_STREAM_INPUT_DIR
 * - FLIGHTS_STREAM_BATCH_SECONDS（默认 10）
 * - FLIGHTS_STREAM_CHECKPOINT（默认 hdfs:///flights/checkpoints/streaming；本地 file 模式会自动切到 file:///tmp/...）
 * - HBASE_ZK_QUORUM / HBASE_ZK_PORT / HBASE_ZNODE_PARENT
 */
object SparkStreamingFlights {

  // HBase dashboard 表（轻量：每轮覆盖写 latest 行，前端只需读一行即可）
  private val MetricsTable = "stream_metrics"      // cf: d
  private val TopRoutesTable = "stream_top_routes" // cf: d
  private val DelayRankTable = "stream_delay_rank" // cf: d
  private val Cf = "d"
  private val LatestRowKey = "latest"

  /** 只在 Driver 侧使用：每个 batch 写入 1 行 latest，避免在 executors 中频繁建连接 */
  private object HBaseSink extends Serializable {
    private def buildHBaseConf() = {
      val c = HBaseConfiguration.create()
      // YARN 容器里通常没有 hbase-site.xml，因此显式指定 ZK，避免默认连 localhost
      val quorum = sys.env.getOrElse("HBASE_ZK_QUORUM", "node1")
      val port = sys.env.getOrElse("HBASE_ZK_PORT", "2181")
      val znodeParent = sys.env.getOrElse("HBASE_ZNODE_PARENT", "/hbase")
      c.set("hbase.zookeeper.quorum", quorum)
      c.set("hbase.zookeeper.property.clientPort", port)
      c.set("zookeeper.znode.parent", znodeParent)
      c
    }

    @transient private lazy val connection: Connection =
      ConnectionFactory.createConnection(buildHBaseConf())

    private def withTable[T](tableName: String)(f: Table => T): T = {
      val table = connection.getTable(TableName.valueOf(tableName))
      try f(table) finally table.close()
    }

    def putRow(tableName: String, rowKey: String, cols: Map[String, String]): Unit = {
      try {
        withTable(tableName) { table =>
          val put = new Put(Bytes.toBytes(rowKey))
          cols.foreach { case (q, v) =>
            if (v != null) put.addColumn(Bytes.toBytes(Cf), Bytes.toBytes(q), Bytes.toBytes(v))
          }
          table.put(put)
        }
      } catch {
        case t: Throwable =>
          System.err.println(s"[HBaseSink] putRow failed: table=$tableName rowKey=$rowKey cols=${cols.keySet.mkString(",")}")
          t.printStackTrace(System.err)
      }
    }
  }

  private case class FlightEvent(
    year: String,
    month: String,
    dayOfMonth: String,
    depTime: String,
    arrTime: String,
    uniqueCarrier: String,
    flightNum: String,
    origin: String,
    dest: String,
    distance: String,
    depDelay: Double
  )

  private def isValidTime(s: String): Boolean = {
    val t = Option(s).getOrElse("").trim
    t.nonEmpty && t != "NA"
  }

  private def safeGet(arr: Array[String], idx: Int): String =
    if (idx >= 0 && idx < arr.length) Option(arr(idx)).getOrElse("").trim else ""

  /**
   * 航班 CSV（2007 数据集常见字段顺序）：
   * 0 Year,1 Month,2 DayofMonth,4 DepTime,6 ArrTime,8 UniqueCarrier,9 FlightNum,15 DepDelay,16 Origin,17 Dest,18 Distance
   */
  private def parseLine(line: String): Option[FlightEvent] = {
    if (line == null) return None
    val raw = line.trim
    if (raw.isEmpty) return None
    // 跳过 header（可能含 "Year,Month"）
    if (raw.toLowerCase.startsWith("year,month")) return None

    val parts = raw.split(",", -1) // 简化：假设输入不含带逗号的引号字段
    val year = safeGet(parts, 0)
    val month = safeGet(parts, 1)
    val day = safeGet(parts, 2)
    val depTime = safeGet(parts, 4)
    val arrTime = safeGet(parts, 6)
    val carrier = safeGet(parts, 8)
    val flightNum = safeGet(parts, 9)
    val depDelayS = safeGet(parts, 15)
    val origin = safeGet(parts, 16)
    val dest = safeGet(parts, 17)
    val distance = safeGet(parts, 18)

    if (origin.isEmpty || dest.isEmpty || flightNum.isEmpty) return None
    val depDelay = try depDelayS.toDouble catch { case _: Throwable => 0.0 }

    Some(
      FlightEvent(
        year = year,
        month = month,
        dayOfMonth = day,
        depTime = depTime,
        arrTime = arrTime,
        uniqueCarrier = carrier,
        flightNum = flightNum,
        origin = origin,
        dest = dest,
        distance = distance,
        depDelay = depDelay
      )
    )
  }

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

    val batchSeconds =
      sys.env.get("FLIGHTS_STREAM_BATCH_SECONDS").flatMap(s => scala.util.Try(s.toInt).toOption).getOrElse(10)
    val ssc = new StreamingContext(conf, Seconds(batchSeconds))

    // 窗口算子需要 checkpoint（建议放 HDFS，单机可放本地）
    val defaultCheckpoint =
      if (source == "file") "file:///tmp/flights/checkpoints/streaming" else "hdfs:///flights/checkpoints/streaming"
    val checkpointDir = sys.env.getOrElse("FLIGHTS_STREAM_CHECKPOINT", defaultCheckpoint)
    ssc.checkpoint(checkpointDir)

    val lines =
      if (source == "file") {
        val inputDir = sys.env.getOrElse("FLIGHTS_STREAM_INPUT_DIR", "data/stream_input")
        println(s"[Streaming] source=file, inputDir=$inputDir, batchSeconds=$batchSeconds, checkpoint=$checkpointDir")
        ssc.textFileStream(inputDir)
      } else {
        val bootstrapServers = sys.env
          .get("FLIGHTS_KAFKA_BOOTSTRAP")
          .orElse(sys.env.get("KAFKA_BOOTSTRAP_SERVERS"))
          .getOrElse("node1:9092")
        val topic = sys.env.getOrElse("FLIGHTS_KAFKA_TOPIC", "flights_stream")

        val kafkaParams = Map[String, Object](
          ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG -> bootstrapServers,
          ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG -> "org.apache.kafka.common.serialization.StringDeserializer",
          ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG -> "org.apache.kafka.common.serialization.StringDeserializer",
          ConsumerConfig.GROUP_ID_CONFIG -> "flights-streaming",
          ConsumerConfig.AUTO_OFFSET_RESET_CONFIG -> "latest",
          ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG -> (false: java.lang.Boolean)
        )

        println(s"[Streaming] source=kafka, bootstrap=$bootstrapServers, topic=$topic, batchSeconds=$batchSeconds, checkpoint=$checkpointDir")
        val stream = KafkaUtils.createDirectStream[String, String](
          ssc,
          LocationStrategies.PreferConsistent,
          ConsumerStrategies.Subscribe[String, String](Array(topic), kafkaParams)
        )
        stream.map(_.value())
      }

    val events = lines.flatMap(parseLine)

    // 5分钟窗口：起飞/降落流量（基于 DepTime / ArrTime 字段是否有效）
    val takeoff5m = events.filter(e => isValidTime(e.depTime)).countByWindow(Seconds(300), Seconds(batchSeconds))
    val landing5m = events.filter(e => isValidTime(e.arrTime)).countByWindow(Seconds(300), Seconds(batchSeconds))

    // 1小时窗口：粗略“在飞架次” ≈ 过去1小时起飞数 - 过去1小时降落数（下限 0）
    val takeoff1h = events.filter(e => isValidTime(e.depTime)).countByWindow(Seconds(3600), Seconds(batchSeconds))
    val landing1h = events.filter(e => isValidTime(e.arrTime)).countByWindow(Seconds(3600), Seconds(batchSeconds))

    @volatile var latestTakeoff1h: Long = 0L

    // 写 metrics：按列更新（HBase Put 是幂等覆盖写）
    takeoff5m.foreachRDD { (rdd, time) =>
      val v = rdd.take(1).headOption.getOrElse(0L)
      HBaseSink.putRow(
        MetricsTable,
        LatestRowKey,
        Map("takeoff_5m" -> v.toString, "update_ts" -> time.milliseconds.toString)
      )
    }

    landing5m.foreachRDD { (rdd, time) =>
      val v = rdd.take(1).headOption.getOrElse(0L)
      HBaseSink.putRow(
        MetricsTable,
        LatestRowKey,
        Map("landing_5m" -> v.toString, "update_ts" -> time.milliseconds.toString)
      )
    }

    takeoff1h.foreachRDD { (rdd, time) =>
      latestTakeoff1h = rdd.take(1).headOption.getOrElse(0L)
      HBaseSink.putRow(
        MetricsTable,
        LatestRowKey,
        Map("update_ts" -> time.milliseconds.toString)
      )
    }

    landing1h.foreachRDD { (rdd, time) =>
      val landing = rdd.take(1).headOption.getOrElse(0L)
      val inAir = math.max(0L, latestTakeoff1h - landing)
      HBaseSink.putRow(
        MetricsTable,
        LatestRowKey,
        Map("in_air" -> inAir.toString, "update_ts" -> time.milliseconds.toString)
      )
    }

    // 热门航线/延误排行：按 micro-batch 处理时间覆盖写 latest 行；前端轮询读取即可
    events.foreachRDD { (rdd, time) =>
      val nowMs = time.milliseconds
      if (!rdd.isEmpty()) {
        // 重要：为了避免同一班次在起飞和降落时被重复统计，
        // 我们只在“起飞事件”（即 depTime 有效）时计算航线和延误排行
        val takeoffEvents = rdd.filter(e => isValidTime(e.depTime)).cache()

        // 热门航线 Top10（当前 batch）
        val topRoutes = takeoffEvents
          .map(e => (s"${e.origin}-${e.dest}", 1L))
          .reduceByKey(_ + _)
          .takeOrdered(10)(Ordering.by[(String, Long), Long](-_._2))

        // 延误排行 Top10（当前 batch，depDelay > 0）
        implicit val ord: Ordering[FlightEvent] = Ordering.by[FlightEvent, Double](_.depDelay)
        val topDelays = takeoffEvents
          .filter(e => e.depDelay > 0)
          .top(10)(ord)

        val topRoutesCols = topRoutes.zipWithIndex.flatMap { case ((route, cnt), idx) =>
          val i = idx + 1
          Seq(
            s"route_$i" -> route,
            s"count_$i" -> cnt.toString
          )
        }.toMap ++ Map("update_ts" -> nowMs.toString)

        HBaseSink.putRow(TopRoutesTable, LatestRowKey, topRoutesCols)

        val delayCols = topDelays.zipWithIndex.flatMap { case (e, idx) =>
          val i = idx + 1
          Seq(
            s"flight_$i" -> e.flightNum,
            s"origin_$i" -> e.origin,
            s"dest_$i" -> e.dest,
            s"delay_$i" -> f"${e.depDelay}%.1f"
          )
        }.toMap ++ Map("update_ts" -> nowMs.toString)

        HBaseSink.putRow(DelayRankTable, LatestRowKey, delayCols)
      } else {
        // 即使这一轮没数据，也更新时间戳，避免大屏“卡死”
        HBaseSink.putRow(MetricsTable, LatestRowKey, Map("update_ts" -> nowMs.toString))
      }
    }

    ssc.start()
    ssc.awaitTermination()
  }
}


