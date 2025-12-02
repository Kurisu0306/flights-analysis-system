package org.example.flights.offline

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.hbase.HBaseConfiguration
import org.apache.hadoop.hbase.client.{ConnectionFactory, Put, Table}
import org.apache.hadoop.hbase.mapreduce.TableOutputFormat
import org.apache.hadoop.hbase.util.Bytes
import org.apache.spark.sql.SparkSession
import org.apache.spark.{SparkConf, SparkContext}
import org.apache.hadoop.hbase.io.ImmutableBytesWritable
import scala.collection.JavaConverters._


/**
 *  Spark 程序：从 HDFS 读取 CSV 文件，写入到 HBase flights 表
 *  HBase 表结构：
 *  create 'flights','info'
 *
 *  RowKey 采用 Year-Month-Day-FlightNum-UUID，info 列族保存原始字段
 */
object SparkHdfsToHBase {

  case class FlightRow(
                        year: String,
                        month: String,
                        dayOfMonth: String,
                        dayOfWeek: String,
                        depTime: String,
                        crsDepTime: String,
                        arrTime: String,
                        crsArrTime: String,
                        uniqueCarrier: String,
                        flightNum: String,
                        tailNum: String,
                        actualElapsedTime: String,
                        crsElapsedTime: String,
                        airTime: String,
                        arrDelay: String,
                        depDelay: String,
                        origin: String,
                        dest: String,
                        distance: String,
                        taxiIn: String,
                        taxiOut: String,
                        cancelled: String,
                        cancellationCode: String,
                        diverted: String,
                        carrierDelay: String,
                        weatherDelay: String,
                        nasDelay: String,
                        securityDelay: String,
                        lateAircraftDelay: String
                      )

  def main(args: Array[String]): Unit = {
    if (args.length < 2) {
      System.err.println("Usage: SparkHdfsToHBase <hdfsInputPath> <tableName>")
      System.exit(1)
    }
    val inputPath = args(0)
    val tableName = args(1)

    val conf: SparkConf = new SparkConf()
      .setAppName("SparkHdfsToHBase")
    val spark = SparkSession.builder().config(conf).getOrCreate()

    import spark.implicits._

    // 读取 CSV，自动推断 schema，可以根据需要显式指定 schema
    val flightDF = spark.read
      .option("header", "true")
      .option("inferSchema", "false")
      // .csv("hdfs://node1:8020/flights/raw/flights_2007.csv")  // 先只读这一个文件
      .csv(inputPath)
      .as[FlightRow]

    val hbaseConf: Configuration = HBaseConfiguration.create()
    val jobConf = spark.sparkContext.hadoopConfiguration
    hbaseConf.iterator().asScala.foreach(entry => jobConf.set(entry.getKey, entry.getValue))
    jobConf.set(TableOutputFormat.OUTPUT_TABLE, tableName)

    val pairRDD = flightDF.rdd.map { row =>
      val rowKey = s"${row.year}-${row.month}-${row.dayOfMonth}-${row.flightNum}-${java.util.UUID.randomUUID().toString}"
      val put = new Put(Bytes.toBytes(rowKey))
      val clazz = classOf[FlightRow]
      clazz.getDeclaredFields.foreach { f =>
        f.setAccessible(true)
        val value = Option(f.get(row))
        value.foreach { v =>
          put.addColumn(Bytes.toBytes("info"), Bytes.toBytes(f.getName), Bytes.toBytes(v.toString))
        }
      }
      (new ImmutableBytesWritable, put)
    }

    pairRDD.saveAsNewAPIHadoopFile(
      "noop",
      classOf[ImmutableBytesWritable],
      classOf[Put],
      classOf[TableOutputFormat[ImmutableBytesWritable]]
    )

    spark.stop()
  }
}

