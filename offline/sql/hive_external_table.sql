CREATE DATABASE IF NOT EXISTS flights;
USE flights;

CREATE EXTERNAL TABLE flights_text (
  Year STRING,
  Month STRING,
  DayofMonth STRING,
  DayOfWeek STRING,
  DepTime STRING,
  CRSDepTime STRING,
  ArrTime STRING,
  CRSArrTime STRING,
  UniqueCarrier STRING,
  FlightNum STRING,
  TailNum STRING,
  ActualElapsedTime STRING,
  CRSElapsedTime STRING,
  AirTime STRING,
  ArrDelay STRING,
  DepDelay STRING,
  Origin STRING,
  Dest STRING,
  Distance STRING,
  TaxiIn STRING,
  TaxiOut STRING,
  Cancelled STRING,
  CancellationCode STRING,
  Diverted STRING,
  CarrierDelay STRING,
  WeatherDelay STRING,
  NASDelay STRING,
  SecurityDelay STRING,
  LateAircraftDelay STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 'hdfs://node1:8020/flights/raw';

-- Hive on HBase 外部表：通过 Phoenix/HBaseStorageHandler 建立映射
CREATE EXTERNAL TABLE flights_hbase (
  rowkey STRING,
  year STRING,
  month STRING,
  dayofmonth STRING,
  dayofweek STRING,
  depdelay STRING,
  arrdelay STRING,
  origin STRING,
  dest STRING,
  distance STRING
)
STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler'
WITH SERDEPROPERTIES (
  'hbase.columns.mapping'=':key,info:year,info:month,info:dayofmonth,info:dayofweek,info:depdelay,info:arrdelay,info:origin,info:dest,info:distance'
)
TBLPROPERTIES ('hbase.table.name'='flights');

