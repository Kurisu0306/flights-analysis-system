CREATE DATABASE IF NOT EXISTS flights DEFAULT CHARSET utf8mb4;
USE flights;

CREATE TABLE IF NOT EXISTS airportsNum (
  id INT PRIMARY KEY AUTO_INCREMENT,
  count INT
);

CREATE TABLE IF NOT EXISTS top_airports (
  name VARCHAR(10) PRIMARY KEY,
  count INT
);

CREATE TABLE IF NOT EXISTS flightsNum (
  route VARCHAR(20) PRIMARY KEY,
  count INT
);

CREATE TABLE IF NOT EXISTS top_flightsNum (
  route VARCHAR(20) PRIMARY KEY,
  count INT
);

CREATE TABLE IF NOT EXISTS longest_flights (
  route VARCHAR(20) PRIMARY KEY,
  distance DOUBLE
);

CREATE TABLE IF NOT EXISTS shortest_flights (
  route VARCHAR(20) PRIMARY KEY,
  distance DOUBLE
);

CREATE TABLE IF NOT EXISTS cancellation_stats (
  cancellationCode VARCHAR(5) PRIMARY KEY,
  count INT
);

CREATE TABLE IF NOT EXISTS daily_flight_count (
  date DATE PRIMARY KEY,
  count INT
);

-- ================================
-- Spatio-Temporal Analysis results
-- (written by SparkTrafficAnalysis.scala)
-- ================================
CREATE TABLE IF NOT EXISTS airport_traffic_heatmap (
  airport_code VARCHAR(10),
  hour_of_day INT,
  dep_count BIGINT,
  arr_count BIGINT,
  total_traffic BIGINT,
  PRIMARY KEY (airport_code, hour_of_day)
);

CREATE TABLE IF NOT EXISTS hourly_flight_trend (
  hour_of_day INT PRIMARY KEY,
  total_flights BIGINT
);

