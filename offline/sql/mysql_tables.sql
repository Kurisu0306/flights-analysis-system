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

