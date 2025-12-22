from flask import Flask, jsonify, send_from_directory
from flask_cors import CORS
import pymysql

app = Flask(__name__)
CORS(app) # 允许跨域访问

def get_db_connection():
    # 保持原有查询逻辑，仅把连接信息集中到一个地方，便于后续修改
    return pymysql.connect(
        host='node1',          # 如需本机可改为 localhost
        user='hadoop',
        password='pkusse2025',
        database='flights',
        cursorclass=pymysql.cursors.DictCursor
    )

@app.route('/api/trend')
def get_trend():
    conn = get_db_connection()
    with conn.cursor() as cursor:
        cursor.execute("SELECT hour_of_day, total_flights FROM hourly_flight_trend ORDER BY hour_of_day")
        result = cursor.fetchall()
    conn.close()
    return jsonify(result)

@app.route('/api/heatmap')
def get_heatmap():
    conn = get_db_connection()
    with conn.cursor() as cursor:
        # 选取流量最大的前 15 个机场展示热力图
        cursor.execute("""
            SELECT airport_code, hour_of_day, total_traffic 
            FROM airport_traffic_heatmap 
            WHERE airport_code IN (
                SELECT airport_code FROM (
                    SELECT airport_code, SUM(total_traffic) as v 
                    FROM airport_traffic_heatmap GROUP BY airport_code 
                    ORDER BY v DESC LIMIT 15
                ) as t
            )
            ORDER BY airport_code, hour_of_day
        """)
        result = cursor.fetchall()
    conn.close()
    return jsonify(result)

@app.route('/api/top_routes')
def get_top_routes():
    conn = get_db_connection()
    with conn.cursor() as cursor:
        cursor.execute("""
            SELECT route, count, update_time
            FROM stream_top_routes
            ORDER BY count DESC
            LIMIT 10
        """)
        result = cursor.fetchall()
    conn.close()
    return jsonify(result)

@app.route('/api/delay_alerts')
def get_delay_alerts():
    conn = get_db_connection()
    with conn.cursor() as cursor:
        cursor.execute("""
            SELECT flightNum, origin, dest, depDelay, alert_time
            FROM stream_delay_alert
            ORDER BY alert_time DESC
            LIMIT 20
        """)
        result = cursor.fetchall()
    conn.close()
    return jsonify(result)

@app.route('/')
def index():
    # 直接返回同目录下的 index.html
    return send_from_directory('.', 'index.html')

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000)
