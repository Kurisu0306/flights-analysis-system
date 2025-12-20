from flask import Flask, jsonify
from flask_cors import CORS
import pymysql

app = Flask(__name__)
CORS(app) # 允许跨域访问

def get_db_connection():
    return pymysql.connect(
        host='localhost',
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

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000)
