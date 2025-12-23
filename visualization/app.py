from flask import Flask, jsonify, send_from_directory
from flask_cors import CORS
import os
import time
import happybase

app = Flask(__name__)
CORS(app)  # 允许跨域访问

# HBase Thrift（HappyBase）连接信息
HBASE_THRIFT_HOST = os.getenv("HBASE_THRIFT_HOST", "node1")
HBASE_THRIFT_PORT = int(os.getenv("HBASE_THRIFT_PORT", "9090"))
HBASE_THRIFT_TIMEOUT_MS = int(os.getenv("HBASE_THRIFT_TIMEOUT_MS", "2000"))
HBASE_THRIFT_POOL_SIZE = int(os.getenv("HBASE_THRIFT_POOL_SIZE", "5"))

# HBase dashboard 表（与 SparkStreamingFlights.scala 保持一致）
CF = b"d"
ROW_LATEST = b"latest"
T_METRICS = b"stream_metrics"
T_TOP_ROUTES = b"stream_top_routes"
T_DELAY_RANK = b"stream_delay_rank"


def _b(x: str) -> bytes:
    return x.encode("utf-8")


def _to_str(v) -> str:
    if v is None:
        return ""
    if isinstance(v, (bytes, bytearray)):
        return v.decode("utf-8", errors="ignore")
    return str(v)


def _to_int(v, default=0) -> int:
    try:
        return int(float(_to_str(v)))
    except Exception:
        return default


def _to_float(v, default=0.0) -> float:
    try:
        return float(_to_str(v))
    except Exception:
        return default


def get_hbase_pool() -> happybase.ConnectionPool:
    """
    使用 ConnectionPool 避免并发请求共享同一个 Thrift socket。
    否则在 Flask 多线程/并发请求下可能触发底层库崩溃（如 double free）。
    """
    pool = getattr(app, "_hbase_pool", None)
    if pool is None:
        pool = happybase.ConnectionPool(
            size=HBASE_THRIFT_POOL_SIZE,
            host=HBASE_THRIFT_HOST,
            port=HBASE_THRIFT_PORT,
            timeout=HBASE_THRIFT_TIMEOUT_MS,
        )
        app._hbase_pool = pool
    return pool


def get_row(table_name: bytes) -> dict:
    try:
        pool = get_hbase_pool()
        with pool.connection() as conn:
            table = conn.table(table_name)
            return table.row(ROW_LATEST)
    except Exception:
        # 避免后端异常导致进程退出；前端会显示空数据并继续轮询
        return {}


@app.route("/api/metrics")
def api_metrics():
    row = get_row(T_METRICS)
    def cell(q: str):
        return row.get(CF + b":" + _b(q))

    update_ts = _to_int(cell("update_ts"), default=int(time.time() * 1000))
    payload = {
        "in_air": _to_int(cell("in_air")),
        "takeoff_5m": _to_int(cell("takeoff_5m")),
        "landing_5m": _to_int(cell("landing_5m")),
        "update_ts": update_ts,
    }
    return jsonify(payload)


@app.route("/api/top_routes")
def api_top_routes():
    row = get_row(T_TOP_ROUTES)
    routes = []
    for i in range(1, 11):
        route = _to_str(row.get(CF + b":" + _b(f"route_{i}")))
        cnt = _to_int(row.get(CF + b":" + _b(f"count_{i}")))
        if route:
            routes.append({"route": route, "count": cnt})
    routes.sort(key=lambda x: x["count"], reverse=True)
    return jsonify(routes)


@app.route("/api/delay_rank")
def api_delay_rank():
    row = get_row(T_DELAY_RANK)
    ranks = []
    for i in range(1, 11):
        flight = _to_str(row.get(CF + b":" + _b(f"flight_{i}")))
        if not flight:
            continue
        ranks.append(
            {
                "flightNum": flight,
                "origin": _to_str(row.get(CF + b":" + _b(f"origin_{i}"))),
                "dest": _to_str(row.get(CF + b":" + _b(f"dest_{i}"))),
                "depDelay": _to_float(row.get(CF + b":" + _b(f"delay_{i}"))),
            }
        )
    ranks.sort(key=lambda x: x["depDelay"], reverse=True)
    return jsonify(ranks)


@app.route("/")
def index():
    return send_from_directory(".", "index.html")


if __name__ == "__main__":
    # 生产建议用 gunicorn；开发环境下也尽量避免多线程并发
    app.run(host="0.0.0.0", port=5000, threaded=False)
