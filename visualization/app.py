from flask import Flask, jsonify, send_from_directory, request, render_template_string
from flask_cors import CORS
from dataclasses import dataclass
import json
import os
import subprocess
import threading
import time
import uuid
import happybase
import pymysql

app = Flask(__name__)
CORS(app)  # 允许跨域访问

# HBase Thrift（HappyBase）连接信息
HBASE_THRIFT_HOST = os.getenv("HBASE_THRIFT_HOST", "node1")
HBASE_THRIFT_PORT = int(os.getenv("HBASE_THRIFT_PORT", "9090"))
HBASE_THRIFT_TIMEOUT_MS = int(os.getenv("HBASE_THRIFT_TIMEOUT_MS", "2000"))
HBASE_THRIFT_POOL_SIZE = int(os.getenv("HBASE_THRIFT_POOL_SIZE", "5"))

# HBase dashboard 表
CF = b"d"
ROW_LATEST = b"latest"
T_METRICS = b"stream_metrics"
T_TOP_ROUTES = b"stream_top_routes"
T_DELAY_RANK = b"stream_delay_rank"

NETWORK_RESULTS_PATHS = [
    "data/network_results.json",
    "visualization/data/network_results.json",
    "../data/network_results.json",
    os.path.join(os.path.dirname(__file__), "data/network_results.json"),
]

# ---- Optional MySQL ----
MYSQL_HOST = os.getenv("MYSQL_HOST", "node1")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
MYSQL_USER = os.getenv("MYSQL_USER", "hadoop")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "pkusse2025")
MYSQL_DB = os.getenv("MYSQL_DB", "flights")
MYSQL_CONNECT_TIMEOUT = int(os.getenv("MYSQL_CONNECT_TIMEOUT", "2"))

# ---- Manual compute trigger ----
COMPUTE_TOKEN = os.getenv("FLIGHTS_COMPUTE_TOKEN", "")
JOB_WORKDIR = os.getenv("FLIGHTS_JOB_WORKDIR", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
JOB_LOG_DIR = os.getenv("FLIGHTS_JOB_LOG_DIR", os.path.join(JOB_WORKDIR, "logs"))

JOB_CMDS = {
    "offline": os.getenv("FLIGHTS_JOB_OFFLINE_CMD", ""),
    "traffic": os.getenv("FLIGHTS_JOB_TRAFFIC_CMD", ""),
    "network": os.getenv("FLIGHTS_JOB_NETWORK_CMD", ""),
    "all": os.getenv("FLIGHTS_JOB_ALL_CMD", ""),
}

os.makedirs(JOB_LOG_DIR, exist_ok=True)

def _require_token() -> bool:
    if not COMPUTE_TOKEN: return True
    token = request.headers.get("X-Compute-Token") or request.args.get("token") or ""
    return token == COMPUTE_TOKEN

def _mysql_conn():
    return pymysql.connect(
        host=MYSQL_HOST, port=MYSQL_PORT, user=MYSQL_USER, password=MYSQL_PASSWORD,
        database=MYSQL_DB, charset="utf8mb4", cursorclass=pymysql.cursors.DictCursor,
        connect_timeout=MYSQL_CONNECT_TIMEOUT, autocommit=True
    )

def _mysql_query(sql: str, params=None):
    conn = None
    try:
        conn = _mysql_conn()
        with conn.cursor() as cur:
            if params is not None: cur.execute(sql, params)
            else: cur.execute(sql)
            return cur.fetchall()
    except Exception as e:
        import traceback
        print(f"[MySQL] query failed: {e}\\n{traceback.format_exc()}")
        return []
    finally:
        if conn: conn.close()

def _find_network_results_path() -> str | None:
    for p in NETWORK_RESULTS_PATHS:
        if os.path.exists(p): return p
    return None

NETWORK_HTML_TEMPLATE = """
<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <title>航线网络核心枢纽分析</title>
  <script src="https://cdn.jsdelivr.net/npm/echarts@5.4.3/dist/echarts.min.js"></script>
  <style>
    * { box-sizing: border-box; }
    body { background: #0d1117; color: white; margin: 0; padding: 0; font-family: sans-serif; height: 100vh; display:flex; flex-direction:column; }
    header { padding: 10px; text-align: center; background: #1e3a5f; flex-shrink: 0; }
    h1 { margin: 0; font-size: 16px; }
    #main-container { flex: 1; padding: 8px; display: flex; }
    #networkChart { flex: 1; background: #0d1117; border-radius: 8px; min-height: 500px; }
  </style>
</head>
<body>
  <header><h1>美国航线网络核心枢纽分析</h1></header>
  <div id="main-container"><div id="networkChart"></div></div>
  <script>
    const data = {{ data | tojson }};
    async function initChart() {
      if (!data) {
        document.getElementById('networkChart').innerHTML = '<div style="text-align:center;padding-top:100px;">未找到数据文件</div>';
        return;
      }
      const chart = echarts.init(document.getElementById('networkChart'), 'dark');
      async function loadMap() {
        const urls = ['/data/usa.json', 'https://echarts.apache.org/examples/data/asset/geo/USA.json'];
        for (const url of urls) {
          try {
            const resp = await fetch(url);
            if (!resp.ok) continue;
            const json = await resp.json();
            echarts.registerMap('USA', json);
            return true;
          } catch (e) { }
        }
        return false;
      }
      await loadMap();
      const AIRPORT_COORDS = {
        'ATL': [-84.4281, 33.6407], 'ORD': [-87.9073, 41.9742], 'DFW': [-97.0380, 32.8998],
        'DEN': [-104.6737, 39.8561], 'LAX': [-118.4085, 33.9425], 'PHX': [-112.0116, 33.4373],
        'DTW': [-83.3534, 42.2124], 'MSP': [-93.2218, 44.8820], 'SLC': [-111.9791, 40.7899],
        'LAS': [-115.1523, 36.0840], 'IAH': [-95.3414, 29.9844], 'SFO': [-122.3790, 37.6213],
        'CLT': [-80.9431, 35.2140], 'CVG': [-84.6678, 39.0488], 'SEA': [-122.3088, 47.4502],
        'BOS': [-71.0052, 42.3656], 'LGA': [-73.8740, 40.7769], 'MCO': [-81.3089, 28.4312],
        'BWI': [-76.6683, 39.1754], 'PHL': [-75.2411, 39.8729], 'MDW': [-87.7524, 41.7868],
        'MEM': [-89.9767, 35.0424], 'IAD': [-77.4558, 38.9531], 'EWR': [-74.1687, 40.6895],
        'SAN': [-117.1896, 32.7336], 'DCA': [-77.0377, 38.8521], 'ANC': [-149.9961, 61.1743],
        'JFK': [-73.7781, 40.6413], 'CLE': [-81.8498, 41.4117], 'HNL': [-157.9224, 21.3187],
        'TPA': [-82.5332, 27.9755], 'OAK': [-122.2208, 37.7213], 'MIA': [-80.2906, 25.7959],
        'STL': [-90.3700, 38.7487], 'BNA': [-86.6782, 36.1263], 'PDX': [-122.5975, 45.5898],
        'SJC': [-121.9290, 37.3626], 'MCI': [-94.7139, 39.2976], 'RDU': [-78.7870, 35.8776],
        'HOU': [-95.2789, 29.6454], 'FLL': [-80.1527, 26.0726], 'DAL': [-96.8518, 32.8471],
        'SMF': [-121.5908, 38.6954], 'SNA': [-117.8682, 33.6757], 'PIT': [-80.2329, 40.4915],
        'IND': [-86.2944, 39.7173], 'AUS': [-97.6699, 30.1975], 'SAT': [-98.4699, 29.5337],
        'CMH': [-82.8918, 39.9980], 'ABQ': [-106.6093, 35.0402], 'BDL': [-72.6832, 41.9389],
        'MSY': [-90.2580, 29.9934], 'OGG': [-156.4305, 20.8986], 'LIH': [-159.3390, 21.9760],
        'KOA': [-156.0456, 19.7388], 'ITO': [-155.0485, 19.7204], 'ONT': [-117.6012, 34.0560],
        'BUR': [-118.3585, 34.2007], 'RNO': [-119.7681, 39.4991], 'ELP': [-106.3778, 31.8072],
        'JAX': [-81.6879, 30.4941], 'SHV': [-93.8266, 32.4466], 'CRP': [-97.5011, 27.7704],
        'MHT': [-71.4357, 42.9326], 'PVD': [-71.4204, 41.7241], 'ABE': [-75.4408, 40.6521],
        'TUS': [-110.9411, 32.1161], 'OKC': [-97.6007, 35.3931], 'TUL': [-95.8881, 36.1984],
        'ORF': [-76.2012, 36.8946], 'BHM': [-86.7535, 33.5629], 'ALB': [-73.8017, 42.7483],
        'BOI': [-116.2228, 43.5644], 'GEG': [-117.5339, 47.6199], 'DSM': [-93.6631, 41.5340],
        'OMA': [-95.8941, 41.3032], 'ICT': [-97.4330, 37.6499], 'LIT': [-92.2242, 34.7294],
        'RSW': [-81.7552, 26.5362], 'PBI': [-80.0956, 26.6832], 'BUF': [-78.7322, 42.9405],
        'ROC': [-77.6724, 43.1189], 'SYR': [-76.1063, 43.1112], 'GRR': [-85.5228, 42.8808],
        'DAY': [-84.2194, 39.9024], 'LEX': [-84.6059, 38.0365], 'SDF': [-85.7364, 38.1744],
        'MKE': [-87.8966, 42.9472], 'GSP': [-82.2189, 34.8957], 'CAE': [-81.1195, 33.9388],
        'CHS': [-80.0405, 32.8986], 'SAV': [-81.2021, 32.1276], 'MYR': [-78.9283, 33.6797],
        'AVL': [-82.5418, 35.4362], 'GSO': [-79.9373, 36.0978], 'XNA': [-94.3068, 36.2819],
        'TYS': [-83.9940, 35.8110], 'HSV': [-86.7751, 34.6372], 'MOB': [-88.2428, 30.6914],
        'PNS': [-87.1866, 30.4734], 'VPS': [-86.5254, 30.4832], 'ECP': [-85.7954, 30.3417],
        'SRQ': [-82.5545, 27.3954], 'PIE': [-82.6874, 27.9103], 'JAC': [-110.7377, 43.6073],
        'HDN': [-107.2177, 40.4812], 'MTJ': [-107.8938, 38.5098], 'EGE': [-106.9177, 39.6426],
        'ASE': [-106.8687, 39.2232], 'GUC': [-106.9332, 38.5339], 'DRO': [-107.7538, 37.1515]
      };
      const rankMap = new Map((data.pageRanks || []).map(i => [i.name, i.value]));
      const allCodes = new Set();
      (data.routes || []).forEach(r => { allCodes.add(r.source); allCodes.add(r.target); });
      const airportData = Array.from(allCodes).map(code => {
        const coord = AIRPORT_COORDS[code];
        if (!coord) return null;
        const rank = rankMap.get(code) || 0.5;
        return { name: code, value: coord.concat(rank), symbolSize: Math.max(5, Math.min(rank*3, 30)),
                 itemStyle: { color: rank > 5 ? '#e74c3c' : (rank > 2 ? '#f39c12' : '#3498db') } };
      }).filter(x => x);
      const lines = (data.routes || []).map(r => {
        const from = AIRPORT_COORDS[r.source], to = AIRPORT_COORDS[r.target];
        if (!from || !to) return null;
        return { coords: [from, to], lineStyle: { width: Math.max(0.5, r.weight/150), opacity: 0.4 } };
      }).filter(x => x);
      chart.setOption({
        geo: { map: 'USA', roam: true, itemStyle: { areaColor: '#1e2a38', borderColor: '#3a506b' } },
        tooltip: { trigger: 'item' },
        series: [
          { type: 'lines', coordinateSystem: 'geo', data: lines, lineStyle: { color: '#5dade2', curveness: 0.2 } },
          { type: 'scatter', coordinateSystem: 'geo', data: airportData, label: { show: true, formatter: '{b}', position: 'right', fontSize: 10 } }
        ]
      });
      window.addEventListener('resize', () => chart.resize());
    }
    initChart();
  </script>
</body>
</html>
"""

@dataclass
class Job:
    job_id: str; job_name: str; cmd: str; start_ts: float
    pid: int | None = None; return_code: int | None = None; log_file: str | None = None

_jobs: dict[str, Job] = {}; _jobs_lock = threading.Lock()

def _start_job(job_name: str, cmd: str) -> Job:
    job_id = f"{int(time.time())}-{uuid.uuid4().hex[:8]}"
    log_path = os.path.join(JOB_LOG_DIR, f"{job_id}-{job_name}.log")
    job = Job(job_id=job_id, job_name=job_name, cmd=cmd, start_ts=time.time(), log_file=log_path)
    def runner():
        try:
            with open(log_path, "ab", buffering=0) as f:
                p = subprocess.Popen(cmd, shell=True, cwd=JOB_WORKDIR, stdout=f, stderr=subprocess.STDOUT, env=os.environ.copy())
                with _jobs_lock: job.pid = p.pid
                rc = p.wait()
                with _jobs_lock: job.return_code = rc
        except Exception:
            with _jobs_lock: job.return_code = 999
    threading.Thread(target=runner, daemon=True).start()
    with _jobs_lock: _jobs[job_id] = job
    return job

def _b(x: str) -> bytes: return x.encode("utf-8")
def _to_str(v) -> str:
    if v is None: return ""
    if isinstance(v, (bytes, bytearray)): return v.decode("utf-8", errors="ignore")
    return str(v)
def _to_int(v, default=0) -> int:
    try: return int(float(_to_str(v)))
    except: return default
def _to_float(v, default=0.0) -> float:
    try: return float(_to_str(v))
    except: return default

def get_hbase_pool() -> happybase.ConnectionPool:
    pool = getattr(app, "_hbase_pool", None)
    if pool is None:
        pool = happybase.ConnectionPool(size=HBASE_THRIFT_POOL_SIZE, host=HBASE_THRIFT_HOST, port=HBASE_THRIFT_PORT, timeout=HBASE_THRIFT_TIMEOUT_MS)
        app._hbase_pool = pool
    return pool

def get_row(table_name: bytes) -> dict:
    try:
        pool = get_hbase_pool()
        with pool.connection() as conn:
            table = conn.table(table_name)
            return table.row(ROW_LATEST)
    except Exception as e:
        import traceback
        print(f"[HBase] get_row({table_name}) failed: {e}\\n{traceback.format_exc()}")
        return {}

@app.route("/api/metrics")
def api_metrics():
    row = get_row(T_METRICS)
    def cell(q: str): return row.get(CF + b":" + _b(q))
    payload = { "in_air": _to_int(cell("in_air")), "takeoff_5m": _to_int(cell("takeoff_5m")), "landing_5m": _to_int(cell("landing_5m")), "update_ts": _to_int(cell("update_ts"), default=int(time.time() * 1000)) }
    return jsonify(payload)

@app.route("/api/top_routes")
def api_top_routes():
    row = get_row(T_TOP_ROUTES); routes = []
    for i in range(1, 11):
        r = _to_str(row.get(CF + b":" + _b(f"route_{i}")))
        c = _to_int(row.get(CF + b":" + _b(f"count_{i}")))
        if r: routes.append({"route": r, "count": c})
    return jsonify(sorted(routes, key=lambda x: x["count"], reverse=True))

@app.route("/api/delay_rank")
def api_delay_rank():
    row = get_row(T_DELAY_RANK); ranks = []
    for i in range(1, 11):
        f = _to_str(row.get(CF + b":" + _b(f"flight_{i}")))
        if f: ranks.append({ "flightNum": f, "origin": _to_str(row.get(CF + b":" + _b(f"origin_{i}"))), "dest": _to_str(row.get(CF + b":" + _b(f"dest_{i}"))), "depDelay": _to_float(row.get(CF + b":" + _b(f"delay_{i}"))) })
    return jsonify(sorted(ranks, key=lambda x: x["depDelay"], reverse=True))

@app.route("/api/network/status")
def api_network_status():
    p = _find_network_results_path()
    if not p: return jsonify({"ok": False})
    try: return jsonify({"ok": True, "path": p, "mtime": int(os.stat(p).st_mtime * 1000)})
    except: return jsonify({"ok": False})

@app.route("/network")
def network_page():
    p = _find_network_results_path(); data = None
    if p:
        try:
            with open(p, "r", encoding="utf-8") as f: data = json.load(f)
        except: data = None
    return render_template_string(NETWORK_HTML_TEMPLATE, data=data)

@app.route("/api/offline/top_airports")
def api_offline_top_airports():
    return jsonify(_mysql_query("SELECT airport AS name, count FROM top_airports ORDER BY count DESC LIMIT 20"))

@app.route("/api/offline/top_routes")
def api_offline_top_routes():
    return jsonify(_mysql_query("SELECT route, count FROM top_flightsNum ORDER BY count DESC LIMIT 20"))

@app.route("/api/offline/cancellation")
def api_offline_cancellation():
    return jsonify(_mysql_query("SELECT cancellationCode, count FROM cancellation_stats ORDER BY count DESC"))

@app.route("/api/offline/daily_trend")
def api_offline_daily_trend():
    return jsonify(_mysql_query("SELECT DATE_FORMAT(date, '%Y-%m-%d') AS date, count FROM daily_flight_count ORDER BY date ASC"))

@app.route("/api/offline/hourly_trend")
def api_offline_hourly_trend():
    return jsonify(_mysql_query("SELECT hour_of_day, total_flights FROM hourly_flight_trend ORDER BY hour_of_day ASC"))

@app.route("/api/offline/traffic_heatmap")
def api_offline_traffic_heatmap():
    l = int(request.args.get("limit_airports", "30"))
    airports = _mysql_query("SELECT airport_code FROM airport_traffic_heatmap GROUP BY airport_code ORDER BY SUM(total_traffic) DESC LIMIT %s", (l,))
    codes = [r["airport_code"] for r in airports]
    if not codes: return jsonify([])
    placeholders = ",".join(["%s"] * len(codes))
    return jsonify(_mysql_query(f"SELECT airport_code, hour_of_day, total_traffic FROM airport_traffic_heatmap WHERE airport_code IN ({placeholders})", tuple(codes)))

@app.route("/api/compute", methods=["POST"])
def api_compute():
    if not _require_token(): return jsonify({"ok": False}), 401
    body = request.get_json(silent=True) or {}
    job_name = body.get("job", "all").lower()
    cmd = JOB_CMDS.get(job_name) or ""
    if job_name == "all" and not cmd:
        cmd = " && ".join([c for c in [JOB_CMDS.get("offline"), JOB_CMDS.get("traffic"), JOB_CMDS.get("network")] if c])
    if not cmd: return jsonify({"ok": False, "error": "not configured"}), 400
    job = _start_job(job_name, cmd)
    return jsonify({"ok": True, "job_id": job.job_id})

@app.route("/api/compute/<job_id>")
def api_compute_status(job_id: str):
    job = _jobs.get(job_id)
    if not job: return jsonify({"ok": False}), 404
    return jsonify({ "ok": True, "running": job.return_code is None, "return_code": job.return_code, "pid": job.pid })

@app.route("/data/<path:fname>")
def serve_data(fname):
    return send_from_directory(os.path.join(os.path.dirname(__file__), "data"), fname)

@app.route("/")
def index(): return send_from_directory(".", "index.html")

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, threaded=False)
