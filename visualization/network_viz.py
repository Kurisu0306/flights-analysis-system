import json
import os
import sys
from flask import Flask, render_template_string

app = Flask(__name__)

# 寻找数据文件的逻辑
def load_data():
    # 尝试不同的路径寻找 network_results.json
    possible_paths = [
        'data/network_results.json',
        'visualization/data/network_results.json',
        '../data/network_results.json',
        os.path.join(os.path.dirname(__file__), 'data/network_results.json')
    ]
    
    data_path = None
    for path in possible_paths:
        if os.path.exists(path):
            data_path = path
            break
            
    if not data_path:
        return None

    with open(data_path, 'r', encoding='utf-8') as f:
        return json.load(f)

HTML_TEMPLATE = """
<!DOCTYPE html>
<html>
<head>
    <meta charset="utf-8">
    <title>航线网络核心枢纽分析</title>
    <script src="https://cdn.jsdelivr.net/npm/echarts@5.4.3/dist/echarts.min.js"></script>
    <style>
        body { 
            background: #1a1a1a; 
            color: white; 
            margin: 0; 
            padding: 0; 
            font-family: "Microsoft YaHei", sans-serif; 
            display: flex;
            flex-direction: column;
            height: 100vh;
        }
        header {
            padding: 15px;
            text-align: center;
            background: #2c3e50;
            box-shadow: 0 2px 5px rgba(0,0,0,0.2);
        }
        h1 { margin: 0; font-size: 24px; }
        .subtitle { color: #bdc3c7; font-size: 14px; margin-top: 5px; }
        #main-container {
            flex: 1;
            padding: 20px;
            display: flex;
            justify-content: center;
            align-items: center;
        }
        #networkChart { 
            width: 100%; 
            height: 100%; 
            background: #262626; 
            border-radius: 8px; 
            box-shadow: 0 0 20px rgba(0,0,0,0.3);
        }
    </style>
</head>
<body>
    <header>
        <h1>✈️ 航线网络核心枢纽分析</h1>
        <div class="subtitle">基于 Spark GraphX 的 PageRank 与度中心性计算</div>
    </header>
    
    <div id="main-container">
        <div id="networkChart"></div>
    </div>

    <script>
        // 从后端注入的数据
        const data = {{ data | tojson }};

        if (!data) {
            document.getElementById('networkChart').innerHTML = '<h3 style="text-align:center; padding-top: 200px; color: #e74c3c;">未找到数据文件 (network_results.json)<br>请先运行 Spark GraphX 分析任务</h3>';
        } else {
            const chart = echarts.init(document.getElementById('networkChart'), 'dark');
            
            // --- 数据处理逻辑 ---
            
            // 1. 准备 PageRank 映射
            const rankMap = new Map(data.pageRanks.map(i => [i.name, i.value]));
            
            // 2. 提取所有涉及的机场节点
            const allAirports = new Set();
            data.routes.forEach(r => { allAirports.add(r.source); allAirports.add(r.target); });
            data.hubs.forEach(h => allAirports.add(h.name));
            
            // 3. 生成节点对象
            const nodes = Array.from(allAirports).map(code => {
                const rank = rankMap.get(code) || 0.5;
                // 归一化大小，避免过大或过小
                const symbolSize = Math.max(15, Math.min(rank * 5, 60)); 
                
                return {
                    name: code,
                    value: rank.toFixed(4),
                    symbolSize: symbolSize,
                    draggable: true,
                    label: { show: symbolSize > 20 }, // 只在较大节点显示标签
                    itemStyle: {
                        color: rank > 5 ? '#e74c3c' : (rank > 2 ? '#e67e22' : '#3498db')
                    },
                    category: rank > 5 ? 0 : (rank > 2 ? 1 : 2)
                };
            });

            // 4. 生成边对象
            const links = data.routes.map(r => ({
                source: r.source,
                target: r.target,
                value: r.weight,
                lineStyle: { 
                    width: Math.max(1, Math.min(r.weight / 50, 5)),
                    curveness: 0.2,
                    opacity: 0.6
                }
            }));

            // 5. 配置项
            const option = {
                title: { 
                    text: 'Top 繁忙航线与核心枢纽', 
                    subtext: '节点大小=PageRank影响力, 连线粗细=航班频次',
                    left: 'left',
                    top: '10px',
                    left: '10px'
                },
                tooltip: {
                    trigger: 'item',
                    formatter: function(params) {
                        if (params.dataType === 'node') {
                            return `机场: ${params.name}<br>PageRank: ${params.value}`;
                        } else {
                            return `${params.data.source} -> ${params.data.target}<br>航班频次: ${params.value}`;
                        }
                    }
                },
                legend: {
                    data: ['核心枢纽', '主要机场', '支线机场'],
                    top: '10px',
                    right: '10px'
                },
                categories: [
                    { name: '核心枢纽' },
                    { name: '主要机场' },
                    { name: '支线机场' }
                ],
                series: [{
                    type: 'graph',
                    layout: 'force',
                    data: nodes,
                    links: links,
                    categories: [
                        { name: '核心枢纽' },
                        { name: '主要机场' },
                        { name: '支线机场' }
                    ],
                    roam: true,
                    label: {
                        position: 'right',
                        formatter: '{b}'
                    },
                    force: {
                        repulsion: 300,
                        edgeLength: [50, 200],
                        gravity: 0.1
                    },
                    lineStyle: {
                        color: 'source',
                        curveness: 0.3
                    },
                    emphasis: {
                        focus: 'adjacency',
                        lineStyle: {
                            width: 10
                        }
                    }
                }]
            };

            chart.setOption(option);
            
            window.addEventListener('resize', () => chart.resize());
        }
    </script>
</body>
</html>
"""

@app.route('/')
def index():
    data = load_data()
    return render_template_string(HTML_TEMPLATE, data=data)

if __name__ == '__main__':
    print("启动航线网络可视化服务...")
    print("请在浏览器访问: http://localhost:5001")
    app.run(host='0.0.0.0', port=5001, debug=True)
