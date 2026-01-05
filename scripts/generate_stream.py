import time
import random
import csv
import os

# 配置路径
input_csv = '/home/ubuntu/flights_analysis_system/data/flights_2007.csv'
output_log = '/data/stream/flights.log'

# 确保目录存在
os.makedirs(os.path.dirname(output_log), exist_ok=True)

# 飞行中的航班队列 (landing_time, row_data)
in_air_queue = []

def write_to_log(row_data):
    with open(output_log, 'a') as log:
        log.write(','.join(row_data) + '\n')
        log.flush()

print(f"开始模拟实时数据流... 输入: {input_csv}")

with open(input_csv, 'r') as f:
    # 使用 csv.reader 处理，保留原始数组格式以便按索引修改
    reader = csv.reader(f)
    header = next(reader)
  
    for row in reader:
        now = time.time()

        # --- 1. 模拟起飞事件 ---
        # 复制一份数据，将 ArrTime (索引 6) 设为 NA，表示只发生了起飞
        takeoff_row = list(row)
        if len(takeoff_row) > 6:
            takeoff_row[6] = "NA" 
        
        write_to_log(takeoff_row)
        # print(f"Event: TAKEOFF | Flight: {row[9]} | Origin: {row[16]}")

        # --- 2. 计算飞行模拟时长 (5 到 20 秒之间，方便演示观察差异) ---
        # 在真实场景下这应该是几小时，这里缩短以适配 10s 的 Spark Batch
        flight_duration = random.uniform(5, 20)
        landing_time = now + flight_duration
        in_air_queue.append((landing_time, list(row)))

        # --- 3. 检查队列，看看有没有该“降落”的航班 ---
        # 我们每读一行新数据，就顺便清理一下队列里已经到达降落时间的航班
        still_in_air = []
        for l_time, original_row in in_air_queue:
            if now >= l_time:
                # 模拟降落事件：将 DepTime (索引 4) 设为 NA
                landing_row = original_row
                if len(landing_row) > 4:
                    landing_row[4] = "NA"
                
                write_to_log(landing_row)
                # print(f"Event: LANDING | Flight: {original_row[9]} | Dest: {original_row[17]}")
            else:
                still_in_air.append((l_time, original_row))
        
        in_air_queue = still_in_air

        # 控制起飞频率
        time.sleep(0.001) 

        # 偶尔模拟突发大量数据或暂停
        if random.random() < 0.05:
            time.sleep(2)
