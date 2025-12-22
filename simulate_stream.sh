#!/bin/bash

# 模拟流式数据生成脚本
# 将 flights_2007.csv 拆分并逐个移动到 data/stream_input/

SOURCE_FILE="data/flights_2007.csv"
TARGET_DIR="data/stream_input"
TEMP_DIR="data/temp_chunks"

echo ">>> 正在准备数据..."
mkdir -p $TARGET_DIR
mkdir -p $TEMP_DIR

# 清空目标目录
rm -f $TARGET_DIR/*

# 1. 将大文件拆分为小文件 (每个文件 1000 行)
# 保留 header
HEADER=$(head -n 1 $SOURCE_FILE)

# 使用 split 拆分文件 (跳过第一行 header)
tail -n +2 $SOURCE_FILE | split -l 1000 - $TEMP_DIR/chunk_

echo ">>> 数据拆分完成，开始模拟流式推送..."
echo ">>> 请在另一个终端运行 Spark Streaming 程序..."
sleep 3

# 2. 循环移动文件
for file in $TEMP_DIR/*; do
    # 为每个 chunk 添加 header
    filename=$(basename $file)
    echo "$HEADER" > "$TARGET_DIR/$filename.csv"
    cat $file >> "$TARGET_DIR/$filename.csv"
    
    echo ">>> [$(date +%T)] 推送文件: $filename.csv"
    
    # 模拟延迟 (每 3 秒推送一个文件)
    sleep 3
    
    # 演示模式：只推送 5 个文件
    # break
done

echo ">>> 所有数据推送完毕!"
