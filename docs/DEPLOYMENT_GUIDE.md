# 航班数据统计分析系统 - 完整部署运维手册

## 目录

1. [系统架构概览](#1-系统架构概览)
2. [环境准备与组件安装](#2-环境准备与组件安装)
3. [离线链路部署](#3-离线链路部署)
4. [实时链路部署](#4-实时链路部署)
5. [Web可视化层部署](#5-web可视化层部署)

---

## 1. 系统架构概览

### 1.1 整体架构图

```
┌─────────────────────────────────────────────────────────────────┐
│                         离线链路 (Batch)                          │
├─────────────────────────────────────────────────────────────────┤
│  CSV数据 → Flume → HDFS → Spark → HBase/Hive → Spark SQL →     │
│  MySQL → SpringBoot + ECharts                                   │
└─────────────────────────────────────────────────────────────────┘

┌──────────────────────────────────────────────────────────────────────────┐
│                           实时链路 (Streaming)                            │
├──────────────────────────────────────────────────────────────────────────┤
│  实时日志 → Flume → Kafka → Spark Streaming → HBase → Flask(HappyBase) → │
│  ECharts（在线实时大屏）                                                   │
└──────────────────────────────────────────────────────────────────────────┘
```

### 1.2 技术栈清单

| 组件          | 版本建议    | 用途              |
| ------------- | ----------- | ----------------- |
| Hadoop (HDFS) | 3.3.x       | 分布式存储        |
| HBase         | 2.4.x       | NoSQL 数据库      |
| Hive          | 3.1.x       | 数据仓库 SQL 查询 |
| Kafka         | 2.8.x / 3.x | 消息队列          |
| Zookeeper     | 3.7.x       | 分布式协调        |
| Flume         | 1.9.x       | 数据采集          |
| Spark         | 3.2.x       | 批处理 + 流处理   |
| MySQL         | 8.0.x       | 关系型数据库      |
| Java          | 8 / 11      | 运行环境          |
| Scala         | 2.12.x      | Spark 开发语言    |
| SpringBoot    | 2.7.x       | Web 后端          |
| Maven         | 3.8.x       | 项目构建          |

---

## 2. 环境准备与组件安装

### 2.1 服务器规划（最小配置）

**单机伪分布式（学习/测试）**：

- 1 台 Linux 服务器（CentOS 7/Ubuntu 20.04）
- 配置：4核 CPU + 8GB RAM + 100GB 磁盘
- 主机名：node1

**生产环境（推荐）**：

- 3 台服务器（node1, node2, node3）
- 配置：8核 CPU + 16GB RAM + 500GB 磁盘
- node1: NameNode + HMaster + Kafka Broker
- node2/node3: DataNode + RegionServer + Kafka Broker

### 2.2 基础环境配置

#### 2.2.1 操作系统准备（所有节点）

```bash
# 1. 关闭防火墙（测试环境）
sudo ufw disable

# 2. （可选）降低 AppArmor 限制以便安装调试
sudo systemctl stop apparmor
sudo systemctl disable apparmor

# 3. 配置主机名与 hosts
sudo hostnamectl set-hostname node1
sudo vim /etc/hosts
# 添加：
127.0.0.1 node1
# 单机测试应该用不到
# 192.168.1.101 node1
# 192.168.1.102 node2
# 192.168.1.103 node3

# 4. 配置 SSH 免密登录
ssh-keygen -t rsa -P '' -f ~/.ssh/id_rsa
ssh-copy-id node1
# ssh-copy-id node2
# ssh-copy-id node3

# 5. 时间同步
sudo apt update
sudo apt install -y chrony
sudo systemctl start chrony
sudo systemctl enable chrony
# 验证时间同步状态
timedatectl status
```

#### 2.2.2 安装 Java 8

```bash
sudo apt update
sudo apt install -y openjdk-8-jdk

# 配置环境变量（注意：JAVA_HOME应指向JDK根目录，不是bin目录）
# 根据实际安装路径调整，常见路径：
# Ubuntu/Debian: /usr/lib/jvm/java-8-openjdk-amd64 或 /usr/lib/jvm/java-1.8.0-openjdk-amd64
# ARM架构: /usr/lib/jvm/java-8-openjdk-arm64 或 /usr/lib/jvm/java-1.8.0-openjdk-arm64
# 使用以下命令查找实际路径：
# update-alternatives --list java | head -1 | sed 's|/bin/java||'
JAVA_HOME_PATH=$(update-alternatives --list java | head -1 | sed 's|/bin/java||' || echo "/usr/lib/jvm/java-8-openjdk-amd64") # 如果不是arm64的版本一定要确认java_home路径是否正确，否则后面无法进行
echo "export JAVA_HOME=$JAVA_HOME_PATH" >> ~/.bashrc
echo 'export PATH=$JAVA_HOME/bin:$PATH' >> ~/.bashrc
source ~/.bashrc

# 验证
java -version
```

### 2.3 Hadoop (HDFS) 安装

```bash
# 1. 下载并解压
cd /opt
sudo wget https://archive.apache.org/dist/hadoop/common/hadoop-3.3.1/hadoop-3.3.1.tar.gz
sudo tar -zxvf hadoop-3.3.1.tar.gz
sudo mv hadoop-3.3.1 hadoop
sudo chown -R $USER:$USER /opt/hadoop

# 2. 配置环境变量
echo 'export HADOOP_HOME=/opt/hadoop' >> ~/.bashrc
echo 'export PATH=$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH' >> ~/.bashrc
source ~/.bashrc

# 3. 配置 Hadoop
cd $HADOOP_HOME/etc/hadoop

# 编辑 hadoop-env.sh（使用与系统环境变量一致的JAVA_HOME）
echo "export JAVA_HOME=$JAVA_HOME" >> hadoop-env.sh

# 编辑 core-site.xml
cat > core-site.xml << 'EOF'
<configuration>
  <property>
    <name>fs.defaultFS</name>
    <value>hdfs://node1:8020</value>
  </property>
  <property>
    <name>hadoop.tmp.dir</name>
    <value>/opt/hadoop/tmp</value>
  </property>
</configuration>
EOF

# 编辑 hdfs-site.xml（单机伪分布式）
cat > hdfs-site.xml << 'EOF'
<configuration>
  <property>
    <name>dfs.replication</name>
    <value>1</value>
  </property>
  <property>
    <name>dfs.namenode.name.dir</name>
    <value>/opt/hadoop/data/namenode</value>
  </property>
  <property>
    <name>dfs.datanode.data.dir</name>
    <value>/opt/hadoop/data/datanode</value>
  </property>
</configuration>
EOF

# 编辑 workers
echo "node1" > workers

# 4. 格式化 NameNode（只执行一次，别手贱，否则后面会报错）
hdfs namenode -format

# 5. 启动 HDFS
start-dfs.sh

# 6. 验证
jps  # 应该看到 NameNode, DataNode, SecondaryNameNode
hdfs dfs -ls /
# 浏览器访问 http://node1:9870
```

### 2.3.1 YARN（必装：Spark on YARN 需要）

> 你如果 `spark-submit --master yarn` 报错/一直重试，大概率就是 **YARN 没启动** 或 **ResourceManager 地址没配对**。  
> 单机伪分布式最小配置如下（都在 `$HADOOP_HOME/etc/hadoop` 目录）。

```bash
cd $HADOOP_HOME/etc/hadoop

# 1) mapred-site.xml（让 MapReduce 跑在 YARN 上，Spark on YARN 常用到）
cp mapred-site.xml.template mapred-site.xml
cat > mapred-site.xml << 'EOF'
<configuration>
  <property>
    <name>mapreduce.framework.name</name>
    <value>yarn</value>
  </property>
</configuration>
EOF

# 2) yarn-site.xml（指定 ResourceManager 在 node1，并开启 shuffle）
cat > yarn-site.xml << 'EOF'
<configuration>
  <property>
    <name>yarn.resourcemanager.hostname</name>
    <value>node1</value>
  </property>
  <property>
    <name>yarn.nodemanager.aux-services</name>
    <value>mapreduce_shuffle</value>
  </property>
</configuration>
EOF

# 3) 启动 YARN
start-yarn.sh

# 4) 验证
jps  # 应该看到 ResourceManager, NodeManager
yarn node -list
# 浏览器访问 http://node1:8088  （YARN ResourceManager UI）
```

> 如果你看到 RM 连接到 `0.0.0.0:8032`，说明 `yarn.resourcemanager.hostname` 没生效或 `node1` 解析有问题：  
> 确保 `/etc/hosts` 里有 `127.0.0.1 node1`（单机部署推荐），并 `source ~/.bashrc` / 重新打开终端后再试。

### 2.4 HBase 安装

```bash
# 1. 安装 Zookeeper（HBase 依赖）
cd /opt
sudo wget https://archive.apache.org/dist/zookeeper/zookeeper-3.7.1/apache-zookeeper-3.7.1-bin.tar.gz
sudo tar -zxvf apache-zookeeper-3.7.1-bin.tar.gz
sudo mv apache-zookeeper-3.7.1-bin zookeeper
sudo chown -R $USER:$USER /opt/zookeeper

echo 'export ZOOKEEPER_HOME=/opt/zookeeper' >> ~/.bashrc
echo 'export PATH=$ZOOKEEPER_HOME/bin:$PATH' >> ~/.bashrc
source ~/.bashrc

cp $ZOOKEEPER_HOME/conf/zoo_sample.cfg $ZOOKEEPER_HOME/conf/zoo.cfg
mkdir -p /opt/zookeeper/data
sed -i 's|dataDir=/tmp/zookeeper|dataDir=/opt/zookeeper/data|g' $ZOOKEEPER_HOME/conf/zoo.cfg

zkServer.sh start
zkServer.sh status

# 2. 安装 HBase
cd /opt
sudo wget https://archive.apache.org/dist/hbase/2.4.13/hbase-2.4.13-bin.tar.gz
sudo tar -zxvf hbase-2.4.13-bin.tar.gz
sudo mv hbase-2.4.13 hbase
sudo chown -R $USER:$USER /opt/hbase

echo 'export HBASE_HOME=/opt/hbase' >> ~/.bashrc
echo 'export PATH=$HBASE_HOME/bin:$PATH' >> ~/.bashrc
source ~/.bashrc

# 配置 HBase
cd $HBASE_HOME/conf

cat > hbase-site.xml << 'EOF'
<configuration>
  <property>
    <name>hbase.rootdir</name>
    <value>hdfs://node1:8020/hbase</value>
  </property>
  <property>
    <name>hbase.cluster.distributed</name>
    <value>true</value>
  </property>
  <property>
    <name>hbase.zookeeper.quorum</name>
    <value>node1</value>
  </property>
  <property>
  <name>hbase.wal.provider</name>
  <value>filesystem</value>
  </property>
</configuration>
EOF

echo "export JAVA_HOME=$JAVA_HOME" >> hbase-env.sh
echo "export HBASE_MANAGES_ZK=false" >> hbase-env.sh

# 启动 HBase
start-hbase.sh

# 验证
jps  # 应该看到 HMaster, HRegionServer
hbase shell
# 在 shell 中执行: list
# 浏览器访问 http://node1:16010
```


### 2.5 Kafka 安装 （offline其实不需要用到）

```bash
cd /opt
sudo wget https://archive.apache.org/dist/kafka/2.8.2/kafka_2.12-2.8.2.tgz
sudo tar -zxvf kafka_2.12-2.8.2.tgz
sudo mv kafka_2.12-2.8.2 kafka
sudo chown -R $USER:$USER /opt/kafka

echo 'export KAFKA_HOME=/opt/kafka' >> ~/.bashrc
echo 'export PATH=$KAFKA_HOME/bin:$PATH' >> ~/.bashrc
source ~/.bashrc

# 配置 Kafka
cd $KAFKA_HOME/config
# 修改 server.properties
sed -i 's|log.dirs=/tmp/kafka-logs|log.dirs=/opt/kafka/logs|g' server.properties
sed -i 's|zookeeper.connect=localhost:2181|zookeeper.connect=node1:2181|g' server.properties

# 启动 Kafka
kafka-server-start.sh -daemon $KAFKA_HOME/config/server.properties

# 验证
jps  # 应该看到 Kafka
kafka-topics.sh --list --bootstrap-server node1:9092
```

### 2.6 Flume 安装 （offline直接用hdfs传文件就行，这里安装为后面在线准备）

```bash
cd /opt
sudo wget https://archive.apache.org/dist/flume/1.9.0/apache-flume-1.9.0-bin.tar.gz
sudo tar -zxvf apache-flume-1.9.0-bin.tar.gz
sudo mv apache-flume-1.9.0-bin flume
sudo chown -R $USER:$USER /opt/flume

echo 'export FLUME_HOME=/opt/flume' >> ~/.bashrc
echo 'export PATH=$FLUME_HOME/bin:$PATH' >> ~/.bashrc
source ~/.bashrc

cd $FLUME_HOME/conf
cp flume-env.sh.template flume-env.sh
echo "export JAVA_HOME=$JAVA_HOME" >> flume-env.sh

# 验证
flume-ng version
```

### 2.7 Spark 安装

```bash
cd /opt
sudo wget https://archive.apache.org/dist/spark/spark-3.2.4/spark-3.2.4-bin-hadoop3.2.tgz
sudo tar -zxvf spark-3.2.4-bin-hadoop3.2.tgz
sudo mv spark-3.2.4-bin-hadoop3.2 spark
sudo chown -R $USER:$USER /opt/spark

echo 'export SPARK_HOME=/opt/spark' >> ~/.bashrc
echo 'export PATH=$SPARK_HOME/bin:$PATH' >> ~/.bashrc
source ~/.bashrc

cd $SPARK_HOME/conf
cp spark-env.sh.template spark-env.sh
echo "export JAVA_HOME=$JAVA_HOME" >> spark-env.sh
echo 'export HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop' >> spark-env.sh
echo 'export SPARK_MASTER_HOST=node1' >> spark-env.sh

# 验证
spark-shell --version
```

### 2.8 MySQL 安装

```bash
sudo apt update
sudo apt install -y mysql-server
sudo systemctl start mysql
sudo systemctl enable mysql

# 初始化
sudo mysql_secure_installation

# 创建数据库和用户
mysql -u root -p
```
```sql
CREATE DATABASE flights DEFAULT CHARSET utf8mb4;
CREATE USER 'hadoop'@'%' IDENTIFIED BY 'pkusse2025';
GRANT ALL PRIVILEGES ON flights.* TO 'hadoop'@'%';
FLUSH PRIVILEGES;
EXIT;
```

### 2.9 Hive 安装（可选，我暂时没装）

```bash
cd /opt
sudo wget https://archive.apache.org/dist/hive/hive-3.1.3/apache-hive-3.1.3-bin.tar.gz
sudo tar -zxvf apache-hive-3.1.3-bin.tar.gz
sudo mv apache-hive-3.1.3-bin hive
sudo chown -R $USER:$USER /opt/hive

echo 'export HIVE_HOME=/opt/hive' >> ~/.bashrc
echo 'export PATH=$HIVE_HOME/bin:$PATH' >> ~/.bashrc
source ~/.bashrc

cd $HIVE_HOME/conf
cp hive-env.sh.template hive-env.sh
echo 'export HADOOP_HOME=/opt/hadoop' >> hive-env.sh

# 配置 hive-site.xml
cat > hive-site.xml << 'EOF'
<configuration>
  <property>
    <name>javax.jdo.option.ConnectionURL</name>
    <value>jdbc:mysql://node1:3306/hive?createDatabaseIfNotExist=true&useSSL=false</value>
  </property>
  <property>
    <name>javax.jdo.option.ConnectionDriverName</name>
    <value>com.mysql.cj.jdbc.Driver</value>
  </property>
  <property>
    <name>javax.jdo.option.ConnectionUserName</name>
    <value>root</value>
  </property>
  <property>
    <name>javax.jdo.option.ConnectionPassword</name>
    <value>hadoop</value>
  </property>
</configuration>
EOF

# 下载 MySQL 驱动（版本可根据需要调整，建议8.0.28+）
wget https://repo1.maven.org/maven2/mysql/mysql-connector-java/8.0.33/mysql-connector-java-8.0.33.jar -P $HIVE_HOME/lib/

# 初始化 Hive 元数据
schematool -dbType mysql -initSchema

# 启动 Hive
hive
```

---

## 3. 离线链路部署
具体启动顺序 - [参考附录 A](#a-完整启动顺序脚本)
### 3.0 上传航班数据
把航班数据CSV传到项目的`data`目录
### 3.1 准备数据目录

```bash
# 在所有节点创建数据目录
sudo mkdir -p /data/flights
sudo mkdir -p /var/flume/checkpoint/flights-hdfs
sudo mkdir -p /var/flume/data/flights-hdfs
sudo chown -R $USER:$USER /data /var/flume

```

### 3.2 初始化 HBase 表

```bash
# 注意先启动zookeeper再启动hbase
# zkServer.sh start
# zkServer.sh status
# start-hbase.sh
# jps  # 应该看到 HMaster, HRegionServer
hbase shell
```

```sql
create 'flights', 'info'
list
describe 'flights'
exit
```

### 3.3 初始化 MySQL 表

```bash
# 根据实际项目路径和mysql账号密码调整，我这里用的root用户,按照上面流程应该用hadoop用户
cd /home/ubuntu/flights_analysis_system/offline/sql
mysql -u root -p flights < mysql_tables.sql
```

验证：

```bash
mysql -u root -p
use flights;
show tables;
```

### 3.4 配置并启动 Flume（HDFS 采集）

#### HDFS上传（已验证） 
**注意！！！由于Flume上传的文件是没有header的数据切片，似乎无法兼容目前的scala代码，这里先直接用hdfs传一个csv文件进去，等后面做在线的时候再改成Flume上传**

调试的时候最好对flights_2007.csv截取一下，方便调试（否则可能爆存储。。。）

cd /home/ubuntu/flights_analysis_system/data

```bash
head -n 100001 flights_2007.csv > flights_2007_small.csv
hdfs dfs -put flights_2007_small.csv /flights/raw
```

上传完成后查看hdfs是否有对应文件
```
hdfs dfs -ls /flights/raw
```
完成后直接**结束3.4节**，进入3.5节



#### 原始Flume上传（未验证）


```bash
# 复制配置文件（根据实际项目路径调整）
cp /home/ubuntu/flights_analysis_system/offline/conf/flume-hdfs.conf $FLUME_HOME/conf/

# 启动 Flume Agent
flume-ng agent \
  --conf $FLUME_HOME/conf \
  --conf-file $FLUME_HOME/conf/flume-hdfs.conf \
  --name a1 \
  -Dflume.root.logger=INFO,console
```

验证数据已写入 HDFS：

```bash
hdfs dfs -ls /flights/raw
hdfs dfs -cat /flights/raw/flights.* | head -20
```

### 3.5 编译 Spark 作业

用vscode的maven插件创建一个 Maven 项目（flights文件夹），修改依赖pom.xml：

```xml
<properties>
  <maven.compiler.source>1.8</maven.compiler.source>
  <maven.compiler.target>1.8</maven.compiler.target>
  <scala.version>2.12</scala.version>
  <spark.version>3.2.4</spark.version>
</properties>

<dependencies>
  <dependency>
    <groupId>org.apache.spark</groupId>
    <artifactId>spark-core_${scala.version}</artifactId>
    <version>${spark.version}</version>
  </dependency>
  <dependency>
    <groupId>org.apache.spark</groupId>
    <artifactId>spark-sql_${scala.version}</artifactId>
    <version>${spark.version}</version>
  </dependency>
  <dependency>
    <groupId>org.apache.hbase</groupId>
    <artifactId>hbase-client</artifactId>
    <version>2.4.13</version>
  </dependency>
  <dependency>
    <groupId>org.apache.hbase</groupId>
    <artifactId>hbase-mapreduce</artifactId>
    <version>2.4.13</version>
  </dependency>
  <dependency>
    <groupId>mysql</groupId>
    <artifactId>mysql-connector-java</artifactId>
    <version>8.0.33</version>
  </dependency>
</dependencies>

<build>
  <plugins>
    <!-- Scala编译插件 -->
    <plugin>
      <groupId>net.alchim31.maven</groupId>
      <artifactId>scala-maven-plugin</artifactId>
      <version>4.8.1</version>
      <executions>
        <execution>
          <goals>
            <goal>compile</goal>
            <goal>testCompile</goal>
          </goals>
        </execution>
      </executions>
    </plugin>
    <!-- 打包包含依赖的jar -->
    <plugin>
      <groupId>org.apache.maven.plugins</groupId>
      <artifactId>maven-assembly-plugin</artifactId>
      <version>3.3.0</version>
      <configuration>
        <descriptorRefs>
          <descriptorRef>jar-with-dependencies</descriptorRef>
        </descriptorRefs>
      </configuration>
      <executions>
        <execution>
          <id>make-assembly</id>
          <phase>package</phase>
          <goals>
            <goal>single</goal>
          </goals>
        </execution>
      </executions>
    </plugin>
  </plugins>
</build>
```

将 `flights_analysis_system/offline/spark/*.scala` 文件复制到项目 `src/main/scala` 目录（实际上已经移动过去了，可以不用管，以后scala就在src里修改）。
**注意**：确保 `pom.xml` 包含以下配置：

1. **Java版本**：至少Java 8（Spark 3.2.4要求）
2. **Scala编译插件**：用于编译Scala代码
3. **打包插件**：用于生成包含依赖的jar

然后打包：

```bash
mvn clean package -DskipTests # 速度慢配置maven阿里镜像
```

生成的jar文件位于 `target/flights-1.0-SNAPSHOT.jar`，如果使用 `maven-assembly-plugin` 或 `maven-shade-plugin`，会生成 `flights-1.0-SNAPSHOT-jar-with-dependencies.jar`，后面默认使用依赖全的这个jar包

### 3.6 运行 Spark 作业

#### 3.6.1 HDFS → HBase

```bash

JAR_FILE=/home/ubuntu/flights_analysis_system/target/flights-1.0-SNAPSHOT-jar-with-dependencies.jar # mvn打的jar包路径

spark-submit \
  --class org.example.flights.offline.SparkHdfsToHBase \
  --master yarn \ 
  --deploy-mode cluster \
  --driver-memory 2g \
  --executor-memory 4g \
  --executor-cores 2 \
  --num-executors 3 \
  --jars $HBASE_HOME/lib/hbase-client-2.4.13.jar,$HBASE_HOME/lib/hbase-mapreduce-2.4.13.jar \
  $JAR_FILE \
  /flights/raw \
  flights

  # 如果报错尝试把--master yarn改成--master local[*]，原因未知。。。
```

验证：

```bash
sleep 15 # 等待spark传数据
hbase shell
scan 'flights', {LIMIT => 10}
```

#### 3.6.2 HBase → MySQL（离线指标计算）

```bash
JAR_FILE=/home/ubuntu/flights_analysis_system/target/flights-1.0-SNAPSHOT-jar-with-dependencies.jar # mvn打的jar包路径

spark-submit \
  --class org.example.flights.offline.SparkHBaseToMySQL \
  --master yarn \
  --deploy-mode cluster \
  --driver-memory 2g \
  --executor-memory 4g \
  --jars $HBASE_HOME/lib/hbase-client-2.4.13.jar,$HBASE_HOME/lib/hbase-mapreduce-2.4.13.jar \
  $JAR_FILE

  # 如果报错尝试把--master yarn改成--master local[*]，原因未知。。。
```

验证：

```bash
mysql -u root -p
use flights;
SELECT * FROM airportsNum;
SELECT * FROM top_airports LIMIT 10;
SELECT * FROM top_flightsNum LIMIT 10;
SELECT * FROM longest_flights LIMIT 5;
SELECT * FROM cancellation_stats;
SELECT * FROM daily_flight_count LIMIT 10;
```

至此离线部分完成，相关数据都在SQL里

### 3.7 Hive 外部表（没验证过，先不管）

```bash
# 根据实际项目路径调整
hive -f /home/ubuntu/flights_analysis_system/offline/sql/hive_external_table.sql
```

验证：

```bash
hive
use flights;
show tables;
SELECT * FROM flights_text LIMIT 10;
```

---

## 4. 实时链路部署

### 4.1 准备实时数据流

```bash
# 创建实时日志目录
sudo mkdir -p /data/stream
sudo chown -R $USER:$USER /data/stream

# 模拟实时数据生成脚本（Python）
cat > /data/stream/generate_stream.py << 'EOF'
import time
import random
import csv

with open('/path/to/flights_2007.csv', 'r') as f:
    reader = csv.reader(f)
    header = next(reader)
  
    with open('/data/stream/flights.log', 'a') as log:
        for row in reader:
            log.write(','.join(row) + '\n')
            log.flush()
            time.sleep(0.1)  # 每 100ms 写入一条
            if random.random() < 0.01:
                time.sleep(1)  # 偶尔暂停模拟真实场景
EOF

# 后台运行
nohup python3 /data/stream/generate_stream.py &
```

### 4.2 创建 Kafka Topic

```bash
kafka-topics.sh --create \
  --bootstrap-server node1:9092 \
  --replication-factor 1 \
  --partitions 3 \
  --topic flights_stream

# 验证
kafka-topics.sh --list --bootstrap-server node1:9092
```

### 4.3 启动 Flume（Kafka 采集）

```bash
# 复制配置（根据实际项目路径调整）
cp /home/ubuntu/flights_analysis_system/streaming/conf/flume-kafka.conf $FLUME_HOME/conf/

# 启动
flume-ng agent \
  --conf $FLUME_HOME/conf \
  --conf-file $FLUME_HOME/conf/flume-kafka.conf \
  --name agent \
  -Dflume.root.logger=INFO,console
```

验证数据进入 Kafka：

```bash
kafka-console-consumer.sh \
  --bootstrap-server node1:9092 \
  --topic flights_stream \
  --from-beginning \
  --max-messages 10
```

### 4.4 创建实时表（HBase）

实时链路不再写 MySQL，改为写入 HBase（用于态势感知大屏读取）。

#### 4.4.1 创建 HBase 表（一次性）

```bash
hbase shell
```

```sql
# 说明：三个表都只用一个列族 d（dashboard）
create 'stream_metrics', 'd'       # 指标：在飞/起降（窗口）/更新时间
create 'stream_top_routes', 'd'    # 热门航线 Top10（每批次覆盖 latest 行）
create 'stream_delay_rank', 'd'    # 延误排行 Top10（每批次覆盖 latest 行）
list
exit
```

#### 4.4.2 启动 HBase Thrift（HappyBase 需要）

HappyBase 通过 Thrift 访问 HBase（默认端口 9090）。

```bash
# 若你是单机伪分布式：在 node1 上执行即可
hbase-daemon.sh start thrift

# 验证端口（可选）
ss -lntp | grep 9090 || true
```

### 4.5 运行 Spark Streaming（实时结果写入 HBase）

```bash
# 注意：代码使用的是旧的Spark Streaming API (spark-streaming-kafka-0-10)
# 如果使用Structured Streaming，则使用 spark-sql-kafka-0-10

# 说明：这里用的 jar 和离线作业是同一个（同一个工程打包），通过 --class 选择运行流式入口类
# 如果你刚把流式代码放进 src/main/scala，记得先重新打包一次（生成/更新 target 下的 jar）
# mvn clean package -DskipTests

# Spark Streaming 窗口算子需要 checkpoint（代码默认写 HDFS：hdfs:///flights/checkpoints/streaming）
hdfs dfs -mkdir -p /flights/checkpoints/streaming || true

JAR_FILE=/home/ubuntu/flights_analysis_system/target/flights-1.0-SNAPSHOT-jar-with-dependencies.jar
spark-submit \
  --class org.example.flights.streaming.SparkStreamingFlights \
  --master yarn \
  --deploy-mode cluster \
  --driver-memory 512m \
  --executor-memory 512m \
  $JAR_FILE
```

验证：

```bash
hbase shell

# 指标（在飞/5分钟起降）
get 'stream_metrics', 'latest'

# 热门航线 Top10
get 'stream_top_routes', 'latest'

# 延误排行 Top10
get 'stream_delay_rank', 'latest'
```

---

## 5. Web可视化层部署（Python + Flask + HappyBase + ECharts）

### 5.1 后端（Flask）

`requirements.txt`：
```
flask==3.0.0
flask-cors==4.0.0
happybase==1.2.0        # 通过 Thrift 读取 HBase（实时大屏）
pymysql==1.1.0          # 读取 MySQL（离线统计/时空分析结果）
```

`visualization/app.py` 已提供示例，核心逻辑：
- `/api/metrics`：读取 HBase `stream_metrics:latest`（在飞/5分钟起降/更新时间）
- `/api/top_routes`：读取 HBase `stream_top_routes:latest`（热门航线 Top10）
- `/api/delay_rank`：读取 HBase `stream_delay_rank:latest`（延误排行 Top10）
- `/api/offline/*`：读取 MySQL 离线结果（统计 + 时空分析）
  - `/api/offline/top_airports`（表：`top_airports`）
  - `/api/offline/top_routes`（表：`top_flightsNum`）
  - `/api/offline/cancellation`（表：`cancellation_stats`）
  - `/api/offline/daily_trend`（表：`daily_flight_count`）
  - `/api/offline/traffic_heatmap`（表：`airport_traffic_heatmap`，默认 Top30 机场）
  - `/api/offline/hourly_trend`（表：`hourly_flight_trend`）
- `/network`：航线网络可视化（读取 `network_results.json`，作为一个独立页面嵌入主界面 Tab）
- `/api/compute`：手动触发计算任务（后台执行命令，返回 job_id；可选令牌保护）
- `/api/compute/<job_id>`：查询任务状态（running/return_code/log_file）

启动：
```bash
cd visualization
pip install -r requirements.txt

# 若 Thrift 不在 node1，可通过环境变量指定：
# export HBASE_THRIFT_HOST=node1
# export HBASE_THRIFT_PORT=9090

# 若需要展示离线/时空分析结果（MySQL），配置：
# export MYSQL_HOST=node1
# export MYSQL_PORT=3306
# export MYSQL_USER=hadoop
# export MYSQL_PASSWORD=pkusse2025
# export MYSQL_DB=flights

# 若需要启用“手动计算”按钮（推荐设置令牌）：
# export FLIGHTS_COMPUTE_TOKEN='your_token'
# export FLIGHTS_JOB_WORKDIR=/home/ubuntu/flights_analysis_system
# export FLIGHTS_JOB_LOG_DIR=/home/ubuntu/flights_analysis_system/logs
# 你可以按需配置 1 个或多个计算命令（示例仅演示格式，命令需按你集群实际情况填写）：
# export FLIGHTS_JOB_ALL_CMD='bash scripts/run_all_offline.sh'
# export FLIGHTS_JOB_OFFLINE_CMD='bash scripts/run_offline_stats.sh'
# export FLIGHTS_JOB_TRAFFIC_CMD='bash scripts/run_spatio_temporal.sh'
# export FLIGHTS_JOB_NETWORK_CMD='bash scripts/run_network_analysis.sh'

python app.py   # 默认 0.0.0.0:5000
```

### 5.2 前端（ECharts）

`visualization/index.html` 已升级为多 Tab 界面（首页默认“在线实时”）：
- **在线实时（首页）**：实时 KPI + 热门航线 + 延误预警（默认每 10 秒刷新）
- **离线统计**：Top 机场/航线、取消原因、每日趋势（默认每 60 秒刷新）
- **时空分析**：机场×时段热力图、全网小时峰谷趋势（默认每 60 秒刷新）
- **航线网络**：GraphX 网络分析结果（`/network` 页面嵌入）
- 顶部提供两个按钮：
  - **立即刷新**：刷新当前 Tab
  - **手动计算**：调用 `/api/compute` 启动后台计算任务；若启用了 `FLIGHTS_COMPUTE_TOKEN`，首次点击会提示输入令牌并保存在浏览器本地存储

打开方式：
```bash
# 推荐：直接访问 Flask（会返回同目录 index.html）
http://node1:5000/

# 也可以浏览器直接打开本地文件（file://），此时默认请求 http://localhost:5000
file:///home/ubuntu/flights_analysis_system/visualization/index.html
```

---

## 附录

### A. 完整启动顺序脚本

```bash
#!/bin/bash
# start-all-services.sh

echo "=== 启动 Zookeeper ==="
zkServer.sh start

echo "=== 启动 HDFS ==="
start-dfs.sh

echo "=== 启动 HBase ==="
start-hbase.sh

echo "=== 启动 Kafka（离线不需要） ==="
kafka-server-start.sh -daemon $KAFKA_HOME/config/server.properties

echo "=== 启动 MySQL ==="
sudo systemctl start mysql

echo "=== 检查服务状态 ==="
jps

echo "=== 所有服务启动完成 ==="
```

### B. 完整停止顺序脚本

```bash
#!/bin/bash
# stop-all-services.sh

echo "=== 停止 Kafka ==="
kafka-server-stop.sh

echo "=== 停止 HBase ==="
stop-hbase.sh

echo "=== 停止 HDFS ==="
stop-dfs.sh

echo "=== 停止 Zookeeper ==="
zkServer.sh stop

echo "=== 所有服务已停止 ==="
```

### C. 监控脚本

```bash
#!/bin/bash
# monitor.sh

echo "=== HDFS 状态 ==="
hdfs dfsadmin -report

echo "=== HBase 表列表 ==="
echo "list" | hbase shell

echo "=== Kafka Topics ==="
kafka-topics.sh --list --bootstrap-server node1:9092

echo "=== MySQL 数据库 ==="
mysql -u root -phadoop -e "SHOW DATABASES;"
```

---

## 6. 小内存虚拟机（6GB）防卡死：限制 Hadoop/HBase 内存占用（强烈建议）

你当前这类环境（6GB RAM、无 swap）很容易因为 YARN container / Hadoop daemon JVM 不受控而把内存打满，导致虚拟机卡死。

### 6.1 一键应用限内存配置（推荐）

仓库提供脚本：`flights_analysis_system/scripts/limit_hadoop_memory_6g.sh`，会：
- 限制 **YARN NodeManager 总可分配内存**（默认 3072MB）
- 限制 **单个 Container 最大内存**（默认 1024MB）
- 限制 **HDFS/YARN daemon JVM heap**（NameNode/RM/NM 等）
- 限制 **HBase heap**（Master/RegionServer/Thrift）
- 自动备份原配置到 `/tmp/...`，可回滚

执行：

```bash
cd /home/ubuntu/flights_analysis_system
bash scripts/limit_hadoop_memory_6g.sh
```

### 6.2 让配置生效（需要重启）

```bash
# 重启 YARN
stop-yarn.sh
start-yarn.sh

# 如需重启 HDFS（可选）
stop-dfs.sh
start-dfs.sh

# 重启 HBase
stop-hbase.sh
start-hbase.sh
```

### 6.3 额外建议：加 swap，避免“爆一下就死机”

（可选但非常有效）

```bash
# 创建 4GB swapfile
sudo fallocate -l 4G /swapfile
sudo chmod 600 /swapfile
sudo mkswap /swapfile
sudo swapon /swapfile

# 开机自动挂载
echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab

# 验证
free -h
```

**文档版本**: v1.0
**最后更新**: 2025-11-19
**维护者**: AI Assistant
**联系方式**: 请通过 GitHub Issues 反馈问题
