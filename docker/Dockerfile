FROM ubuntu:20.04

# Avoid interactive frontend
ENV DEBIAN_FRONTEND=noninteractive

# Install dependencies
RUN apt-get update && apt-get install -y \
    openjdk-8-jdk \
    ssh \
    pdsh \
    wget \
    curl \
    vim \
    git \
    maven \
    python3 \
    python3-pip \
    mysql-server \
    sudo \
    net-tools \
    iputils-ping \
    && rm -rf /var/lib/apt/lists/*

# Set Environment Variables
ENV JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
ENV HADOOP_HOME=/opt/hadoop
ENV HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
ENV HBASE_HOME=/opt/hbase
ENV ZOOKEEPER_HOME=/opt/zookeeper
ENV KAFKA_HOME=/opt/kafka
ENV FLUME_HOME=/opt/flume
ENV SPARK_HOME=/opt/spark
ENV PATH=$JAVA_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$HBASE_HOME/bin:$ZOOKEEPER_HOME/bin:$KAFKA_HOME/bin:$FLUME_HOME/bin:$SPARK_HOME/bin:$PATH
ENV USER=root

# SSH Setup
RUN ssh-keygen -t rsa -P '' -f ~/.ssh/id_rsa && \
    cat ~/.ssh/id_rsa.pub >> ~/.ssh/authorized_keys && \
    chmod 0600 ~/.ssh/authorized_keys

# Install Hadoop
RUN wget -q https://archive.apache.org/dist/hadoop/common/hadoop-3.3.1/hadoop-3.3.1.tar.gz && \
    tar -xzf hadoop-3.3.1.tar.gz -C /opt && \
    mv /opt/hadoop-3.3.1 /opt/hadoop && \
    rm hadoop-3.3.1.tar.gz

# Install Zookeeper
RUN wget -q https://archive.apache.org/dist/zookeeper/zookeeper-3.7.1/apache-zookeeper-3.7.1-bin.tar.gz && \
    tar -xzf apache-zookeeper-3.7.1-bin.tar.gz -C /opt && \
    mv /opt/apache-zookeeper-3.7.1-bin /opt/zookeeper && \
    rm apache-zookeeper-3.7.1-bin.tar.gz && \
    mkdir -p /opt/zookeeper/data && \
    cp /opt/zookeeper/conf/zoo_sample.cfg /opt/zookeeper/conf/zoo.cfg && \
    sed -i 's|dataDir=/tmp/zookeeper|dataDir=/opt/zookeeper/data|g' /opt/zookeeper/conf/zoo.cfg

# Install HBase
RUN wget -q https://archive.apache.org/dist/hbase/2.4.13/hbase-2.4.13-bin.tar.gz && \
    tar -xzf hbase-2.4.13-bin.tar.gz -C /opt && \
    mv /opt/hbase-2.4.13 /opt/hbase && \
    rm hbase-2.4.13-bin.tar.gz

# Install Kafka
RUN wget -q https://archive.apache.org/dist/kafka/2.8.2/kafka_2.12-2.8.2.tgz && \
    tar -xzf kafka_2.12-2.8.2.tgz -C /opt && \
    mv /opt/kafka_2.12-2.8.2 /opt/kafka && \
    rm kafka_2.12-2.8.2.tgz && \
    mkdir -p /opt/kafka/logs && \
    sed -i 's|log.dirs=/tmp/kafka-logs|log.dirs=/opt/kafka/logs|g' /opt/kafka/config/server.properties

# Install Flume
RUN wget -q https://archive.apache.org/dist/flume/1.9.0/apache-flume-1.9.0-bin.tar.gz && \
    tar -xzf apache-flume-1.9.0-bin.tar.gz -C /opt && \
    mv /opt/apache-flume-1.9.0-bin /opt/flume && \
    rm apache-flume-1.9.0-bin.tar.gz && \
    cp /opt/flume/conf/flume-env.sh.template /opt/flume/conf/flume-env.sh && \
    echo "export JAVA_HOME=$JAVA_HOME" >> /opt/flume/conf/flume-env.sh

# Install Spark
RUN wget -q https://archive.apache.org/dist/spark/spark-3.2.4/spark-3.2.4-bin-hadoop3.2.tgz && \
    tar -xzf spark-3.2.4-bin-hadoop3.2.tgz -C /opt && \
    mv /opt/spark-3.2.4-bin-hadoop3.2 /opt/spark && \
    rm spark-3.2.4-bin-hadoop3.2.tgz && \
    cp /opt/spark/conf/spark-env.sh.template /opt/spark/conf/spark-env.sh && \
    echo "export JAVA_HOME=$JAVA_HOME" >> /opt/spark/conf/spark-env.sh && \
    echo "export HADOOP_CONF_DIR=$HADOOP_CONF_DIR" >> /opt/spark/conf/spark-env.sh && \
    echo "export SPARK_MASTER_HOST=localhost" >> /opt/spark/conf/spark-env.sh

# Configure Hadoop
RUN echo "export JAVA_HOME=$JAVA_HOME" >> $HADOOP_CONF_DIR/hadoop-env.sh && \
    echo "export HDFS_NAMENODE_USER=root" >> $HADOOP_CONF_DIR/hadoop-env.sh && \
    echo "export HDFS_DATANODE_USER=root" >> $HADOOP_CONF_DIR/hadoop-env.sh && \
    echo "export HDFS_SECONDARYNAMENODE_USER=root" >> $HADOOP_CONF_DIR/hadoop-env.sh && \
    echo "export YARN_RESOURCEMANAGER_USER=root" >> $HADOOP_CONF_DIR/hadoop-env.sh && \
    echo "export YARN_NODEMANAGER_USER=root" >> $HADOOP_CONF_DIR/hadoop-env.sh

RUN echo '<configuration>\n\
  <property>\n\
    <name>fs.defaultFS</name>\n\
    <value>hdfs://localhost:8020</value>\n\
  </property>\n\
  <property>\n\
    <name>hadoop.tmp.dir</name>\n\
    <value>/opt/hadoop/tmp</value>\n\
  </property>\n\
</configuration>' > $HADOOP_CONF_DIR/core-site.xml

RUN echo '<configuration>\n\
  <property>\n\
    <name>dfs.replication</name>\n\
    <value>1</value>\n\
  </property>\n\
</configuration>' > $HADOOP_CONF_DIR/hdfs-site.xml

RUN echo '<configuration>\n\
  <property>\n\
    <name>mapreduce.framework.name</name>\n\
    <value>yarn</value>\n\
  </property>\n\
</configuration>' > $HADOOP_CONF_DIR/mapred-site.xml

RUN echo '<configuration>\n\
  <property>\n\
    <name>yarn.resourcemanager.hostname</name>\n\
    <value>localhost</value>\n\
  </property>\n\
  <property>\n\
    <name>yarn.nodemanager.aux-services</name>\n\
    <value>mapreduce_shuffle</value>\n\
  </property>\n\
</configuration>' > $HADOOP_CONF_DIR/yarn-site.xml

# Configure HBase
RUN echo "export JAVA_HOME=$JAVA_HOME" >> $HBASE_HOME/conf/hbase-env.sh && \
    echo "export HBASE_MANAGES_ZK=false" >> $HBASE_HOME/conf/hbase-env.sh && \
    echo '<configuration>\n\
  <property>\n\
    <name>hbase.rootdir</name>\n\
    <value>hdfs://localhost:8020/hbase</value>\n\
  </property>\n\
  <property>\n\
    <name>hbase.cluster.distributed</name>\n\
    <value>true</value>\n\
  </property>\n\
  <property>\n\
    <name>hbase.zookeeper.quorum</name>\n\
    <value>localhost</value>\n\
  </property>\n\
  <property>\n\
    <name>hbase.wal.provider</name>\n\
    <value>filesystem</value>\n\
  </property>\n\
  <property>\n\
    <name>hbase.unsafe.stream.capability.enforce</name>\n\
    <value>false</value>\n\
  </property>\n\
</configuration>' > $HBASE_HOME/conf/hbase-site.xml

# Configure MySQL
RUN usermod -d /var/lib/mysql/ mysql

# Project Setup
WORKDIR /app
COPY . /app

# Install Python Deps
RUN pip3 install --no-cache-dir -r visualization/requirements.txt

# Make scripts executable
RUN chmod +x /app/scripts/*.sh

# Patch Configuration and Scripts for Docker Environment
RUN sed -i 's|node1:9092,node2:9092,node3:9092|localhost:9092|g' streaming/conf/flume-kafka.conf && \
    sed -i 's|/home/ubuntu/flights_analysis_system|/app|g' scripts/generate_stream.py && \
    sed -i 's|/home/ubuntu/flights_analysis_system|/app|g' visualization/app.py && \
    mkdir -p /var/flume/checkpoint/flume-kafka /var/flume/data/flume-kafka /data/stream && \
    chmod -R 777 /var/flume /data/stream

# Maven Build (skip tests)
RUN mvn clean package -DskipTests

# Copy Entrypoint
COPY docker/entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

# Expose Ports
# HDFS: 9870, 8020
# YARN: 8088
# HBase: 16010
# Spark: 4040, 8080
# Flask: 5000
# MySQL: 3306
EXPOSE 9870 8020 8088 16010 4040 8080 5000 3306

ENTRYPOINT ["/entrypoint.sh"]

