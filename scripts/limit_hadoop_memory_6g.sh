#!/usr/bin/env bash
set -euo pipefail

# Limit Hadoop/YARN/HDFS/HBase memory usage for small VMs (~6GB RAM).
# - Safe defaults for a single-node pseudo-distributed environment.
# - Creates timestamped backups before modifying anything.
#
# Usage:
#   bash scripts/limit_hadoop_memory_6g.sh
#
# Notes:
# - Changes take effect AFTER restarting Hadoop/YARN/HBase.
# - This script does NOT restart services automatically.

HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-/opt/hadoop/etc/hadoop}"
HBASE_CONF_DIR="${HBASE_CONF_DIR:-/opt/hbase/conf}"

ts="$(date +%Y%m%d_%H%M%S)"
backup_dir="/tmp/hadoop_mem_tuning_backup_${ts}"
mkdir -p "$backup_dir"

echo "[*] Backing up configs to: $backup_dir"
cp -a "$HADOOP_CONF_DIR/yarn-site.xml" "$backup_dir/yarn-site.xml" 2>/dev/null || true
cp -a "$HADOOP_CONF_DIR/mapred-site.xml" "$backup_dir/mapred-site.xml" 2>/dev/null || true
cp -a "$HADOOP_CONF_DIR/hadoop-env.sh" "$backup_dir/hadoop-env.sh" 2>/dev/null || true
cp -a "$HBASE_CONF_DIR/hbase-env.sh" "$backup_dir/hbase-env.sh" 2>/dev/null || true

echo "[*] Writing YARN limits to $HADOOP_CONF_DIR/yarn-site.xml"
cat > "$HADOOP_CONF_DIR/yarn-site.xml" <<'EOF'
<configuration>
  <!-- ResourceManager -->
  <property>
    <name>yarn.resourcemanager.hostname</name>
    <value>node1</value>
  </property>

  <!-- NodeManager shuffle service -->
  <property>
    <name>yarn.nodemanager.aux-services</name>
    <value>mapreduce_shuffle</value>
  </property>

  <!-- HARD LIMITS (small VM) -->
  <!-- Total memory that YARN is allowed to allocate across containers on this node -->
  <property>
    <name>yarn.nodemanager.resource.memory-mb</name>
    <value>3072</value>
  </property>

  <!-- Max memory per container (prevents single container from eating the VM) -->
  <property>
    <name>yarn.scheduler.maximum-allocation-mb</name>
    <value>1024</value>
  </property>

  <!-- Min allocation granularity -->
  <property>
    <name>yarn.scheduler.minimum-allocation-mb</name>
    <value>256</value>
  </property>

  <!-- Optional: reduce log retention a bit -->
  <property>
    <name>yarn.nodemanager.log.retain-seconds</name>
    <value>10800</value>
  </property>
</configuration>
EOF

echo "[*] Writing MapReduce defaults to $HADOOP_CONF_DIR/mapred-site.xml"
cat > "$HADOOP_CONF_DIR/mapred-site.xml" <<'EOF'
<configuration>
  <property>
    <name>mapreduce.framework.name</name>
    <value>yarn</value>
  </property>

  <!-- Keep MR containers small on low-memory machines -->
  <property>
    <name>mapreduce.map.memory.mb</name>
    <value>512</value>
  </property>
  <property>
    <name>mapreduce.reduce.memory.mb</name>
    <value>512</value>
  </property>
  <property>
    <name>mapreduce.map.java.opts</name>
    <value>-Xmx384m</value>
  </property>
  <property>
    <name>mapreduce.reduce.java.opts</name>
    <value>-Xmx384m</value>
  </property>
</configuration>
EOF

echo "[*] Injecting JVM heap caps into $HADOOP_CONF_DIR/hadoop-env.sh"
marker_begin="# BEGIN MEMORY_LIMITS_SMALL_VM"
marker_end="# END MEMORY_LIMITS_SMALL_VM"

tmp="$(mktemp)"
awk -v b="$marker_begin" -v e="$marker_end" '
  $0==b {inblk=1; next}
  $0==e {inblk=0; next}
  inblk==1 {next}
  {print}
' "$HADOOP_CONF_DIR/hadoop-env.sh" > "$tmp"

cat >> "$tmp" <<'EOF'

# BEGIN MEMORY_LIMITS_SMALL_VM
# Cap Hadoop daemon JVM heaps for ~6GB RAM machines (single node).
# You can adjust these numbers if your VM has more memory.
export HADOOP_HEAPSIZE_MAX=${HADOOP_HEAPSIZE_MAX:-512}

# YARN daemons
export YARN_RESOURCEMANAGER_HEAPSIZE=${YARN_RESOURCEMANAGER_HEAPSIZE:-512}
export YARN_NODEMANAGER_HEAPSIZE=${YARN_NODEMANAGER_HEAPSIZE:-512}

# HDFS daemons
export HDFS_NAMENODE_OPTS="${HDFS_NAMENODE_OPTS:-} -Xmx512m"
export HDFS_DATANODE_OPTS="${HDFS_DATANODE_OPTS:-} -Xmx256m"
export HDFS_SECONDARYNAMENODE_OPTS="${HDFS_SECONDARYNAMENODE_OPTS:-} -Xmx256m"
# END MEMORY_LIMITS_SMALL_VM
EOF

mv "$tmp" "$HADOOP_CONF_DIR/hadoop-env.sh"

echo "[*] Injecting JVM heap caps into $HBASE_CONF_DIR/hbase-env.sh"
tmp="$(mktemp)"
awk -v b="$marker_begin" -v e="$marker_end" '
  $0==b {inblk=1; next}
  $0==e {inblk=0; next}
  inblk==1 {next}
  {print}
' "$HBASE_CONF_DIR/hbase-env.sh" > "$tmp"

cat >> "$tmp" <<'EOF'

# BEGIN MEMORY_LIMITS_SMALL_VM
# Cap HBase heap to avoid OOM on low-memory machines.
export HBASE_HEAPSIZE=${HBASE_HEAPSIZE:-512m}
export HBASE_MASTER_OPTS="${HBASE_MASTER_OPTS:-} -Xmx512m"
export HBASE_REGIONSERVER_OPTS="${HBASE_REGIONSERVER_OPTS:-} -Xmx512m"
export HBASE_THRIFT_OPTS="${HBASE_THRIFT_OPTS:-} -Xmx256m"
# END MEMORY_LIMITS_SMALL_VM
EOF

mv "$tmp" "$HBASE_CONF_DIR/hbase-env.sh"

echo
echo "[✓] Done. Configs updated with safe memory caps."
echo "[i] Backups: $backup_dir"
echo
echo "Next steps (manual):"
echo "  1) Restart Hadoop/YARN:"
echo "     stop-yarn.sh && start-yarn.sh"
echo "     (optional) stop-dfs.sh && start-dfs.sh"
echo "  2) Restart HBase:"
echo "     stop-hbase.sh && start-hbase.sh"
echo
echo "If you want to rollback:"
echo "  cp -a $backup_dir/yarn-site.xml $HADOOP_CONF_DIR/yarn-site.xml"
echo "  cp -a $backup_dir/mapred-site.xml $HADOOP_CONF_DIR/mapred-site.xml"
echo "  cp -a $backup_dir/hadoop-env.sh $HADOOP_CONF_DIR/hadoop-env.sh"
echo "  cp -a $backup_dir/hbase-env.sh $HBASE_CONF_DIR/hbase-env.sh"


