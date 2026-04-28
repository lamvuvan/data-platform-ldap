#!/usr/bin/env bash
# kyuubi-env.sh — environment variables cho Kyuubi server.
# Place at $KYUUBI_HOME/conf/kyuubi-env.sh, chmod 755.

# JDK
export JAVA_HOME=/usr/lib/jvm/java-11

# Spark distribution mà Kyuubi sẽ dùng để spawn engine
export SPARK_HOME=/opt/spark-3.5.0-bin-hadoop3

# Hadoop conf để Spark engine pick được core-site / hdfs-site / yarn-site
export HADOOP_CONF_DIR=/etc/hadoop/conf

# Heap cho Kyuubi server JVM (server chỉ làm proxy, không cần lớn)
export KYUUBI_JAVA_OPTS="-Xmx4g -Xms2g -XX:+UseG1GC"

# Log
export KYUUBI_LOG_DIR=/var/log/kyuubi
export KYUUBI_PID_DIR=/var/run/kyuubi

# Kerberos: ép JVM đọc krb5.conf
export KYUUBI_JAVA_OPTS="${KYUUBI_JAVA_OPTS} -Djava.security.krb5.conf=/etc/krb5.conf"
