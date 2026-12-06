#!/bin/bash
# Dùng: submit.sh <file.py> [tham số...]   — chạy Spark local[SPARK_CORES] kèm gói đọc Kafka
exec /opt/spark/bin/spark-submit \
  --master "local[${SPARK_CORES:-2}]" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  --conf spark.sql.shuffle.partitions=8 \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.ui.enabled=false \
  --conf spark.sql.streaming.minBatchesToRetain=100000 \
  --conf spark.driver.memory=${SPARK_DRIVER_MEM:-2g} \
  "$@"
