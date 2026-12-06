"""Đọc một lượt (batch) toàn bộ topic Kafka ra Parquet kèm timestamp Kafka của từng thông điệp. Dùng để đo độ trễ ở bước 7.
Dùng (qua submit.sh):  doc_topic.py --out /data/buoc7/chuoi/r1/topic [--topic pm25.raw]"""
import argparse, os
from pyspark.sql import SparkSession, functions as F, types as T
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--topic", default="pm25.raw"); a = ap.parse_args()
spark = SparkSession.builder.appName("doc-topic").getOrCreate(); spark.sparkContext.setLogLevel("WARN")
schema = T.StructType([T.StructField("seq", T.LongType()), T.StructField("sensor_id", T.LongType()), T.StructField("event_time", T.StringType())])
k = (spark.read.format("kafka").option("kafka.bootstrap.servers", os.environ.get("BOOTSTRAP", "kafka:9092")).option("subscribe", a.topic)
     .option("startingOffsets", "earliest").option("endingOffsets", "latest").load())
(k.select("partition", "offset", F.col("timestamp").alias("kafka_ts"), F.from_json(F.col("value").cast("string"), schema).alias("j"))
  .select("partition", "offset", "kafka_ts", "j.seq", "j.sensor_id", F.to_timestamp("j.event_time", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("event_time"))
  .coalesce(1).write.mode("overwrite").parquet(a.out))
spark.stop()
